#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from SpiffWorkflow.bpmn.specs.mixins.events.intermediate_event import (
    BoundaryEvent,
    IntermediateCatchEvent,
)
from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core.errors import ValidationError
from m8flow_core.models.process_instance import ProcessInstanceStatus
from m8flow_core.models.process_instance_event import ProcessLifecycleEventType
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.services.collaboration_events import CollaborationCatchDefinition
from m8flow_core.services.collaboration_recipients import (
    _DELIVERABLE,
    Recipient,
    _activation_ids,
    _find_gateway_recipients,
    _target_workflows,
)
from m8flow_core.services.collaborations import collaboration_gateway_targets
from m8flow_core.services.message_registry import (
    _key_digest,
    scope_accepts_event_subprocess,
    scope_data,
    seed_handler_data,
)
from m8flow_core.services.process_instances import record_process_instance_event
from m8flow_core.services.scheduler_jobs import delete_scheduler_job
from m8flow_core.services.signal_runtime import (
    event_starts,
    rearm_boundary,
    trigger_event_subprocess,
)
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.workflow_runtime import (
    _advance_waiting_workflow,
    _catch_collaboration_message,
    _load_process_definition,
    _load_process_instance,
    _start_collaboration_participant,
)


def execute_collaboration_message_job(
    session: Session, *, job: SchedulerJobModel, occurred_at: datetime
) -> bool:
    tenant_id = job.m8f_tenant_id
    definition_id = job.bpmn_process_definition_id
    sender_id = job.process_instance_id
    if definition_id is None or sender_id is None:
        raise ValidationError(
            "Collaboration message job is missing its deployment or sender"
        )
    definition = _load_process_definition(
        session, tenant_id=tenant_id, bpmn_process_definition_id=definition_id
    )
    sender = _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=sender_id
    )
    collaboration = definition.collaboration_metadata
    payload = job.payload_json
    key = sender.collaboration_correlation_key
    version_id = sender.bpmn_version_id
    if (
        collaboration is None
        or sender.bpmn_process_definition_id != definition_id
        or version_id is None
        or payload.get("bpmn_version_id") != version_id
        or key is None
        or payload.get("correlation_key") != key
    ):
        raise ValidationError(
            "Collaboration message job does not match its sender's deployment"
        )
    route = next(
        (
            flow
            for flow in collaboration["message_flows"]
            if flow["id"] == payload.get("flow_id")
            and flow["source_ref"] == payload.get("source_ref")
            and flow["routed_message_ref"] == payload.get("message_ref")
            and flow["target_kind"] is not None
        ),
        None,
    )
    if route is None:
        raise ValidationError("Collaboration message job has no matching modeled route")

    message_payload = payload.get("message_payload", {})
    correlation_digest = payload.get("correlation_digest")
    with session.begin_nested():
        if route["target_kind"] == "start":
            ensure_user_belongs_to_tenant(
                session, tenant_id=tenant_id, user_id=sender.process_initiator_id
            )
            _start_collaboration_participant(
                session,
                process_definition=definition,
                process_initiator_id=sender.process_initiator_id,
                bpmn_process_id=route["target_process_id"],
                collaboration_correlation_key=key,
                start_event_id=route["target_ref"],
                started_at=occurred_at,
                message_payload=message_payload,
            )
        else:
            gateway_route = route["target_kind"] == "catch" and (
                "gateway_activations" in payload
                or (route["target_process_id"], route["target_ref"])
                in collaboration_gateway_targets(definition.source_bpmn_xml)
            )
            if gateway_route:
                activations = payload.get("gateway_activations", {})
                possible, may_wait = _find_gateway_recipients(
                    session,
                    tenant_id=tenant_id,
                    definition_id=definition_id,
                    version_id=version_id,
                    key=key,
                    route=route,
                    activations=activations,
                    first_only=not activations,
                )
                ready = [
                    match
                    for match in possible
                    if match[0].status in _DELIVERABLE
                    and _matches_correlation(
                        match[3], match[2].data, correlation_digest
                    )
                ]
                if len(ready) == 1:
                    diagnostic = _deliver_to_recipient(
                        session,
                        ready[0],
                        route=route,
                        message_payload=message_payload,
                        occurred_at=occurred_at,
                    )
                elif possible or may_wait:
                    diagnostic = (
                        "ambiguous_recipient" if ready else "waiting_for_recipient"
                    )
                    if possible and not activations:
                        payload = {
                            **payload,
                            "gateway_activations": _activation_ids(possible),
                        }
                else:
                    diagnostic = None  # All eligible activations closed.
            else:
                diagnostic = _deliver_to_waiting_instance(
                    session,
                    tenant_id=tenant_id,
                    definition_id=definition_id,
                    version_id=version_id,
                    key=key,
                    route=route,
                    message_payload=message_payload,
                    correlation_digest=correlation_digest,
                    occurred_at=occurred_at,
                )
            if diagnostic is not None:
                job.payload_json = {**payload, "delivery_status": diagnostic}
                job.run_at = occurred_at + timedelta(seconds=5)
                job.updated_at = occurred_at
                job.locked_at = None
                job.locked_by = None
                return False
        delete_scheduler_job(session, tenant_id=tenant_id, job_key=job.job_key)
    return True


def _deliver_to_waiting_instance(
    session: Session,
    *,
    tenant_id: str,
    definition_id: int,
    version_id: int,
    key: str,
    route: dict[str, Any],
    message_payload: dict[str, Any],
    correlation_digest: str | None,
    occurred_at: datetime,
) -> str | None:
    matches: list[Recipient] = []
    for instance, workflow in _target_workflows(
        session,
        tenant_id=tenant_id,
        definition_id=definition_id,
        version_id=version_id,
        key=key,
        process_id=route["target_process_id"],
        statuses=_DELIVERABLE,
        for_update=True,
    ):
        if route["target_kind"] == "event_subprocess":
            recipients: list[Any] = [
                ((name, start), start.event_definition)
                for name, start in event_starts(
                    workflow, workflow, CollaborationCatchDefinition
                )
                if start.name == route["target_ref"]
                and scope_accepts_event_subprocess(workflow, workflow)
            ]
        else:
            catch_type = (
                BoundaryEvent
                if route["target_kind"] == "boundary"
                else IntermediateCatchEvent
            )
            recipients = []
            for task in workflow.get_tasks(
                state=TaskState.WAITING, spec_name=route["target_ref"]
            ):
                if task.workflow is not workflow:
                    continue
                definition = getattr(task.task_spec, "event_definition", None)
                if isinstance(task.task_spec, catch_type) and isinstance(
                    definition, CollaborationCatchDefinition
                ):
                    recipients.append((task, definition))
        for recipient, definition in recipients:
            data = (
                scope_data(workflow)
                if route["target_kind"] == "event_subprocess"
                else recipient.data
            )
            if not _matches_correlation(definition, data, correlation_digest):
                continue
            matches.append((instance, workflow, recipient, definition))
            if len(matches) > 1:
                return "ambiguous_recipient"
    if not matches:
        return "waiting_for_recipient"

    return _deliver_to_recipient(
        session,
        matches[0],
        route=route,
        message_payload=message_payload,
        occurred_at=occurred_at,
    )


def _matches_correlation(
    definition: Any, data: dict[str, Any], correlation_digest: str | None
) -> bool:
    paths = getattr(definition, "binding_paths", {})
    return not paths or (
        correlation_digest is not None
        and _key_digest(data, paths) == correlation_digest
    )


def _deliver_to_recipient(
    session: Session,
    match: Recipient,
    *,
    route: dict[str, Any],
    message_payload: dict[str, Any],
    occurred_at: datetime,
) -> str | None:
    instance, workflow, task, definition = match
    tenant_id = instance.m8f_tenant_id
    if route["target_kind"] == "event_subprocess":
        name, start = task
        task = trigger_event_subprocess(
            workflow,
            workflow,
            name,
            start,
            start.extensions.get("m8f_interrupting", True),
        )
        if task is None:
            return "waiting_for_recipient"
        seed_handler_data(task, scope_data(workflow))
        definition = task.task_spec.event_definition
    _catch_collaboration_message(task, message_payload, event_definition=definition)
    rearm_boundary(task)
    _advance_waiting_workflow(
        session, process_instance=instance, workflow=workflow, occurred_at=occurred_at
    )
    if instance.status == ProcessInstanceStatus.complete.value:
        record_process_instance_event(
            session,
            tenant_id=tenant_id,
            process_instance_id=instance.id,
            event_type=ProcessLifecycleEventType.process_instance_completed,
            occurred_at=occurred_at,
        )
    return None
