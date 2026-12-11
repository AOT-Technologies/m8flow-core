#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.specs.mixins.events.intermediate_event import (
    BoundaryEvent,
    IntermediateCatchEvent,
)
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition
from SpiffWorkflow.task import Task
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core.errors import ValidationError
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import ProcessLifecycleEventType
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.services.collaboration_events import CollaborationCatchDefinition
from m8flow_core.services.collaborations import collaboration_gateway_targets
from m8flow_core.services.event_gateway_runtime import COLLABORATION_GATEWAY_ENTERED
from m8flow_core.services.message_registry import (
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
    _restore_workflow,
    _service_task_execution_context,
    _start_collaboration_participant,
)

_DELIVERABLE = (
    ProcessInstanceStatus.waiting,
    ProcessInstanceStatus.user_input_required,
    ProcessInstanceStatus.running,
)
_GATEWAY_PENDING_STATUSES = (
    *_DELIVERABLE,
    ProcessInstanceStatus.suspended,
    ProcessInstanceStatus.error,
    ProcessInstanceStatus.not_started,
)

type Recipient = tuple[ProcessInstanceModel, BpmnWorkflow, Any, Any]
type GatewayActivations = dict[str, list[str]]


def capture_gateway_activations(
    session: Session, sender: ProcessInstanceModel, route: dict[str, Any]
) -> GatewayActivations:
    matches, _ = _find_gateway_recipients(
        session,
        tenant_id=sender.m8f_tenant_id,
        definition_id=sender.bpmn_process_definition_id,
        version_id=sender.bpmn_version_id,
        key=sender.collaboration_correlation_key,
        route=route,
        activations={},
        first_only=False,
    )
    return _activation_ids(matches)


def _activation_ids(matches: list[Recipient]) -> GatewayActivations:
    activations: GatewayActivations = {}
    for instance, _, task, _ in matches:
        activations.setdefault(str(instance.id), []).append(str(task.id))
    return activations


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
                ready = [match for match in possible if match[0].status in _DELIVERABLE]
                if len(ready) == 1:
                    diagnostic = _deliver_to_recipient(
                        session, ready[0], route=route, occurred_at=occurred_at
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


def _target_workflows(
    session: Session,
    *,
    tenant_id: str,
    definition_id: int | None,
    version_id: int | None,
    key: str | None,
    process_id: str,
    statuses: tuple[ProcessInstanceStatus, ...] | None,
) -> Iterator[tuple[ProcessInstanceModel, BpmnWorkflow]]:
    query = select(ProcessInstanceModel).where(
        ProcessInstanceModel.m8f_tenant_id == tenant_id,
        ProcessInstanceModel.bpmn_process_definition_id == definition_id,
        ProcessInstanceModel.bpmn_version_id == version_id,
        ProcessInstanceModel.collaboration_correlation_key == key,
    )
    if statuses is not None:
        query = query.where(ProcessInstanceModel.status.in_(statuses))
    for instance in session.scalars(query):
        # Check exact equality even on databases with case-insensitive collation.
        if instance.collaboration_correlation_key != key:
            continue
        state = instance.workflow_state_json
        if state is None:
            continue
        workflow = _restore_workflow(
            state,
            data_store_session=session,
            service_task_context=_service_task_execution_context(
                tenant_id=tenant_id,
                process_instance_id=instance.id,
                process_definition_id=definition_id,
            ),
        )
        if workflow.spec.name == process_id:
            yield instance, workflow


def _gateway_branches(
    workflow: BpmnWorkflow, catch_id: str
) -> Iterator[tuple[list[Task], MessageEventDefinition]]:
    for spec in workflow.spec.task_specs.values():
        if not isinstance(spec, EventBasedGateway):
            continue
        for output, definition in zip(
            spec.outputs, spec.event_definition.event_definitions, strict=True
        ):
            if output.name == catch_id and isinstance(
                definition, MessageEventDefinition
            ):
                tasks = [
                    task
                    for task in workflow.get_tasks(spec_name=spec.name)
                    if task.workflow is workflow
                ]
                yield tasks, definition
                break


def _closed_gateway(task: Task) -> bool:
    return (
        task.state in (TaskState.READY, TaskState.STARTED, TaskState.COMPLETED)
        or bool(task.internal_data.get("seen_events"))
        or (
            task.state == TaskState.CANCELLED
            and (
                task.internal_data.get(COLLABORATION_GATEWAY_ENTERED)
                or bool(task.internal_data.get("m8f_signal_activation"))
            )
        )
    )


def _find_gateway_recipients(
    session: Session,
    *,
    tenant_id: str,
    definition_id: int | None,
    version_id: int | None,
    key: str | None,
    route: dict[str, Any],
    activations: GatewayActivations,
    first_only: bool,
) -> tuple[list[Recipient], bool]:
    matches: list[Recipient] = []
    resolved = bool(activations)
    may_wait_for_first = False
    for instance, workflow in _target_workflows(
        session,
        tenant_id=tenant_id,
        definition_id=definition_id,
        version_id=version_id,
        key=key,
        process_id=route["target_process_id"],
        statuses=None if first_only else _GATEWAY_PENDING_STATUSES,
    ):
        expected = activations.get(str(instance.id), [])
        if activations and not expected:
            continue
        for tasks, definition in _gateway_branches(workflow, route["target_ref"]):
            # An unbound message may wait for the first activation. A completed
            # activation in the task tree prevents it from leaking into a loop.
            if first_only and any(_closed_gateway(task) for task in tasks):
                resolved = True
                continue
            if instance.status not in _GATEWAY_PENDING_STATUSES:
                continue
            may_wait_for_first |= first_only
            for task in tasks:
                if (
                    task.state == TaskState.WAITING
                    and not _closed_gateway(task)
                    and (not activations or str(task.id) in expected)
                ):
                    matches.append((instance, workflow, task, definition))
    return matches, may_wait_for_first or not resolved


def _deliver_to_waiting_instance(
    session: Session,
    *,
    tenant_id: str,
    definition_id: int,
    version_id: int,
    key: str,
    route: dict[str, Any],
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
            for task in workflow.get_tasks(state=TaskState.WAITING):
                if task.workflow is not workflow:
                    continue
                definition = getattr(task.task_spec, "event_definition", None)
                if (
                    task.task_spec.name == route["target_ref"]
                    and isinstance(task.task_spec, catch_type)
                    and isinstance(definition, CollaborationCatchDefinition)
                ):
                    recipients.append((task, definition))
        for recipient, definition in recipients:
            matches.append((instance, workflow, recipient, definition))
            if len(matches) > 1:
                return "ambiguous_recipient"
    if not matches:
        return "waiting_for_recipient"

    return _deliver_to_recipient(
        session, matches[0], route=route, occurred_at=occurred_at
    )


def _deliver_to_recipient(
    session: Session, match: Recipient, *, route: dict[str, Any], occurred_at: datetime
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
    _catch_collaboration_message(task, definition)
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
