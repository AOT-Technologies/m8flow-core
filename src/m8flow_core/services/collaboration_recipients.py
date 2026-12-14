#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Find collaboration recipients for message enqueue and delivery."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition
from SpiffWorkflow.task import Task
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.services.event_gateway_runtime import COLLABORATION_GATEWAY_ENTERED
from m8flow_core.services.workflow_engine import (
    _restore_workflow,
    _service_task_execution_context,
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


def _target_workflows(
    session: Session,
    *,
    tenant_id: str,
    definition_id: int | None,
    version_id: int | None,
    key: str | None,
    process_id: str,
    statuses: tuple[ProcessInstanceStatus, ...] | None,
    for_update: bool = False,
) -> Iterator[tuple[ProcessInstanceModel, BpmnWorkflow]]:
    query = select(ProcessInstanceModel).where(
        ProcessInstanceModel.m8f_tenant_id == tenant_id,
        ProcessInstanceModel.bpmn_process_definition_id == definition_id,
        ProcessInstanceModel.bpmn_version_id == version_id,
        ProcessInstanceModel.collaboration_correlation_key == key,
    )
    if statuses is not None:
        query = query.where(ProcessInstanceModel.status.in_(statuses))
    if for_update:
        query = (
            query.order_by(ProcessInstanceModel.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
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
