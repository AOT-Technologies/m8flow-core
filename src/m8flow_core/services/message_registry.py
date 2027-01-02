#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Reconcile persisted subscriptions with waiting workflow tasks."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterator, Mapping
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import delete
from sqlalchemy.orm import Session

from m8flow_core.models.messages import MessageSubscriptionModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.services.collaboration_events import CollaborationCatchDefinition
from m8flow_core.services.correlation_expressions import (
    CorrelationPaths,
    evaluate_expression,
)
from m8flow_core.services.message_runtime import RuntimeMessageDefinition
from m8flow_core.services.signal_runtime import event_starts, scope_key, scopes
from m8flow_core.services.workflow_engine import _restore_workflow

_INTERRUPTING = "m8f_interrupting"


def _canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _key_digest(data: Mapping[str, Any], paths: CorrelationPaths) -> str | None:
    values = {}
    for prop, path in paths.items():
        value = evaluate_expression(data, path)
        if type(value) not in {str, bool, int, float}:
            return None
        if isinstance(value, float) and not math.isfinite(value):
            return None
        values[prop] = value
    return _digest(values)


def event_subprocess_subscription_id(scope: Any, start_spec: Any) -> str:
    """Stable task GUID for a message event subprocess start in one scope.

    The start has no task until the message arrives, so the subscription row
    is keyed by its scope and start event instead.
    """
    name = f"m8flow:message-esp:{scope_key(scope)}:{start_spec.name}"
    return str(uuid5(NAMESPACE_URL, name))


def scope_interrupted(workflow: BpmnWorkflow, scope: Any) -> bool:
    """True once an interrupting event subprocess has started in ``scope``.

    Checking every start of the handler is exact: Spiff's parser requires
    exactly one start event per event subprocess, so it is the triggered one.
    """
    for task in scope.task_tree.children:
        spec = workflow.subprocess_specs.get(task.task_spec.name)
        if (
            task.triggered
            and spec is not None
            and not task.has_state(TaskState.FINISHED_MASK)
            and any(
                getattr(start, "extensions", {}).get(_INTERRUPTING, True)
                for start in spec.bpmn_start_events
            )
        ):
            return True
    return False


def scope_completing(scope: Any) -> bool:
    """True once the scope's own flow has ended and only running handlers remain.

    The scope's end join then waits for those handlers (BPMN 2.0 "Completing").
    """
    join = f"{scope.spec.name}.EndJoin"
    return join in scope.spec.task_specs and bool(
        scope.get_tasks(spec_name=join, state=TaskState.WAITING)
    )


def scope_accepts_event_subprocess(workflow: BpmnWorkflow, scope: Any) -> bool:
    """Whether a new event subprocess may still start in ``scope``.

    BPMN 2.0 section 13.4.4: not after an interrupting handler has started, and not
    while the scope is completing.
    """
    return (
        not scope.completed
        and not scope_interrupted(workflow, scope)
        and not scope_completing(scope)
    )


def message_event_starts(workflow: BpmnWorkflow) -> list[tuple[Any, str, Any]]:
    """Message event subprocess starts that can still fire, with their scopes."""
    return [
        (scope, name, start)
        for scope in scopes(workflow)
        if scope_accepts_event_subprocess(workflow, scope)
        for name, start in event_starts(workflow, scope, RuntimeMessageDefinition)
    ]


def scope_data(scope: Any) -> dict[str, Any]:
    """Data an event subprocess in ``scope`` starts with."""
    return {**scope.task_tree.data, **scope.data}


def seed_handler_data(start_task: Any, data: Mapping[str, Any]) -> None:
    """Start a just-triggered event subprocess from the scope's current data.

    Spiff copies the data the scope had when the instance started, and its
    tasks re-inherit from their parents, so every task of the new handler
    workflow gets the current values. ``start_task.workflow`` is the handler's
    own sub-workflow, so tasks in other branches keep their data.
    """
    for task in start_task.workflow.get_tasks():
        task.data.update(data)


def _gateway_messages(task_spec: Any) -> list[tuple[str, RuntimeMessageDefinition]]:
    """Message branches of an event-based gateway that take external delivery.

    Spiff moves the events of the catches behind a gateway onto the gateway.
    A catch targeted by a modeled Message Flow is fed by the scheduler instead.
    """
    if not isinstance(task_spec, EventBasedGateway):
        return []
    return [
        (output.name, event)
        for output, event in zip(
            task_spec.outputs, task_spec.event_definition.event_definitions, strict=True
        )
        if isinstance(event, RuntimeMessageDefinition)
        and not isinstance(event, CollaborationCatchDefinition)
    ]


def message_waits(
    workflow: BpmnWorkflow,
) -> Iterator[tuple[str, Any, RuntimeMessageDefinition]]:
    """Subscription GUID, task and event of every message a task waits for.

    One gateway task can wait for several messages, so each branch gets its own
    stable GUID. Every activation of a gateway is a new task with new GUIDs.
    """
    for task in workflow.event_manager.tasks.values():
        if task.state != TaskState.WAITING:
            continue
        event = getattr(task.task_spec, "event_definition", None)
        if isinstance(event, RuntimeMessageDefinition):
            yield str(task.id), task, event
        elif not task.internal_data.get("seen_events"):
            for branch, event in _gateway_messages(task.task_spec):
                name = f"m8flow:message-gateway:{task.id}:{branch}"
                yield str(uuid5(NAMESPACE_URL, name)), task, event


def has_managed_messages(workflow: BpmnWorkflow) -> bool:
    return any(
        isinstance(
            getattr(task_spec, "event_definition", None), RuntimeMessageDefinition
        )
        or _gateway_messages(task_spec)
        for spec in [workflow.spec, *workflow.subprocess_specs.values()]
        for task_spec in spec.task_specs.values()
    )


def retire_instance_messages(session: Session, instance: ProcessInstanceModel) -> None:
    session.execute(
        delete(MessageSubscriptionModel).where(
            MessageSubscriptionModel.m8f_tenant_id == instance.m8f_tenant_id,
            MessageSubscriptionModel.process_instance_id == instance.id,
        )
    )


def sync_instance_messages(
    session: Session,
    instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
) -> None:
    if (
        not has_managed_messages(workflow)
        or instance.bpmn_process_definition_id is None
    ):
        return
    retire_instance_messages(session, instance)
    if (
        instance.has_terminal_status()
        or instance.status == "suspended"
        or workflow.completed
    ):
        return
    for task_guid, task, event in message_waits(workflow):
        _subscribe(session, instance, task_guid, event, task.data)
    for scope, _, start in message_event_starts(workflow):
        _subscribe(
            session,
            instance,
            event_subprocess_subscription_id(scope, start),
            start.event_definition,
            scope_data(scope),
        )
    session.flush()


def _subscribe(
    session: Session,
    instance: ProcessInstanceModel,
    task_guid: str,
    event: RuntimeMessageDefinition,
    data: Mapping[str, Any],
) -> None:
    digest = _key_digest(data, event.binding_paths)
    if digest is not None:
        session.add(
            MessageSubscriptionModel(
                m8f_tenant_id=instance.m8f_tenant_id,
                process_instance_id=instance.id,
                process_definition_id=instance.bpmn_process_definition_id,
                task_guid=task_guid,
                message_name=event.name,
                property_paths=_canonical_json(event.property_paths),
                correlation_digest=digest,
            )
        )


def refresh_instance_messages(session: Session, instance: ProcessInstanceModel) -> None:
    state = instance.workflow_state_json
    if state and (
        "RuntimeMessageDefinition" in state or "CollaborationCatchDefinition" in state
    ):
        sync_instance_messages(session, instance, _restore_workflow(state))
