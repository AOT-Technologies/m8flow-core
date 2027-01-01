#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Correlate a message with exactly one persisted, eligible runtime task."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import UUID

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.util.event import BpmnEvent
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import ColumnElement, and_, or_, select, update
from sqlalchemy.orm import Session

from m8flow_core.application.commands import CorrelateMessageCommand
from m8flow_core.errors import (
    AmbiguousMessageCorrelationError,
    BpmnCoreError,
    CompensationExecutionError,
    InvalidStateError,
    MessageDeliveryConflictError,
    NotFoundError,
    ServiceTaskExecutionError,
    ValidationError,
)
from m8flow_core.models.messages import (
    MessageDeliveryReceiptModel,
    MessageSubscriptionModel,
)
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.services import workflow_runtime as runtime
from m8flow_core.services.authorization import (
    MESSAGE_CORRELATE_COMMAND,
    _get_or_create,
    require_command_authorization,
)
from m8flow_core.services.message_registry import (
    BY_INSTANCE_DIGEST,
    _canonical_json,
    _digest,
    _key_digest,
    event_subprocess_subscription_id,
    message_event_starts,
    scope_data,
    seed_handler_data,
)
from m8flow_core.services.message_runtime import RuntimeMessageDefinition
from m8flow_core.services.signal_runtime import (
    rearm_boundary,
    trigger_event_subprocess,
)
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant

_ELIGIBLE_STATUSES = ("running", "waiting", "user_input_required")


def _no_match(
    session: Session,
    command: CorrelateMessageCommand,
    conditions: list[ColumnElement[bool]],
) -> BpmnCoreError:
    """Explain why no wait matches, without revealing another tenant's instances."""
    subscription = MessageSubscriptionModel
    waiting = (
        select(subscription.task_guid)
        .join(
            ProcessInstanceModel,
            and_(
                ProcessInstanceModel.m8f_tenant_id == subscription.m8f_tenant_id,
                ProcessInstanceModel.id == subscription.process_instance_id,
            ),
        )
        .where(*conditions)
        .limit(1)
    )
    not_found = NotFoundError("No waiting message subscription matches")
    if command.process_instance_id is None:
        by_instance = subscription.correlation_digest == BY_INSTANCE_DIGEST
        if session.scalar(waiting.where(by_instance)) is not None:
            return ValidationError("This message needs processInstanceId")
        return not_found
    instance = session.execute(
        select(
            ProcessInstanceModel.status,
            ProcessInstanceModel.bpmn_process_definition_id,
            ProcessInstanceModel.collaboration_correlation_key,
        ).where(
            ProcessInstanceModel.m8f_tenant_id == command.tenant_id,
            ProcessInstanceModel.id == command.process_instance_id,
        )
    ).one_or_none()
    if (
        instance is None
        or command.process_definition_id
        not in (None, instance.bpmn_process_definition_id)
        or command.collaboration_correlation_key
        not in (None, instance.collaboration_correlation_key)
        # The instance waits for this message, but with other key values.
        or session.scalar(waiting) is not None
    ):
        return not_found
    prefix = f"Process instance {command.process_instance_id}"
    if instance.status in ("suspended", "error"):
        state = "in error" if instance.status == "error" else "suspended"
        return InvalidStateError(f"{prefix} is {state}")
    if instance.status in ("complete", "terminated", "cancelled"):
        return InvalidStateError(f"{prefix} is not active")
    return InvalidStateError(
        f"{prefix} is not waiting for message {command.message_name!r}"
    )


def _no_longer_waiting(command: CorrelateMessageCommand) -> BpmnCoreError:
    """The wait was consumed between the lookup and the instance lock."""
    if command.process_instance_id is None:
        return NotFoundError("The matching message subscription is no longer waiting")
    return InvalidStateError(
        f"Process instance {command.process_instance_id} is not waiting "
        f"for message {command.message_name!r}"
    )


def _matching_subscription(
    session: Session,
    command: CorrelateMessageCommand,
) -> tuple[int, str]:
    subscription = MessageSubscriptionModel
    instance = ProcessInstanceModel
    conditions = [
        subscription.m8f_tenant_id == command.tenant_id,
        subscription.message_name == command.message_name,
        instance.status.in_(_ELIGIBLE_STATUSES),
    ]
    if command.process_definition_id is not None:
        conditions.append(
            subscription.process_definition_id == command.process_definition_id
        )
    if command.process_instance_id is not None:
        conditions.append(
            subscription.process_instance_id == command.process_instance_id
        )
    if command.collaboration_correlation_key is not None:
        conditions.append(
            instance.collaboration_correlation_key
            == command.collaboration_correlation_key
        )
    elif command.process_instance_id is None:
        # A name/key collision must never select a collaboration implicitly.
        conditions.append(instance.collaboration_correlation_key.is_(None))
    ownership = and_(
        instance.m8f_tenant_id == subscription.m8f_tenant_id,
        instance.id == subscription.process_instance_id,
    )
    profiles = session.scalars(
        select(subscription.property_paths)
        .distinct()
        .join(instance, ownership)
        .where(*conditions)
    )
    keys = []
    for profile in profiles:
        digest = _key_digest(command.payload, json.loads(profile))
        if digest is not None:
            keys.append(
                and_(
                    subscription.property_paths == profile,
                    subscription.correlation_digest == digest,
                )
            )
    if command.process_instance_id is not None:
        keys.append(subscription.correlation_digest == BY_INSTANCE_DIGEST)
    if not keys:
        raise _no_match(session, command, conditions)
    rows = session.execute(
        select(subscription.process_instance_id, subscription.task_guid)
        .join(instance, ownership)
        .where(*conditions, or_(*keys))
        .limit(2)
    ).all()
    if len(rows) > 1:
        raise AmbiguousMessageCorrelationError(
            "More than one waiting message subscription matches"
        )
    if not rows:
        raise _no_match(session, command, conditions)
    return rows[0].process_instance_id, rows[0].task_guid


def _request_digest(command: CorrelateMessageCommand) -> str:
    for value in (command.message_name, command.delivery_id):
        if (
            not isinstance(value, str)
            or not value.strip()
            or len(value) > 255
            or "\0" in value
        ):
            raise ValidationError(
                "Message name and delivery ID must be non-blank strings "
                "of at most 255 characters"
            )
    for selector in (command.process_definition_id, command.process_instance_id):
        if selector is not None and (
            type(selector) is not int or not 0 < selector <= 2**31 - 1
        ):
            raise ValidationError(
                "Process definition and instance IDs must be positive integers"
            )
    key = command.collaboration_correlation_key
    if key is not None and (
        not isinstance(key, str) or not key.strip() or len(key) > 255 or "\0" in key
    ):
        raise ValidationError("A correlation key must contain 1 to 255 characters")
    if not isinstance(command.payload, dict):
        raise ValidationError("Message payload must be a JSON object")
    try:
        normalized = json.loads(_canonical_json(command.payload))
        if normalized != command.payload:
            raise ValueError("payload changes when serialized")
        return _digest(
            [
                command.message_name,
                command.user_id,
                command.payload,
                command.process_definition_id,
                command.process_instance_id,
            ]
            + (
                [command.collaboration_correlation_key]
                if command.collaboration_correlation_key is not None
                else []
            )
        )
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValidationError("Message payload must be a JSON object") from exc


def correlate_message(
    session: Session,
    command: CorrelateMessageCommand,
) -> MessageDeliveryReceiptModel:
    request_digest = _request_digest(command)
    ensure_user_belongs_to_tenant(
        session, tenant_id=command.tenant_id, user_id=command.user_id
    )
    require_command_authorization(
        session,
        tenant_id=command.tenant_id,
        actor_user_id=command.user_id,
        command_key=MESSAGE_CORRELATE_COMMAND,
        resource_type="tenant",
        resource_id=command.tenant_id,
    )
    # SQLite ignores row locks. Acquire its writer lock and establish the
    # outer transaction before the savepoint, including in legacy driver mode.
    if session.get_bind().dialect.name == "sqlite":
        receipt_model = MessageDeliveryReceiptModel
        session.execute(
            update(receipt_model)
            .where(
                receipt_model.m8f_tenant_id == command.tenant_id,
                receipt_model.delivery_id == command.delivery_id,
            )
            .values(request_digest=receipt_model.request_digest)
        )
    with session.begin_nested():
        timestamp = datetime.now(UTC)
        identity = {
            "m8f_tenant_id": command.tenant_id,
            "delivery_id": command.delivery_id,
        }
        receipt = _get_or_create(
            session,
            MessageDeliveryReceiptModel,
            lookup=identity,
            values={
                **identity,
                "request_digest": request_digest,
                "_delivered_at": timestamp,
            },
            conflict_columns=["m8f_tenant_id", "delivery_id"],
        )
        if receipt.request_digest != request_digest:
            raise MessageDeliveryConflictError(
                "Delivery ID was already used with different inputs"
            )
        if receipt.outcome is not None:
            return receipt
        instance_id, task_guid = _matching_subscription(session, command)
        # Match the definition-before-instance lock order used by collaboration
        # starts, scheduler delivery, task completion, and lifecycle operations.
        from m8flow_core.services.collaborations import lock_collaboration_instance
        from m8flow_core.services.signal_registry import lock_process_instance

        instance = session.get(ProcessInstanceModel, instance_id)
        if instance is not None:
            lock_collaboration_instance(session, instance)
            lock_process_instance(session, instance)
        if instance is None or _matching_subscription(session, command) != (
            instance_id,
            task_guid,
        ):
            raise _no_longer_waiting(command)
        receipt.outcome = _deliver(session, instance, task_guid, command, timestamp)
        receipt.process_instance_id = instance_id
        receipt.task_guid = task_guid
        session.flush()
        return receipt


def _deliver(
    session: Session,
    instance: ProcessInstanceModel,
    task_guid: str,
    command: CorrelateMessageCommand,
    timestamp: datetime,
) -> str:
    if (
        command.collaboration_correlation_key is not None
        and instance.collaboration_correlation_key
        != command.collaboration_correlation_key
    ):
        raise NotFoundError("No waiting message subscription matches")
    state = instance.workflow_state_json
    if state is None:
        raise _no_longer_waiting(command)
    workflow = runtime._restore_workflow(
        state,
        data_store_session=session,
        service_task_context=runtime._service_task_execution_context(
            tenant_id=command.tenant_id,
            process_instance_id=instance.id,
            process_definition_id=instance.bpmn_process_definition_id,
        ),
    )
    task = workflow.event_manager.tasks.get(UUID(task_guid))
    event_start = None
    if task is None:
        event_start = next(
            (
                (scope, name, start)
                for scope, name, start in message_event_starts(workflow)
                if event_subprocess_subscription_id(scope, start) == task_guid
            ),
            None,
        )
    if event_start is not None:
        scope, _, start_spec = event_start
        event = start_spec.event_definition
        data = scope_data(scope)
    else:
        event = getattr(getattr(task, "task_spec", None), "event_definition", None)
        data = task.data if task is not None else {}
    digest = (
        _key_digest(command.payload, event.property_paths)
        if isinstance(event, RuntimeMessageDefinition)
        else None
    )
    if (
        (event_start is None and (task is None or task.state != TaskState.WAITING))
        or not isinstance(event, RuntimeMessageDefinition)
        or event.name != command.message_name
        or digest is None
        or _key_digest(data, event.binding_paths) != digest
    ):
        raise _no_longer_waiting(command)
    if event_start is not None:
        scope, name, start_spec = event_start
        task = trigger_event_subprocess(
            workflow,
            scope,
            name,
            start_spec,
            start_spec.extensions.get("m8f_interrupting", True),
        )
        if task is None:
            raise _no_longer_waiting(command)
        # The handler starts from the scope's current data, including values
        # entered after the instance started.
        seed_handler_data(task, data)
    task.task_spec.catch(task, BpmnEvent(event, payload=command.payload))
    task.task_spec._update(task)
    rearm_boundary(task)
    try:
        runtime._run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=command.tenant_id,
            process_instance=instance,
            workflow=workflow,
            occurred_at=timestamp,
        )
    except (
        ServiceTaskExecutionError,
        CompensationExecutionError,
        WorkflowTaskException,
    ):
        return "workflow_error"
    runtime._persist_workflow_state(session, instance, workflow, occurred_at=timestamp)
    runtime._sync_inactive_work_items(
        session, process_instance=instance, workflow=workflow, occurred_at=timestamp
    )
    runtime._materialize_ready_manual_tasks(
        session, process_instance=instance, workflow=workflow, occurred_at=timestamp
    )
    runtime._update_process_instance_status_from_workflow(
        instance, workflow, occurred_at=timestamp
    )
    return "delivered"
