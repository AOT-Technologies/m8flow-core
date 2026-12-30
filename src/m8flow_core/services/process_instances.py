#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from m8flow_core.errors import (
    DuplicateBusinessKeyError,
    InvalidStateError,
    NotFoundError,
    ValidationError,
)
from m8flow_core.models.bpmn_process import BpmnProcessModel
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.process_instance import (
    HOLDS_BUSINESS_KEY,
    KEY_RELEASING_STATUSES,
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessInstanceEventModel,
    ProcessLifecycleEventType,
    TaskEventType,
)
from m8flow_core.models.process_instance_metadata import (
    ProcessInstanceMetadataModel,
)
from m8flow_core.models.scheduler_job import (
    SchedulerJobModel,
    SchedulerJobType,
)
from m8flow_core.models.task import M8F_TERMINATED_TASK_STATE
from m8flow_core.services.authorization import (
    PROCESS_RETRY_COMMAND,
    PROCESS_SUSPEND_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.collaborations import lock_collaboration_instance
from m8flow_core.services.process_retry_validation import (
    reject_unhandled_script_task_retry,
)
from m8flow_core.services.scheduler_jobs import (
    build_scheduler_job_key,
    delete_scheduler_job,
    upsert_scheduler_job,
)
from m8flow_core.services.tenant_users import (
    ensure_user_belongs_to_tenant,
)
from m8flow_core.services.work_items import (
    WorkItemState,
    close_work_item,
    reopen_work_item,
)


def normalize_business_key(value: object) -> str | None:
    """Return the trimmed key, or ``None`` when no key was given."""
    if value is None:
        return None
    key = value.strip() if isinstance(value, str) else ""
    if (
        not 1 <= len(key) <= 255
        or "\x00" in key
        # A lone surrogate from a JSON escape cannot be stored as text.
        or any("\ud800" <= character <= "\udfff" for character in key)
    ):
        raise ValidationError(
            "A business key must be text with 1 to 255 valid characters"
        )
    return key


def find_business_key_holder(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    business_key: str,
) -> tuple[int, str] | None:
    """Return the ID and status of the unfinished instance with this key."""
    holder = session.execute(
        select(ProcessInstanceModel.id, ProcessInstanceModel.status).where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.process_model_identifier == process_model_identifier,
            ProcessInstanceModel.business_key == business_key,
            ProcessInstanceModel.status.not_in(KEY_RELEASING_STATUSES),
        )
    ).first()
    return None if holder is None else (holder.id, holder.status)


def require_free_business_key(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    business_key: str,
) -> None:
    """Raise ``DuplicateBusinessKeyError`` if this session sees a holder."""
    holder = find_business_key_holder(
        session,
        tenant_id=tenant_id,
        process_model_identifier=process_model_identifier,
        business_key=business_key,
    )
    if holder is not None:
        raise DuplicateBusinessKeyError(
            process_model_identifier=process_model_identifier,
            business_key=business_key,
            process_instance_id=holder[0],
            status=holder[1],
        )


def create_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    process_model_display_name: str,
    process_initiator_id: int,
    bpmn_process_definition_id: int,
    bpmn_process_id: int,
    summary: str | None = None,
    process_version: int = 1,
    created_at: datetime | None = None,
    updated_at: datetime | None = None,
    business_key: str | None = None,
) -> ProcessInstanceModel:
    business_key = normalize_business_key(business_key)
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=process_initiator_id,
    )
    definition_id = session.scalar(
        select(BpmnProcessDefinitionModel.id).where(
            BpmnProcessDefinitionModel.id == bpmn_process_definition_id,
            BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
        )
    )
    if definition_id is None:
        raise NotFoundError(
            f"BPMN process definition {bpmn_process_definition_id} was not found "
            f"for tenant {tenant_id}"
        )
    process_id = session.scalar(
        select(BpmnProcessModel.id).where(
            BpmnProcessModel.id == bpmn_process_id,
            BpmnProcessModel.m8f_tenant_id == tenant_id,
        )
    )
    if process_id is None:
        raise NotFoundError(
            f"BPMN process {bpmn_process_id} was not found for tenant {tenant_id}"
        )

    occurred_at = _resolve_timestamp(created_at)
    values = {
        "m8f_tenant_id": tenant_id,
        "process_model_identifier": process_model_identifier,
        "process_model_display_name": process_model_display_name,
        "summary": summary,
        "process_initiator_id": process_initiator_id,
        "bpmn_process_definition_id": bpmn_process_definition_id,
        "bpmn_process_id": bpmn_process_id,
        "status": ProcessInstanceStatus.not_started.value,
        "created_at": occurred_at,
        "updated_at": updated_at if updated_at is not None else occurred_at,
    }
    if business_key is not None:
        return _insert_with_business_key(session, business_key, values)
    process_instance = ProcessInstanceModel(**values)
    session.add(process_instance)
    session.flush()
    return process_instance


def _insert_with_business_key(
    session: Session, business_key: str, values: dict[str, Any]
) -> ProcessInstanceModel:
    """Insert the instance unless an unfinished one already has the key.

    The unique index decides, so simultaneous starts cannot both succeed. The
    conflict is skipped without a savepoint: on SQLite, releasing the outermost
    savepoint would commit the instance before the caller does.
    """
    dialect = session.get_bind().dialect.name
    if dialect not in {"postgresql", "sqlite"}:
        raise ValidationError("A business key needs PostgreSQL or SQLite")
    dialect_insert = postgresql_insert if dialect == "postgresql" else sqlite_insert
    model = ProcessInstanceModel
    statement = (
        dialect_insert(model)
        .values(**values, business_key=business_key)
        .on_conflict_do_nothing(
            index_elements=[
                model.m8f_tenant_id,
                model.process_model_identifier,
                model.business_key,
            ],
            index_where=HOLDS_BUSINESS_KEY,
        )
        .returning(model)
    )
    session.flush()
    for _ in range(3):
        process_instance = session.scalar(statement)
        if process_instance is not None:
            return process_instance
        require_free_business_key(
            session,
            tenant_id=values["m8f_tenant_id"],
            process_model_identifier=values["process_model_identifier"],
            business_key=business_key,
        )
        # The other instance finished after the insert, so its key is free now.
    raise InvalidStateError(
        f"Business key {business_key} is in use; try starting the process again"
    )


def get_process_instance(
    session: Session, *, tenant_id: str, process_instance_id: int
) -> ProcessInstanceModel:
    return _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id
    )


def list_process_instances(
    session: Session,
    *,
    tenant_id: str,
    status: ProcessInstanceStatus | str | None = None,
) -> list[ProcessInstanceModel]:
    stmt = select(ProcessInstanceModel).where(
        ProcessInstanceModel.m8f_tenant_id == tenant_id
    )
    if status is not None:
        stmt = stmt.where(ProcessInstanceModel.status == _normalize_status(status))
    stmt = stmt.order_by(ProcessInstanceModel.id)
    return list(session.scalars(stmt).all())


def list_error_process_instances(
    session: Session,
    *,
    tenant_id: str,
) -> list[ProcessInstanceModel]:
    return list_process_instances(
        session,
        tenant_id=tenant_id,
        status=ProcessInstanceStatus.error,
    )


def list_suspended_process_instances(
    session: Session,
    *,
    tenant_id: str,
) -> list[ProcessInstanceModel]:
    return list_process_instances(
        session,
        tenant_id=tenant_id,
        status=ProcessInstanceStatus.suspended,
    )


def list_terminated_process_instances(
    session: Session,
    *,
    tenant_id: str,
) -> list[ProcessInstanceModel]:
    return list_process_instances(
        session,
        tenant_id=tenant_id,
        status=ProcessInstanceStatus.terminated,
    )


def record_process_instance_event(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    event_type: (ProcessLifecycleEventType | TaskEventType | str),
    occurred_at: datetime | None = None,
    task_guid: str | None = None,
    user_id: int | None = None,
    assignment: dict[str, object] | None = None,
) -> ProcessInstanceEventModel:
    if user_id is not None:
        ensure_user_belongs_to_tenant(
            session,
            tenant_id=tenant_id,
            user_id=user_id,
        )
    _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id
    )
    event = ProcessInstanceEventModel(
        m8f_tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        task_guid=task_guid,
        event_type=event_type,
        occurred_at=occurred_at or datetime.now(UTC),
        user_id=user_id,
        assignment=assignment,
    )
    session.add(event)
    session.flush()
    return event


def get_process_instance_events(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> list[ProcessInstanceEventModel]:
    _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id
    )
    stmt = (
        select(ProcessInstanceEventModel)
        .where(
            ProcessInstanceEventModel.m8f_tenant_id == tenant_id,
            ProcessInstanceEventModel.process_instance_id == process_instance_id,
        )
        .order_by(
            ProcessInstanceEventModel.occurred_at,
            ProcessInstanceEventModel.id,
        )
    )
    return list(session.scalars(stmt).all())


def as_utc(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def upsert_process_instance_metadata(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    key: str,
    value: str,
    updated_at: datetime,
    created_at: datetime | None = None,
) -> ProcessInstanceMetadataModel:
    _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id
    )
    updated_at = as_utc(updated_at)
    metadata = session.scalar(
        select(ProcessInstanceMetadataModel).where(
            ProcessInstanceMetadataModel.m8f_tenant_id == tenant_id,
            ProcessInstanceMetadataModel.process_instance_id == process_instance_id,
            ProcessInstanceMetadataModel.key == key,
        )
    )
    if metadata is None:
        metadata = ProcessInstanceMetadataModel(
            m8f_tenant_id=tenant_id,
            process_instance_id=process_instance_id,
            key=key,
            value=value,
            updated_at=updated_at,
            created_at=(created_at if created_at is not None else updated_at),
        )
        session.add(metadata)
    else:
        # Each write is a new version, told apart by its time. MySQL keeps whole
        # seconds, so a version is at least one second after the previous one.
        previous = as_utc(metadata.updated_at)
        updated_at = max(updated_at, previous + timedelta(seconds=1))
        metadata.value = value
        metadata.updated_at = updated_at
        if created_at is not None:
            metadata.created_at = created_at

    session.flush()
    return metadata


def suspend_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    user_id: int,
    suspended_at: datetime | None = None,
) -> ProcessInstanceModel:
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
    )
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        lock=True,
    )
    from m8flow_core.services.signal_registry import lock_process_instance

    lock_process_instance(session, process_instance)
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=PROCESS_SUSPEND_COMMAND,
        resource_type="process_instance",
        resource_id=process_instance.id,
    )
    if process_instance.status == ProcessInstanceStatus.suspended.value:
        return process_instance
    if process_instance.has_terminal_status():
        raise InvalidStateError("Cannot suspend a terminal process instance")

    occurred_at = _resolve_timestamp(suspended_at)
    process_instance.status = ProcessInstanceStatus.suspended.value
    process_instance.updated_at = occurred_at
    from m8flow_core.services.message_registry import retire_instance_messages

    retire_instance_messages(session, process_instance)
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        event_type=ProcessLifecycleEventType.process_instance_suspended,
        occurred_at=occurred_at,
        user_id=user_id,
    )
    session.flush()
    return process_instance


def error_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    user_id: int | None = None,
    errored_at: datetime | None = None,
    execution_failed: bool = False,
) -> ProcessInstanceModel:
    """Mark an instance as ``error``.

    ``execution_failed`` is for the runtime reporting a failure of its own,
    which is also how a failed undo step puts a ``cancelling`` instance in
    ``error``.
    """
    if user_id is not None:
        ensure_user_belongs_to_tenant(
            session,
            tenant_id=tenant_id,
            user_id=user_id,
        )
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        lock=True,
    )
    from m8flow_core.services.signal_registry import (
        lock_process_instance,
        retire_instance_signals,
    )

    if not execution_failed:
        # The runtime may save its own failure in a separate session, which
        # would wait for the lock its caller holds.
        lock_process_instance(session, process_instance)
    if process_instance.status == ProcessInstanceStatus.error.value:
        return process_instance
    if process_instance.status == ProcessInstanceStatus.complete.value:
        raise InvalidStateError("Cannot mark a completed process instance as errored")
    if process_instance.status == ProcessInstanceStatus.terminated.value:
        raise InvalidStateError("Cannot mark a terminated process instance as errored")
    if process_instance.status == ProcessInstanceStatus.cancelled.value:
        raise InvalidStateError("Cannot mark a cancelled process instance as errored")
    if not execution_failed and _cancel_was_started(process_instance):
        # A retry would reopen the main flow that the cancel stopped.
        raise InvalidStateError(
            "Cannot mark a process instance that is being cancelled as errored"
        )

    occurred_at = _resolve_timestamp(errored_at)
    from m8flow_core.services.message_registry import retire_instance_messages

    retire_instance_messages(session, process_instance)
    retire_instance_signals(session, process_instance)
    process_instance.status = ProcessInstanceStatus.error.value
    process_instance.ended_at = occurred_at
    process_instance.updated_at = occurred_at
    _close_process_instance_runtime_state(
        session,
        process_instance,
        occurred_at=occurred_at,
        user_id=user_id,
    )
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        event_type=ProcessLifecycleEventType.process_instance_error,
        occurred_at=occurred_at,
        user_id=user_id,
    )
    session.flush()
    return process_instance


def _cancel_was_started(process_instance: ProcessInstanceModel) -> bool:
    """Whether a cancel started its undo, whatever the status is since."""
    state = json.loads(process_instance.workflow_state_json or "{}")
    runs = state.get("m8f_compensation", {}).get("runs", {})
    return any(run.get("cancel_instance") for run in runs.values())


def schedule_process_instance_retry(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    user_id: int,
    retry_at: datetime,
    scheduled_at: datetime | None = None,
) -> SchedulerJobModel:
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
    )
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        lock=True,
    )
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=PROCESS_RETRY_COMMAND,
        resource_type="process_instance",
        resource_id=process_instance.id,
    )
    if process_instance.status != ProcessInstanceStatus.error.value:
        raise InvalidStateError(
            "Only errored process instances can be scheduled for retry"
        )
    # A scheduled process retry executes the same restart path as the direct
    # command, so reject unsupported isolated Script Task failures here too.
    reject_unhandled_script_task_retry(process_instance)

    occurred_at = _resolve_timestamp(scheduled_at)
    return upsert_scheduler_job(
        session,
        tenant_id=tenant_id,
        job_key=_process_retry_scheduler_job_key(
            process_instance_id=process_instance.id
        ),
        job_type=SchedulerJobType.process_retry,
        process_instance_id=process_instance.id,
        bpmn_process_definition_id=process_instance.bpmn_process_definition_id,
        run_at=retry_at,
        payload_json={
            "requested_by_user_id": user_id,
            "scheduled_at": occurred_at.isoformat(),
        },
        updated_at=occurred_at,
        created_at=occurred_at,
    )


def _close_process_instance_runtime_state(
    session: Session,
    process_instance: ProcessInstanceModel,
    *,
    occurred_at: datetime,
    user_id: int | None,
    task_state: str = M8F_TERMINATED_TASK_STATE,
    work_item_state: WorkItemState = WorkItemState.TERMINATED,
) -> None:
    from m8flow_core.services.task_variable_search import clear_projection

    clear_projection(session, process_instance)
    process_instance.task_updated_at = occurred_at
    for task in process_instance.tasks:
        if task.state != TaskState.get_name(TaskState.COMPLETED):
            task.state = task_state
        if task.ended_at is None:
            task.ended_at = occurred_at
        if task.future_task is not None:
            task.future_task.completed = True
            task.future_task.archived_for_process_instance_status = True
            task.future_task.updated_at = occurred_at

    for work_item in process_instance.work_items:
        if work_item.completed:
            continue
        work_item = session.merge(work_item)
        close_work_item(
            work_item,
            state=work_item_state,
            occurred_at=occurred_at,
            user_id=user_id,
        )


def _reopen_process_instance_runtime_state(
    session: Session,
    process_instance: ProcessInstanceModel,
    *,
    occurred_at: datetime,
) -> None:
    process_instance.task_updated_at = occurred_at
    for task in process_instance.tasks:
        if task.state != M8F_TERMINATED_TASK_STATE:
            continue
        task.state = TaskState.get_name(TaskState.READY)
        task.started_at = None
        task.ended_at = None
        if task.future_task is not None:
            task.future_task.completed = False
            task.future_task.archived_for_process_instance_status = False
            task.future_task.updated_at = occurred_at

    # Work that was finished or cancelled before the failure stays as it was.
    for work_item in process_instance.work_items:
        if work_item.task_status == WorkItemState.TERMINATED.value:
            reopen_work_item(work_item, occurred_at=occurred_at)


def _delete_scheduled_process_retry_job(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> None:
    delete_scheduler_job(
        session,
        tenant_id=tenant_id,
        job_key=_process_retry_scheduler_job_key(
            process_instance_id=process_instance_id
        ),
    )


def get_process_instance_metadata(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> list[ProcessInstanceMetadataModel]:
    _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id
    )
    stmt = (
        select(ProcessInstanceMetadataModel)
        .where(
            ProcessInstanceMetadataModel.m8f_tenant_id == tenant_id,
            ProcessInstanceMetadataModel.process_instance_id == process_instance_id,
        )
        .order_by(
            ProcessInstanceMetadataModel.key,
            ProcessInstanceMetadataModel.id,
        )
    )
    return list(session.scalars(stmt).all())


def _load_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    lock: bool = False,
) -> ProcessInstanceModel:
    process_instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.id == process_instance_id,
        )
    )
    if process_instance is None:
        raise NotFoundError(
            "Process instance "
            f"{process_instance_id} was not found for tenant {tenant_id}"
        )
    if lock:
        from m8flow_core.services.signal_registry import lock_event_instance

        lock_collaboration_instance(session, process_instance)
        lock_event_instance(session, process_instance)
    return process_instance


def _normalize_status(status: ProcessInstanceStatus | str) -> str:
    return ProcessInstanceStatus(status).value


def _process_retry_scheduler_job_key(*, process_instance_id: int) -> str:
    return build_scheduler_job_key(
        job_type=SchedulerJobType.process_retry,
        process_instance_id=process_instance_id,
    )


def _resolve_timestamp(timestamp: datetime | None) -> datetime:
    return timestamp or datetime.now(UTC)
