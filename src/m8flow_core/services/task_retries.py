#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Manual retry operation for one failed task run."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any
from uuid import UUID

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import delete, select, update
from sqlalchemy.engine import Connection
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from m8flow_core.application.queries import (
    TaskRetryAttemptSummary,
    TaskRetryAvailability,
    TaskRetryUnavailableReason,
)
from m8flow_core.errors import (
    CompensationExecutionError,
    DataStoreConflictError,
    DataStoreExecutionError,
    NonRetryableTaskError,
    NotFoundError,
    RetryInstanceStateError,
    ServiceTaskExecutionError,
    TaskRetryLimitExceededError,
    UnknownTaskRunError,
    ValidationError,
)
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessInstanceEventModel,
    ProcessLifecycleEventType,
)
from m8flow_core.models.task import TaskModel
from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
from m8flow_core.services.authorization import (
    TASK_RETRY_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.manual_task_retries import (
    DEFAULT_MANUAL_RETRIES,
    MANUAL_RETRY_CHECKPOINT_KEY,
    manual_retry_limit_for_task,
)
from m8flow_core.services.process_instances import (
    _delete_scheduled_process_retry_job,
    _load_process_instance,
    _resolve_timestamp,
    error_process_instance,
    record_process_instance_event,
)
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.workflow_engine import _restore_workflow

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _RetryEligibility:
    task_run_uuid: UUID
    canonical_task_run_id: str
    attempt_limit: int
    attempts: tuple[TaskRetryAttemptSummary, ...]
    checkpoint_state: Any


class _RetryNotAvailableError(Exception):
    def __init__(
        self,
        reason: TaskRetryUnavailableReason,
        error: Exception,
        *,
        attempt_limit: int | None = None,
        attempts: tuple[TaskRetryAttemptSummary, ...] = (),
    ) -> None:
        super().__init__(str(error))
        self.reason = reason
        self.error = error
        self.attempt_limit = attempt_limit
        self.attempts = attempts


def _attempt_summaries(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    canonical_task_run_id: str,
) -> tuple[TaskRetryAttemptSummary, ...]:
    rows = session.scalars(
        select(TaskRetryAttemptModel)
        .where(
            TaskRetryAttemptModel.m8f_tenant_id == process_instance.m8f_tenant_id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == canonical_task_run_id,
        )
        .order_by(TaskRetryAttemptModel.attempt_number)
    )
    return tuple(
        TaskRetryAttemptSummary(
            attempt_number=row.attempt_number,
            outcome=row.outcome,
            started_at=row.started_at,
            finished_at=row.finished_at,
            failure_type=row.failure_type,
        )
        for row in rows
    )


def _task_retry_usage(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    task_run_id: str,
) -> tuple[int, tuple[TaskRetryAttemptSummary, ...]] | None:
    try:
        canonical_task_run_id = str(UUID(task_run_id))
    except (TypeError, ValueError):
        return None
    task = session.scalar(
        select(TaskModel).where(
            TaskModel.m8f_tenant_id == process_instance.m8f_tenant_id,
            TaskModel.process_instance_id == process_instance.id,
            TaskModel.guid == canonical_task_run_id,
        )
    )
    definition = process_instance.bpmn_process_definition
    if (
        task is None
        or task.task_definition.typename.lower() not in {"servicetask", "scripttask"}
        or definition is None
        or definition.source_bpmn_xml is None
    ):
        return None
    source_task_id = task.task_definition.properties_json.get("__m8f_task_identifier")
    if not isinstance(source_task_id, str):
        source_task_id = task.task_definition.bpmn_identifier.rsplit("::", 1)[-1]
    attempt_limit = None
    scope_name = task.task_definition.properties_json.get("__m8f_retry_scope")
    if process_instance.workflow_state_json is not None:
        try:
            state_payload = json.loads(process_instance.workflow_state_json)
        except (TypeError, ValueError):
            state_payload = {}
        scoped_limits = state_payload.get("m8f_manual_retry_limits_by_scope")
        if isinstance(scoped_limits, dict) and isinstance(scope_name, str):
            scope_limits = scoped_limits.get(scope_name)
            if isinstance(scope_limits, dict):
                attempt_limit = scope_limits.get(source_task_id, DEFAULT_MANUAL_RETRIES)
    if attempt_limit is None:
        attempt_limit = manual_retry_limit_for_task(
            definition.source_bpmn_xml,
            source_task_id,
        )
    attempts = _attempt_summaries(
        session,
        process_instance=process_instance,
        canonical_task_run_id=canonical_task_run_id,
    )
    return attempt_limit, attempts


def _availability_with_usage(
    *,
    available: bool,
    reason: TaskRetryUnavailableReason | None,
    attempt_limit: int | None,
    attempts: tuple[TaskRetryAttemptSummary, ...],
) -> TaskRetryAvailability:
    attempts_used = len(attempts) if attempt_limit is not None else None
    attempts_remaining = (
        max(attempt_limit - len(attempts), 0) if attempt_limit is not None else None
    )
    return TaskRetryAvailability(
        available=available,
        reason=reason,
        attempt_limit=attempt_limit,
        attempts_used=attempts_used,
        attempts_remaining=attempts_remaining,
        attempts=attempts,
    )


def _resolve_retry_eligibility(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    task_run_id: str,
    reserved_attempt_number: int | None = None,
) -> _RetryEligibility:
    if process_instance.status != ProcessInstanceStatus.error.value:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.process_not_in_error,
            RetryInstanceStateError("Only errored process instances can retry a task"),
        )
    if process_instance.workflow_state_json is None:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.workflow_state_missing,
            UnknownTaskRunError("The failed task run has no persisted workflow state"),
        )

    try:
        task_run_uuid = UUID(task_run_id)
    except (TypeError, ValueError) as exc:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.task_run_unknown,
            UnknownTaskRunError(
                f"Task run {task_run_id!r} is stale or missing from workflow state"
            ),
        ) from exc
    canonical_task_run_id = str(task_run_uuid)

    from m8flow_core.services.workflow_runtime import runtime_task, runtime_tasks
    from m8flow_core.services.workflow_state import (
        TaskRetryCheckpointError,
        _decode_task_retry_checkpoint,
    )

    current_workflow = _restore_workflow(process_instance.workflow_state_json)
    try:
        failed_task = runtime_task(current_workflow, task_run_uuid)
    except (KeyError, NotFoundError) as exc:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.task_run_unknown,
            UnknownTaskRunError(
                f"Task run {task_run_id!r} is stale or missing from workflow state"
            ),
        ) from exc
    if failed_task.state != TaskState.ERROR:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.task_run_not_currently_failed,
            NonRetryableTaskError("The selected task run is not currently failed"),
        )
    task_type = type(failed_task.task_spec).__name__.lower()
    if task_type not in {"servicetask", "scripttask"}:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.unsupported_task_type,
            NonRetryableTaskError(
                "Only failed Service Tasks and Script Tasks can retry"
            ),
        )
    definition = process_instance.bpmn_process_definition
    if definition is None or definition.source_bpmn_xml is None:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.definition_unavailable,
            UnknownTaskRunError("The pinned BPMN definition is unavailable"),
        )
    bpmn_task_id = getattr(failed_task.task_spec, "bpmn_id", None)
    if not isinstance(bpmn_task_id, str):
        bpmn_task_id = failed_task.task_spec.name.rsplit("::", 1)[-1]
    scoped_retry_limits = getattr(
        current_workflow, "_m8f_manual_retry_limits_by_scope", {}
    )
    if scoped_retry_limits:
        from m8flow_core.services.workflow_runtime import (
            _task_definition_identifier_prefix,
        )

        scope_name = (
            _task_definition_identifier_prefix(
                failed_task.workflow,
                collaboration=process_instance.collaboration_correlation_key
                is not None,
            )
            or failed_task.workflow.spec.name
        )
        scope_limits = scoped_retry_limits.get(scope_name)
    else:
        scope_limits = None
    maximum = (
        scope_limits.get(bpmn_task_id, DEFAULT_MANUAL_RETRIES)
        if scope_limits is not None
        else manual_retry_limit_for_task(definition.source_bpmn_xml, bpmn_task_id)
    )
    attempts = _attempt_summaries(
        session,
        process_instance=process_instance,
        canonical_task_run_id=canonical_task_run_id,
    )
    # A reservation that is about to run must not count against itself.
    count = sum(
        attempt.attempt_number != reserved_attempt_number for attempt in attempts
    )
    failed_runs = runtime_tasks(current_workflow, state=TaskState.ERROR)
    if len(failed_runs) != 1:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.multiple_failed_runs,
            NonRetryableTaskError(
                "Manual retry requires exactly one current failed task run"
            ),
            attempt_limit=maximum,
            attempts=attempts,
        )
    if count >= maximum:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.retry_limit_reached,
            TaskRetryLimitExceededError(
                f"Task run {canonical_task_run_id!r} has reached its manual retry "
                f"limit of {maximum}"
            ),
            attempt_limit=maximum,
            attempts=attempts,
        )
    checkpoint = failed_task.internal_data.get(MANUAL_RETRY_CHECKPOINT_KEY)
    if not isinstance(checkpoint, str):
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.checkpoint_missing,
            UnknownTaskRunError("The task run has no pre-execution retry checkpoint"),
            attempt_limit=maximum,
            attempts=attempts,
        )
    try:
        checkpoint_state = _decode_task_retry_checkpoint(failed_task, checkpoint)
    except TaskRetryCheckpointError as exc:
        raise _RetryNotAvailableError(
            TaskRetryUnavailableReason.checkpoint_invalid,
            UnknownTaskRunError(
                f"Task run {canonical_task_run_id!r} has an invalid or unsupported "
                "pre-execution retry checkpoint"
            ),
            attempt_limit=maximum,
            attempts=attempts,
        ) from exc
    return _RetryEligibility(
        task_run_uuid=task_run_uuid,
        canonical_task_run_id=canonical_task_run_id,
        attempt_limit=maximum,
        attempts=attempts,
        checkpoint_state=checkpoint_state,
    )


def can_retry_failed_task(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    task_run_id: str,
    user_id: int,
) -> TaskRetryAvailability:
    """Return the current retry eligibility and a stable reason when unavailable."""
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=TASK_RETRY_COMMAND,
        resource_type="process_instance",
        resource_id=process_instance_id,
    )
    try:
        eligibility = _resolve_retry_eligibility(
            session,
            process_instance=process_instance,
            task_run_id=task_run_id,
        )
    except _RetryNotAvailableError as unavailable:
        attempt_limit = unavailable.attempt_limit
        attempts = unavailable.attempts
        if attempt_limit is None:
            usage = _task_retry_usage(
                session,
                process_instance=process_instance,
                task_run_id=task_run_id,
            )
            if usage is not None:
                attempt_limit, attempts = usage
        return _availability_with_usage(
            available=False,
            reason=unavailable.reason,
            attempt_limit=attempt_limit,
            attempts=attempts,
        )
    return _availability_with_usage(
        available=True,
        reason=None,
        attempt_limit=eligibility.attempt_limit,
        attempts=eligibility.attempts,
    )


def retry_failed_task(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    task_run_id: str,
    user_id: int,
    retried_at: datetime | None = None,
    request_metadata: dict[str, Any] | None = None,
    commit_attempt: bool = False,
) -> ProcessInstanceModel:
    """Retry a failed Service Task or Script Task from its pre-run snapshot.

    The caller owns the transaction. A started attempt is flushed before task
    execution and is marked failed even if restoring the snapshot fails.

    With ``commit_attempt=True``, the attempt and its lifecycle event are
    committed on ``session`` before the task runs, together with any other
    pending work in that session. A later rollback or a crash then cannot
    return the attempt to the retry allowance after an external call. The
    retry result itself still belongs to the caller's transaction.
    """
    if commit_attempt:
        _require_committable_session(session)
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    if not isinstance(task_run_id, str):
        raise ValidationError("task_run_id must be a UUID string")
    if retried_at is not None and (
        retried_at.tzinfo is None or retried_at.utcoffset() is None
    ):
        raise ValidationError("retried_at must be timezone-aware")
    if request_metadata is not None:
        try:
            json.dumps(request_metadata, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValidationError("request_metadata must be JSON serializable") from exc

    instance_exists = session.scalar(
        select(ProcessInstanceModel.id).where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.id == process_instance_id,
        )
    )
    if instance_exists is None:
        raise NotFoundError(
            "Process instance "
            f"{process_instance_id} was not found for tenant {tenant_id}"
        )
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=TASK_RETRY_COMMAND,
        resource_type="process_instance",
        resource_id=process_instance_id,
    )

    # Authorization runs first so denied requests do not hold this lock.
    process_instance = _lock_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    # UUID accepts multiple textual representations. Persist and query using
    # its canonical form so those representations cannot split the retry budget.
    try:
        eligibility = _resolve_retry_eligibility(
            session,
            process_instance=process_instance,
            task_run_id=task_run_id,
        )
    except _RetryNotAvailableError as unavailable:
        raise unavailable.error from None
    timestamp = _resolve_timestamp(retried_at).astimezone(UTC)
    attempt = TaskRetryAttemptModel(
        m8f_tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        task_run_id=eligibility.canonical_task_run_id,
        # Numbers can have gaps: a reservation that never ran is withdrawn.
        attempt_number=(
            eligibility.attempts[-1].attempt_number + 1 if eligibility.attempts else 1
        ),
        actor_user_id=user_id,
        request_metadata=request_metadata,
        started_at=timestamp,
        outcome="running",
    )
    session.add(attempt)
    session.flush()
    event = record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        event_type=ProcessLifecycleEventType.process_instance_retried,
        occurred_at=timestamp,
        user_id=user_id,
    )
    if not commit_attempt:
        return _run_reserved_attempt(
            session,
            process_instance=process_instance,
            eligibility=eligibility,
            attempt=attempt,
            user_id=user_id,
            timestamp=timestamp,
        )

    session.commit()
    attempt_id = attempt.id
    event_id = event.id
    attempt_execution_started = False
    try:
        # The commit released the instance lock, so another command may have
        # changed the instance. Check again before anything runs.
        process_instance = _lock_process_instance(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
        )
        session.refresh(process_instance)
        eligibility = _resolve_retry_eligibility(
            session,
            process_instance=process_instance,
            task_run_id=task_run_id,
            reserved_attempt_number=attempt.attempt_number,
        )
        attempt_execution_started = True
        return _run_reserved_attempt(
            session,
            process_instance=process_instance,
            eligibility=eligibility,
            attempt=attempt,
            user_id=user_id,
            timestamp=timestamp,
        )
    except _RetryNotAvailableError as unavailable:
        # Nothing ran, so withdraw the attempt and its event.
        _withdraw_attempt_before_task_execution(
            session,
            tenant_id=tenant_id,
            attempt_id=attempt_id,
            event_id=event_id,
        )
        raise unavailable.error from None
    except Exception as exc:
        if attempt_execution_started:
            _commit_failed_attempt(
                session,
                tenant_id=tenant_id,
                attempt_id=attempt_id,
                failure=exc,
                finished_at=timestamp,
            )
        else:
            _withdraw_attempt_before_task_execution(
                session,
                tenant_id=tenant_id,
                attempt_id=attempt_id,
                event_id=event_id,
            )
        raise


def _require_committable_session(session: Session) -> None:
    if (
        session.in_nested_transaction()
        or isinstance(session.get_bind(ProcessInstanceModel), Connection)
        or getattr(session, "_trans_context_manager", None) is not None
    ):
        raise ValidationError(
            "commit_attempt requires a Session that is bound to an Engine and is "
            "not inside a savepoint or transaction context manager"
        )


def _lock_process_instance(
    session: Session, *, tenant_id: str, process_instance_id: int
) -> ProcessInstanceModel:
    # The instance row is the serialization point for all retry requests. This
    # write also obtains SQLite's writer lock, where SELECT FOR UPDATE is absent.
    session.execute(
        update(ProcessInstanceModel)
        .where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.id == process_instance_id,
        )
        .values(updated_at=ProcessInstanceModel.updated_at)
    )
    return _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        lock=True,
    )


def _commit_failed_attempt(
    session: Session,
    *,
    tenant_id: str,
    attempt_id: int,
    failure: Exception,
    finished_at: datetime,
) -> None:
    """Discard the interrupted retry and close its committed attempt as failed."""
    session.rollback()
    # Database errors render the statement and its parameters, which can hold
    # workflow data. Keep only the driver's own message.
    message = str(getattr(failure, "orig", None) or failure)
    try:
        session.execute(
            update(TaskRetryAttemptModel)
            .where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                TaskRetryAttemptModel.id == attempt_id,
            )
            .values(
                outcome="failed",
                finished_at=finished_at,
                failure_type=type(failure).__name__[:255],
                failure_message=message[:4000],
            )
        )
        session.commit()
    except SQLAlchemyError:
        # The caller needs the original error. The attempt stays counted.
        session.rollback()


def _withdraw_attempt_before_task_execution(
    session: Session, *, tenant_id: str, attempt_id: int, event_id: int
) -> None:
    """Remove a committed reservation when task execution never began."""
    session.rollback()
    try:
        session.execute(
            delete(ProcessInstanceEventModel).where(
                ProcessInstanceEventModel.m8f_tenant_id == tenant_id,
                ProcessInstanceEventModel.id == event_id,
            )
        )
        session.execute(
            delete(TaskRetryAttemptModel).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                TaskRetryAttemptModel.id == attempt_id,
            )
        )
        session.commit()
    except Exception:
        session.rollback()
        logger.exception("Could not withdraw a task retry attempt that did not start")


def _run_reserved_attempt(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    eligibility: _RetryEligibility,
    attempt: TaskRetryAttemptModel,
    user_id: int,
    timestamp: datetime,
) -> ProcessInstanceModel:
    """Run the task for a reserved attempt while holding the instance lock."""
    tenant_id = process_instance.m8f_tenant_id
    process_instance_id = process_instance.id
    task_run_uuid = eligibility.task_run_uuid
    checkpoint_state = eligibility.checkpoint_state
    workflow_state_json = process_instance.workflow_state_json
    if workflow_state_json is None:
        raise UnknownTaskRunError("The failed task run has no persisted workflow state")

    from m8flow_core.services.workflow_runtime import runtime_task
    from m8flow_core.services.workflow_state import (
        _apply_task_retry_checkpoint,
    )

    process_instance.status = ProcessInstanceStatus.running.value
    process_instance.ended_at = None
    process_instance.updated_at = timestamp
    _delete_scheduled_process_retry_job(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    failure: Exception | None = None
    workflow: Any | None = None
    from m8flow_core.services.workflow_runtime import (
        _apply_metadata_to_workflow,
        _failed_task,
        _materialize_ready_manual_tasks,
        _persist_workflow_state,
        _run_workflow_with_service_task_failure_handling,
        _service_task_execution_context,
        _sync_inactive_work_items,
        _transition_process_instance_to_error_for_failed_workflow_task,
        _unapplied_metadata,
        _update_process_instance_status_from_workflow,
    )

    try:
        candidate_workflow = _restore_workflow(
            workflow_state_json,
            data_store_session=session,
            service_task_context=_service_task_execution_context(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
                process_definition_id=process_instance.bpmn_process_definition_id,
            ),
        )
    except SQLAlchemyError:
        raise
    except Exception as exc:
        # A malformed or incompatible workflow snapshot consumes the reserved
        # attempt. Keep this catch scoped to deserialization; application and
        # database errors below must propagate to the transaction owner.
        failure = exc
    else:
        retried_task = runtime_task(candidate_workflow, task_run_uuid)
        try:
            _apply_task_retry_checkpoint(retried_task, checkpoint_state)
        except SQLAlchemyError:
            raise
        except Exception as exc:
            # Task checkpoint decoding is isolated for the same reason as
            # workflow snapshot decoding.
            failure = exc
        else:
            unapplied = partial(
                _unapplied_metadata,
                session,
                candidate_workflow,
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            )
            _apply_metadata_to_workflow(
                candidate_workflow, unapplied(candidate_workflow.data)
            )
            from m8flow_core.services.compensation_runtime import coordinator
            from m8flow_core.services.data_stores import refresh_data_store_task

            comp = coordinator(candidate_workflow)
            try:
                if comp is not None and any(
                    task_run_uuid in scope.tasks
                    for handler in comp.handlers.values()
                    for scope in [handler, *handler.subprocesses.values()]
                ):
                    retried_task.data.update(unapplied(retried_task.data))
                    comp.retry(unapplied)
                    if retried_task.state == TaskState.ERROR:
                        retried_task._set_state(TaskState.READY)
                        refresh_data_store_task(retried_task)
                else:
                    retried_task._set_state(TaskState.READY)
                    refresh_data_store_task(retried_task)
                workflow = candidate_workflow
            except (
                ServiceTaskExecutionError,
                CompensationExecutionError,
                DataStoreConflictError,
                DataStoreExecutionError,
            ) as exc:
                failure = exc

    if workflow is not None:
        try:
            _run_workflow_with_service_task_failure_handling(
                session,
                tenant_id=tenant_id,
                process_instance=process_instance,
                workflow=workflow,
                occurred_at=timestamp,
            )
            _persist_workflow_state(
                session, process_instance, workflow, occurred_at=timestamp
            )
            _sync_inactive_work_items(
                session,
                process_instance=process_instance,
                workflow=workflow,
                occurred_at=timestamp,
            )
            _materialize_ready_manual_tasks(
                session,
                process_instance=process_instance,
                workflow=workflow,
                occurred_at=timestamp,
            )
            _update_process_instance_status_from_workflow(
                process_instance, workflow, occurred_at=timestamp
            )
        except (
            WorkflowTaskException,
            ServiceTaskExecutionError,
            CompensationExecutionError,
            DataStoreConflictError,
            DataStoreExecutionError,
        ) as exc:
            failure = exc
            if (
                isinstance(exc, WorkflowTaskException)
                and process_instance.status != ProcessInstanceStatus.error.value
            ):
                failed_task = _failed_task(workflow, exc)
                _transition_process_instance_to_error_for_failed_workflow_task(
                    session,
                    tenant_id=tenant_id,
                    process_instance=process_instance,
                    workflow=workflow,
                    occurred_at=timestamp,
                    failed_task_guid=(
                        str(failed_task.id) if failed_task is not None else None
                    ),
                )
            try:
                retried_task = runtime_task(workflow, task_run_uuid)
            except (KeyError, NotFoundError):
                pass
            else:
                # Workflow execution can continue after the selected task has
                # completed. A later loop iteration may fail during that same
                # run; attribute the ledger outcome to the selected task run.
                if retried_task.state == TaskState.COMPLETED:
                    failure = None

    if failure is not None:
        error_process_instance(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
            user_id=user_id,
            errored_at=timestamp,
            execution_failed=True,
        )

    attempt.finished_at = timestamp
    if failure is None:
        attempt.outcome = "succeeded"
    else:
        attempt.outcome = "failed"
        attempt.failure_type = type(failure).__name__[:255]
        attempt.failure_message = str(failure)[:4000]
    session.flush()
    return process_instance


__all__ = ["DEFAULT_MANUAL_RETRIES", "retry_failed_task"]
