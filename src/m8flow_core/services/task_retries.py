#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Manual retry operation for one failed task run."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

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
from m8flow_core.models.process_instance_event import ProcessLifecycleEventType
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


def retry_failed_task(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    task_run_id: str,
    user_id: int,
    retried_at: datetime | None = None,
    request_metadata: dict[str, Any] | None = None,
) -> ProcessInstanceModel:
    """Retry a failed Service Task or Script Task from its pre-run snapshot.

    The caller owns the transaction. A started attempt is flushed before task
    execution and is marked failed even if restoring the snapshot fails.
    """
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

    # The instance row is the serialization point for all retry requests. This
    # write also obtains SQLite's writer lock, where SELECT FOR UPDATE is absent.
    # Authorization runs first so denied requests do not hold this lock.
    session.execute(
        update(ProcessInstanceModel)
        .where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.id == process_instance_id,
        )
        .values(updated_at=ProcessInstanceModel.updated_at)
    )
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        lock=True,
    )
    if process_instance.status != ProcessInstanceStatus.error.value:
        raise RetryInstanceStateError("Only errored process instances can retry a task")

    if process_instance.workflow_state_json is None:
        raise UnknownTaskRunError("The failed task run has no persisted workflow state")

    try:
        task_run_uuid = UUID(task_run_id)
    except ValueError as exc:
        raise UnknownTaskRunError(
            f"Task run {task_run_id!r} is stale or missing from workflow state"
        ) from exc
    # UUID accepts multiple textual representations. Persist and query using
    # its canonical form so those representations cannot split the retry budget.
    canonical_task_run_id = str(task_run_uuid)

    from m8flow_core.services.workflow_runtime import runtime_task, runtime_tasks
    from m8flow_core.services.workflow_state import _restore_task_retry_checkpoint

    current_workflow = _restore_workflow(process_instance.workflow_state_json)
    try:
        failed_task = runtime_task(current_workflow, task_run_uuid)
    except (KeyError, NotFoundError) as exc:
        raise UnknownTaskRunError(
            f"Task run {task_run_id!r} is stale or missing from workflow state"
        ) from exc
    if failed_task.state != TaskState.ERROR:
        raise NonRetryableTaskError("The selected task run is not currently failed")
    failed_runs = runtime_tasks(current_workflow, state=TaskState.ERROR)
    if len(failed_runs) != 1:
        raise NonRetryableTaskError(
            "Manual retry requires exactly one current failed task run"
        )
    task_type = type(failed_task.task_spec).__name__.lower()
    if task_type not in {"servicetask", "scripttask"}:
        raise NonRetryableTaskError(
            "Only failed Service Tasks and Script Tasks can retry"
        )
    definition = process_instance.bpmn_process_definition
    if definition is None or definition.source_bpmn_xml is None:
        raise UnknownTaskRunError("The pinned BPMN definition is unavailable")
    bpmn_task_id = getattr(failed_task.task_spec, "bpmn_id", None)
    if not isinstance(bpmn_task_id, str):
        bpmn_task_id = failed_task.task_spec.name.rsplit("::", 1)[-1]
    maximum = manual_retry_limit_for_task(definition.source_bpmn_xml, bpmn_task_id)
    count = (
        session.scalar(
            select(func.count())
            .select_from(TaskRetryAttemptModel)
            .where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                TaskRetryAttemptModel.process_instance_id == process_instance_id,
                TaskRetryAttemptModel.task_run_id == canonical_task_run_id,
            )
        )
        or 0
    )
    if count >= maximum:
        raise TaskRetryLimitExceededError(
            f"Task run {canonical_task_run_id!r} has reached its manual retry limit "
            f"of {maximum}"
        )
    checkpoint = failed_task.internal_data.get(MANUAL_RETRY_CHECKPOINT_KEY)
    if not isinstance(checkpoint, str):
        raise UnknownTaskRunError("The task run has no pre-execution retry checkpoint")

    timestamp = _resolve_timestamp(retried_at).astimezone(UTC)
    attempt = TaskRetryAttemptModel(
        m8f_tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        task_run_id=canonical_task_run_id,
        attempt_number=count + 1,
        actor_user_id=user_id,
        request_metadata=request_metadata,
        started_at=timestamp,
        outcome="running",
    )
    session.add(attempt)
    session.flush()

    process_instance.status = ProcessInstanceStatus.running.value
    process_instance.ended_at = None
    process_instance.updated_at = timestamp
    _delete_scheduled_process_retry_job(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        event_type=ProcessLifecycleEventType.process_instance_retried,
        occurred_at=timestamp,
        user_id=user_id,
    )
    failure: Exception | None = None
    workflow: Any | None = None
    from m8flow_core.services.workflow_runtime import (
        _apply_metadata_to_workflow,
        _failed_task,
        _load_process_instance_metadata_payload,
        _materialize_ready_manual_tasks,
        _persist_workflow_state,
        _run_workflow_with_service_task_failure_handling,
        _service_task_execution_context,
        _sync_inactive_work_items,
        _transition_process_instance_to_error_for_failed_workflow_task,
        _update_process_instance_status_from_workflow,
    )

    try:
        candidate_workflow = _restore_workflow(
            process_instance.workflow_state_json,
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
        metadata = _load_process_instance_metadata_payload(
            session, tenant_id=tenant_id, process_instance_id=process_instance_id
        )
        retried_task = runtime_task(candidate_workflow, task_run_uuid)
        try:
            has_task_checkpoint = _restore_task_retry_checkpoint(
                retried_task, checkpoint
            )
        except SQLAlchemyError:
            raise
        except Exception as exc:
            # Task checkpoint decoding is isolated for the same reason as
            # workflow snapshot decoding.
            failure = exc
        else:
            if has_task_checkpoint:
                _apply_metadata_to_workflow(candidate_workflow, metadata)
                from m8flow_core.services.compensation_runtime import coordinator

                comp = coordinator(candidate_workflow)
                is_compensation_task = comp is not None and any(
                    task_run_uuid in scope.tasks
                    for handler in comp.handlers.values()
                    for scope in [handler, *handler.subprocesses.values()]
                )
                try:
                    if is_compensation_task:
                        retried_task.data.update(metadata)
                        assert comp is not None
                        comp.retry(metadata)
                        if retried_task.state == TaskState.ERROR:
                            from m8flow_core.services.data_stores import (
                                refresh_data_store_task,
                            )

                            retried_task._set_state(TaskState.READY)
                            refresh_data_store_task(retried_task)
                    else:
                        retried_task._set_state(TaskState.READY)
                    workflow = candidate_workflow
                except (
                    ServiceTaskExecutionError,
                    CompensationExecutionError,
                    DataStoreConflictError,
                    DataStoreExecutionError,
                ) as exc:
                    failure = exc
            else:
                # Existing failed instances may still contain the former full-
                # workflow checkpoint format. Keep those retries working.
                try:
                    workflow = _restore_workflow(
                        checkpoint,
                        data_store_session=session,
                        service_task_context=_service_task_execution_context(
                            tenant_id=tenant_id,
                            process_instance_id=process_instance_id,
                            process_definition_id=(
                                process_instance.bpmn_process_definition_id
                            ),
                        ),
                    )
                except SQLAlchemyError:
                    raise
                except Exception as exc:
                    failure = exc
                else:
                    _apply_metadata_to_workflow(workflow, metadata)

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
