#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from hashlib import sha256

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from m8flow_core.errors import (
    BpmnCoreError,
    CompensationExecutionError,
    NotFoundError,
    ServiceTaskExecutionError,
    ValidationError,
)
from m8flow_core.models.bpmn_process_definition import (
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.process_instance import ProcessInstanceStatus
from m8flow_core.models.scheduler_job import SchedulerJobModel, SchedulerJobType
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.call_activities import CallActivityResolver
from m8flow_core.services.collaboration_delivery import (
    execute_collaboration_message_job,
)
from m8flow_core.services.collaborations import lock_collaboration_definition
from m8flow_core.services.conditional_starts import (
    execute_conditional_start_hold,
    execute_conditional_start_occurrence,
    execute_fact_source_poll,
)
from m8flow_core.services.cron_timers import next_cron_datetime
from m8flow_core.services.process_instance_reactivation import (
    retry_process_instance,
)
from m8flow_core.services.process_instances import get_process_instance
from m8flow_core.services.process_retry_validation import (
    _UnhandledScriptTaskRetryError,
)
from m8flow_core.services.scheduler_jobs import (
    delete_scheduler_job,
    upsert_scheduler_job,
)
from m8flow_core.services.workflow_runtime import (
    _initialize_process_instance_from_conditional_start,
    _initialize_process_instance_from_timer_start_definition,
    _refresh_waiting_process_instance_workflow,
    _timer_event_run_at_in_seconds,
)

_TIMER_START_SYSTEM_USERNAME = "__m8f_timer_start__"
_CONDITIONAL_START_SYSTEM_USERNAME = "__m8f_conditional_start__"
_SCHEDULER_FAILURE_RETRY_DELAY = timedelta(seconds=1)


def claim_due_scheduler_jobs(
    session: Session,
    *,
    now: datetime | None = None,
    limit: int = 100,
    worker_id: str = "inline",
    tenant_id: str | None = None,
) -> list[SchedulerJobModel]:
    normalized_worker_id = _normalize_worker_id(worker_id)
    if limit <= 0:
        raise ValidationError("Scheduler job limit must be greater than zero")
    occurred_at = _resolve_timestamp(now)
    criteria = [
        SchedulerJobModel.locked_by.is_(None),
        SchedulerJobModel.run_at <= occurred_at,
    ]
    if tenant_id is not None:
        criteria.append(SchedulerJobModel.m8f_tenant_id == tenant_id)
    oldest_due_job = session.scalar(
        select(SchedulerJobModel)
        .where(*criteria)
        .order_by(SchedulerJobModel.run_at, SchedulerJobModel.id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if oldest_due_job is None:
        return []
    if oldest_due_job.job_type == SchedulerJobType.timer_start.value:
        # Keep cadence advancement in its own poll. If an older occurrence is
        # locked by a slow worker, SKIP LOCKED lets another poll advance cadence.
        criteria.append(SchedulerJobModel.job_type == SchedulerJobType.timer_start)
    else:
        # Treat all executable jobs as one phase so a due recurring schedule
        # cannot starve retries, intermediate timers, or collaboration messages.
        criteria.append(SchedulerJobModel.job_type != SchedulerJobType.timer_start)

    due_jobs = list(
        session.scalars(
            select(SchedulerJobModel)
            .where(*criteria)
            .order_by(SchedulerJobModel.run_at, SchedulerJobModel.id)
            .limit(limit)
        ).all()
    )
    if not due_jobs:
        return []

    candidate_job_ids = {job.id for job in due_jobs}
    definitions = {
        definition.id: definition
        for job in due_jobs
        if job.job_type != SchedulerJobType.timer_start.value
        if (definition := job.bpmn_process_definition) is not None
        and definition.m8f_tenant_id == job.m8f_tenant_id
        and definition.collaboration_metadata is not None
    }
    if definitions:
        for definition_id in sorted(definitions):
            lock_collaboration_definition(session, definitions[definition_id])
        # Collaboration state transitions can reschedule jobs while we wait.
        due_jobs = list(
            session.scalars(
                select(SchedulerJobModel)
                .where(
                    *criteria,
                    SchedulerJobModel.id.in_(candidate_job_ids),
                )
                .order_by(SchedulerJobModel.run_at, SchedulerJobModel.id)
                .limit(limit)
            ).all()
        )

    candidate_ids = [job.id for job in due_jobs]
    if not candidate_ids:
        return []

    candidate_jobs = list(
        session.scalars(
            select(SchedulerJobModel)
            .where(
                *criteria,
                SchedulerJobModel.id.in_(candidate_ids),
            )
            .order_by(SchedulerJobModel.run_at, SchedulerJobModel.id)
            .with_for_update(skip_locked=True)
        ).all()
    )
    candidate_ids = [job.id for job in candidate_jobs]
    if not candidate_ids:
        return []

    session.execute(
        update(SchedulerJobModel)
        .where(
            SchedulerJobModel.id.in_(candidate_ids),
            SchedulerJobModel.locked_by.is_(None),
            SchedulerJobModel.run_at <= occurred_at,
        )
        .values(
            locked_by=normalized_worker_id,
            locked_at=occurred_at,
            updated_at=occurred_at,
        )
        .execution_options(synchronize_session=False)
    )
    claimed_jobs = list(
        session.scalars(
            select(SchedulerJobModel)
            .where(
                SchedulerJobModel.id.in_(candidate_ids),
                SchedulerJobModel.locked_by == normalized_worker_id,
            )
            .order_by(SchedulerJobModel.run_at, SchedulerJobModel.id)
            .execution_options(populate_existing=True)
        ).all()
    )
    for job in claimed_jobs:
        # Ensure the ORM row agrees with the atomic claim update above.
        job.updated_at = occurred_at
    session.flush()
    return claimed_jobs


def run_due_scheduler_jobs(
    session: Session,
    *,
    now: datetime | None = None,
    limit: int = 100,
    worker_id: str = "inline",
    tenant_id: str | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
) -> int:
    occurred_at = _resolve_timestamp(now)
    claimed_jobs = claim_due_scheduler_jobs(
        session,
        now=occurred_at,
        limit=limit,
        worker_id=worker_id,
        tenant_id=tenant_id,
    )
    processed_count = 0
    batch_errors: list[tuple[str, BpmnCoreError]] = []

    for job in claimed_jobs:
        try:
            processed = _execute_claimed_scheduler_job(
                session,
                job=job,
                occurred_at=occurred_at,
                call_activity_resolver=call_activity_resolver,
            )
        except BpmnCoreError as exc:
            _release_scheduler_job_lock(
                session,
                job=job,
                updated_at=occurred_at,
            )
            batch_errors.append((job.job_key, exc))
        except Exception as exc:
            _release_scheduler_job_lock(
                session,
                job=job,
                updated_at=occurred_at,
            )
            wrapped_error = BpmnCoreError(
                f"Scheduled job {job.job_key!r} failed during execution"
            )
            wrapped_error.__cause__ = exc
            batch_errors.append((job.job_key, wrapped_error))
        else:
            if processed is not False:
                processed_count += 1

    if len(batch_errors) == 1:
        raise batch_errors[0][1]
    if batch_errors:
        raise _build_scheduler_batch_error(batch_errors)

    return processed_count


def _execute_claimed_scheduler_job(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
    call_activity_resolver: CallActivityResolver | None = None,
) -> bool:
    if job.job_type == SchedulerJobType.intermediate_timer.value:
        _execute_intermediate_timer_job(
            session,
            job=job,
            occurred_at=occurred_at,
        )
        return True
    if job.job_type == SchedulerJobType.process_retry.value:
        _execute_process_retry_job(
            session,
            job=job,
            occurred_at=occurred_at,
        )
        return True
    if job.job_type == SchedulerJobType.timer_start.value:
        _schedule_timer_start_occurrence(
            session,
            job=job,
            occurred_at=occurred_at,
        )
        return True
    if job.job_type == SchedulerJobType.timer_start_occurrence.value:
        _execute_timer_start_occurrence(
            session,
            job=job,
            occurred_at=occurred_at,
            call_activity_resolver=call_activity_resolver,
        )
        return True
    if job.job_type == SchedulerJobType.collaboration_message.value:
        return execute_collaboration_message_job(
            session, job=job, occurred_at=occurred_at
        )
    if job.job_type == SchedulerJobType.conditional_start_occurrence.value:
        execute_conditional_start_occurrence(
            session,
            job=job,
            occurred_at=occurred_at,
            system_user_id=lambda tenant_id: (
                _ensure_timer_start_system_user(
                    session,
                    tenant_id=tenant_id,
                    occurred_at=occurred_at,
                    username=_CONDITIONAL_START_SYSTEM_USERNAME,
                    display_name="Conditional Start System",
                ).id
            ),
            start_instance=_initialize_process_instance_from_conditional_start,
        )
        return True
    if job.job_type == SchedulerJobType.conditional_start_hold.value:
        execute_conditional_start_hold(session, job=job, occurred_at=occurred_at)
        return True
    if job.job_type == SchedulerJobType.fact_source_poll.value:
        execute_fact_source_poll(session, job=job, occurred_at=occurred_at)
        return True

    raise ValidationError(f"Scheduler job type {job.job_type!r} is not executable yet")


def _execute_intermediate_timer_job(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
) -> None:
    if job.process_instance_id is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    process_instance = get_process_instance(
        session,
        tenant_id=job.m8f_tenant_id,
        process_instance_id=job.process_instance_id,
    )
    if process_instance.status not in (
        ProcessInstanceStatus.waiting.value,
        ProcessInstanceStatus.user_input_required.value,
        # Undo handlers of a cancelled instance can wait on timers.
        ProcessInstanceStatus.cancelling.value,
    ):
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return
    if process_instance.workflow_state_json is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    _refresh_waiting_process_instance_workflow(
        session,
        tenant_id=job.m8f_tenant_id,
        process_instance_id=job.process_instance_id,
        occurred_at=occurred_at,
    )


def _execute_process_retry_job(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
) -> None:
    if job.process_instance_id is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    process_instance = get_process_instance(
        session,
        tenant_id=job.m8f_tenant_id,
        process_instance_id=job.process_instance_id,
    )
    if process_instance.status != "error":
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    try:
        retry_process_instance(
            session,
            tenant_id=job.m8f_tenant_id,
            process_instance_id=job.process_instance_id,
            user_id=_scheduler_job_user_id(
                job.payload_json,
                key="requested_by_user_id",
            ),
            retried_at=occurred_at,
        )
    except _UnhandledScriptTaskRetryError:
        # Older versions allowed scheduling this unsupported retry. Remove
        # those legacy jobs so they do not fail the scheduler on every poll.
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )


def _schedule_timer_start_occurrence(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
) -> None:
    if job.bpmn_process_definition_id is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    process_definition = session.scalar(
        select(BpmnProcessDefinitionModel).where(
            BpmnProcessDefinitionModel.m8f_tenant_id == job.m8f_tenant_id,
            BpmnProcessDefinitionModel.id == job.bpmn_process_definition_id,
        )
    )
    if process_definition is None or process_definition.source_bpmn_xml is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    timer_task_payload = _scheduler_job_timer_task(job.payload_json)
    task_spec_name = _scheduler_job_task_spec_name(timer_task_payload)
    occurrence_at = _timer_start_occurrence_at(timer_task_payload)
    occurrence_key_suffix = sha256(
        f"{job.job_key}|{occurrence_at.isoformat()}".encode()
    ).hexdigest()
    upsert_scheduler_job(
        session,
        tenant_id=job.m8f_tenant_id,
        job_key=(
            f"timer_start_occurrence|pd:{job.bpmn_process_definition_id}"
            f"|q:{occurrence_key_suffix}"
        ),
        job_type=SchedulerJobType.timer_start_occurrence,
        bpmn_process_definition_id=job.bpmn_process_definition_id,
        run_at=job.run_at,
        payload_json={
            "scheduled_from": "timer_start_runtime",
            "occurrence_at": occurrence_at.isoformat(),
            "timer_task": timer_task_payload,
            "task_spec_name": task_spec_name,
        },
        updated_at=occurred_at,
        created_at=occurred_at,
    )
    _reschedule_or_delete_timer_start_job(
        session,
        job=job,
        timer_task_payload=timer_task_payload,
        occurred_at=occurred_at,
    )


def _execute_timer_start_occurrence(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
    call_activity_resolver: CallActivityResolver | None = None,
) -> None:
    if job.bpmn_process_definition_id is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    process_definition = session.scalar(
        select(BpmnProcessDefinitionModel).where(
            BpmnProcessDefinitionModel.m8f_tenant_id == job.m8f_tenant_id,
            BpmnProcessDefinitionModel.id == job.bpmn_process_definition_id,
        )
    )
    if process_definition is None or process_definition.source_bpmn_xml is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    timer_task_payload = _scheduler_job_timer_task(job.payload_json)
    occurrence_at_value = (
        job.payload_json.get("occurrence_at")
        if isinstance(job.payload_json, Mapping)
        else None
    )
    if not isinstance(occurrence_at_value, str):
        raise ValidationError("Timer start occurrence is missing its due timestamp")
    system_user = _ensure_timer_start_system_user(
        session,
        tenant_id=job.m8f_tenant_id,
        occurred_at=occurred_at,
    )
    process_id = timer_task_payload.get("bpmn_process_id")
    # A failed resolution must leave the occurrence retryable without a partial
    # parent instance or host-owned call-release snapshots.
    with session.begin_nested():
        try:
            _initialize_process_instance_from_timer_start_definition(
                session,
                tenant_id=job.m8f_tenant_id,
                process_definition_id=job.bpmn_process_definition_id,
                process_initiator_id=system_user.id,
                timer_start_task_spec_name=_scheduler_job_task_spec_name(
                    timer_task_payload
                ),
                bpmn_process_id=process_id if isinstance(process_id, str) else None,
                started_at=occurred_at,
                call_activity_resolver=call_activity_resolver,
            )
        except (ServiceTaskExecutionError, CompensationExecutionError):
            # The runtime persisted the failed instance; consume this occurrence.
            pass
    delete_scheduler_job(
        session,
        tenant_id=job.m8f_tenant_id,
        job_key=job.job_key,
    )


def _release_scheduler_job_lock(
    session: Session,
    *,
    job: SchedulerJobModel,
    updated_at: datetime,
) -> None:
    existing_job = session.get(SchedulerJobModel, job.id)
    if existing_job is None:
        return

    existing_job.locked_by = None
    existing_job.locked_at = None
    due_cadence_exists = session.scalar(
        select(SchedulerJobModel.id)
        .where(
            SchedulerJobModel.job_type == SchedulerJobType.timer_start,
            SchedulerJobModel.run_at <= updated_at,
        )
        .limit(1)
    )
    if existing_job.run_at <= updated_at and due_cadence_exists is not None:
        # Defer a failed job briefly so a permanently failing oldest job does
        # not monopolize every poll or spin at the scheduler's poll frequency.
        existing_job.run_at = updated_at + _SCHEDULER_FAILURE_RETRY_DELAY
    existing_job.updated_at = updated_at
    session.flush()


def _build_scheduler_batch_error(
    batch_errors: list[tuple[str, BpmnCoreError]],
) -> BpmnCoreError:
    error_details = ", ".join(
        f"{job_key}: {type(error).__name__}: {error}" for job_key, error in batch_errors
    )
    summary_error = BpmnCoreError(
        f"{len(batch_errors)} scheduler jobs failed in one batch: {error_details}"
    )
    summary_error.__cause__ = batch_errors[0][1]
    summary_error.compensation_recovery_flushed = all(
        error.compensation_recovery_flushed for _, error in batch_errors
    )
    return summary_error


def _normalize_worker_id(worker_id: str) -> str:
    normalized_worker_id = worker_id.strip()
    if not normalized_worker_id:
        raise ValidationError("Scheduler worker id cannot be blank")
    return normalized_worker_id


def _scheduler_job_user_id(
    payload_json: object,
    *,
    key: str,
) -> int:
    if not isinstance(payload_json, Mapping):
        raise ValidationError("Scheduler job payload must be a dictionary")

    actor_user_id = payload_json.get(key)
    if type(actor_user_id) is not int:
        raise ValidationError(f"Scheduler job payload is missing integer field {key!r}")
    return actor_user_id


def _scheduler_job_timer_task(payload_json: object) -> dict[str, object]:
    if not isinstance(payload_json, Mapping):
        raise ValidationError("Scheduler job payload must be a dictionary")

    timer_task = payload_json.get("timer_task")
    if not isinstance(timer_task, Mapping):
        raise ValidationError("Scheduler job payload is missing a timer_task payload")
    return dict(timer_task)


def _scheduler_job_task_spec_name(timer_task_payload: Mapping[str, object]) -> str:
    task_spec_name = timer_task_payload.get("task_spec_name")
    if not isinstance(task_spec_name, str) or not task_spec_name.strip():
        raise ValidationError("Timer start payload is missing its task_spec_name")
    return task_spec_name


def _ensure_timer_start_system_user(
    session: Session,
    *,
    tenant_id: str,
    occurred_at: datetime,
    username: str = _TIMER_START_SYSTEM_USERNAME,
    display_name: str = "Timer Start System",
) -> UserModel:
    tenant = session.scalar(
        select(M8flowTenantModel).where(M8flowTenantModel.id == tenant_id)
    )
    if tenant is None:
        tenant = session.scalar(
            select(M8flowTenantModel).where(M8flowTenantModel.slug == tenant_id)
        )
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} was not found")

    service_id = f"{username}:{tenant.id}"
    system_user = session.scalar(
        select(UserModel).where(
            UserModel.service == tenant.id,
            UserModel.service_id == service_id,
        )
    )
    if system_user is None:
        system_user = UserModel(
            username=username,
            email=None,
            service=tenant.id,
            service_id=service_id,
            display_name=display_name,
            created_at=occurred_at,
            updated_at=occurred_at,
        )
        session.add(system_user)
        session.flush()
    else:
        system_user.updated_at = occurred_at
        session.flush()

    ensure_v1_role(
        session,
        tenant_id=tenant.id,
        role_name=ROLE_ADMIN,
        user_ids=[system_user.id],
    )
    return system_user


def _reschedule_or_delete_timer_start_job(
    session: Session,
    *,
    job: SchedulerJobModel,
    timer_task_payload: Mapping[str, object],
    occurred_at: datetime,
) -> None:
    next_timer_task_payload = _next_timer_start_task_payload_after_fire(
        timer_task_payload
    )
    if next_timer_task_payload is None:
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return

    next_run_at_in_seconds = next_timer_task_payload["run_at_in_seconds"]
    if not isinstance(next_run_at_in_seconds, int | float):
        raise ValidationError("Recurring timer start payload has no run_at_in_seconds")
    upsert_scheduler_job(
        session,
        tenant_id=job.m8f_tenant_id,
        job_key=job.job_key,
        job_type=SchedulerJobType.timer_start,
        bpmn_process_definition_id=job.bpmn_process_definition_id,
        run_at=datetime.fromtimestamp(float(next_run_at_in_seconds), UTC),
        payload_json={
            "scheduled_from": "timer_start_runtime",
            "timer_task": next_timer_task_payload,
        },
        updated_at=occurred_at,
    )


def _next_timer_start_task_payload_after_fire(
    timer_task_payload: Mapping[str, object],
) -> dict[str, object] | None:
    current_event_value = timer_task_payload.get("event_value")
    if isinstance(current_event_value, str):
        return None
    if not isinstance(current_event_value, Mapping):
        raise ValidationError("Timer start payload is missing its event_value")

    next_due_value = current_event_value.get("next")
    if not isinstance(next_due_value, str) or not next_due_value:
        raise ValidationError("Recurring timer start payload is missing its next value")

    cron_value = current_event_value.get("cron")
    if isinstance(cron_value, str):
        following_due_at = next_cron_datetime(
            cron_value,
            _parse_scheduler_job_due_at(next_due_value),
        )
        if following_due_at is None:
            return None
        cron_event_value = dict(current_event_value)
        cron_event_value["next"] = following_due_at.isoformat()
        next_payload = dict(timer_task_payload)
        next_payload["event_value"] = cron_event_value
        next_payload["run_at_in_seconds"] = _timer_event_run_at_in_seconds(
            cron_event_value
        )
        return next_payload

    duration_value = current_event_value.get("duration")
    if not isinstance(duration_value, (int, float)) or duration_value <= 0:
        raise ValidationError(
            "Recurring timer start payload is missing its positive duration"
        )

    cycles_value = current_event_value.get("cycles")
    if cycles_value is None or (type(cycles_value) is int and cycles_value < 0):
        remaining_cycles: int | None = None
    elif type(cycles_value) is int and cycles_value > 1:
        remaining_cycles = cycles_value - 1
    elif type(cycles_value) is int and cycles_value <= 1:
        return None
    else:
        raise ValidationError("Recurring timer start payload has invalid cycles")

    following_due_at = _parse_scheduler_job_due_at(next_due_value) + timedelta(
        seconds=float(duration_value)
    )
    next_event_value: dict[str, object] = {
        "next": following_due_at.isoformat(),
        "duration": float(duration_value),
    }
    if remaining_cycles is not None:
        next_event_value["cycles"] = remaining_cycles

    next_payload = dict(timer_task_payload)
    next_payload["event_value"] = next_event_value
    next_payload["run_at_in_seconds"] = _timer_event_run_at_in_seconds(next_event_value)
    return next_payload


def _timer_start_occurrence_at(timer_task_payload: Mapping[str, object]) -> datetime:
    event_value = timer_task_payload.get("event_value")
    due_at_value: object | None
    if isinstance(event_value, str):
        due_at_value = event_value
    elif isinstance(event_value, Mapping):
        due_at_value = event_value.get("next")
    else:
        due_at_value = None
    if not isinstance(due_at_value, str) or not due_at_value:
        raise ValidationError("Timer start payload is missing its due timestamp")
    return _parse_scheduler_job_due_at(due_at_value)


def _parse_scheduler_job_due_at(value: str) -> datetime:
    due_at = datetime.fromisoformat(value)
    if due_at.tzinfo is None:
        due_at = due_at.replace(tzinfo=UTC)
    return due_at


def _resolve_timestamp(timestamp: datetime | None) -> datetime:
    return timestamp or datetime.now(UTC)
