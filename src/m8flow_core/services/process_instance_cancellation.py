#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Process cancellation: undo completed work, then end the instance as cancelled."""

from __future__ import annotations

import json
from datetime import datetime

from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core.errors import InvalidStateError
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import ProcessLifecycleEventType
from m8flow_core.models.scheduler_job import SchedulerJobType
from m8flow_core.services.authorization import (
    PROCESS_CANCEL_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.message_registry import retire_instance_messages
from m8flow_core.services.process_instances import (
    _close_process_instance_runtime_state,
    _load_process_instance,
    _resolve_timestamp,
    record_process_instance_event,
)
from m8flow_core.services.scheduler_jobs import (
    build_scheduler_job_key,
    delete_scheduler_job,
)
from m8flow_core.services.signal_registry import (
    lock_process_instance,
    retire_instance_signals,
)
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.work_items import WorkItemState
from m8flow_core.services.workflow_runtime import (
    cancel_process_instance_workflow,
    close_open_work_items,
    reject_legacy_compensation_state,
)

_NOT_CANCELLABLE = frozenset(
    {
        ProcessInstanceStatus.complete.value,
        ProcessInstanceStatus.error.value,
        ProcessInstanceStatus.terminated.value,
    }
)


def cancel_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    user_id: int,
    cancelled_at: datetime | None = None,
) -> ProcessInstanceModel:
    """Cancel an active instance; a suspended one must be resumed first.

    Without compensation handlers the instance is ``cancelled`` at once. With
    them, the main flow stops, the handlers of completed work run newest first,
    and the instance is ``cancelling`` until they finish. Cancelling a
    ``cancelling`` or ``cancelled`` instance returns it unchanged.
    """
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    process_instance = _load_process_instance(
        session, tenant_id=tenant_id, process_instance_id=process_instance_id, lock=True
    )
    lock_process_instance(session, process_instance)
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=PROCESS_CANCEL_COMMAND,
        resource_type="process_instance",
        resource_id=process_instance.id,
    )
    if process_instance.status in (
        ProcessInstanceStatus.cancelling.value,
        ProcessInstanceStatus.cancelled.value,
    ):
        return process_instance
    if process_instance.status in _NOT_CANCELLABLE:
        raise InvalidStateError(
            "Cannot cancel a completed, errored or terminated process instance"
        )
    if process_instance.status == ProcessInstanceStatus.suspended.value:
        raise InvalidStateError(
            "Resume the suspended process instance before cancelling it"
        )
    reject_legacy_compensation_state(session, process_instance)

    occurred_at = _resolve_timestamp(cancelled_at)
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance.id,
        event_type=ProcessLifecycleEventType.process_instance_cancel_requested,
        occurred_at=occurred_at,
        user_id=user_id,
    )
    state = process_instance.workflow_state_json
    if state is not None and "m8f_compensation" in json.loads(state):
        cancel_process_instance_workflow(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            occurred_at=occurred_at,
        )
    else:
        _cancel_without_compensation(
            session, process_instance, occurred_at=occurred_at, user_id=user_id
        )
    session.flush()
    return process_instance


def _cancel_without_compensation(
    session: Session,
    process_instance: ProcessInstanceModel,
    *,
    occurred_at: datetime,
    user_id: int,
) -> None:
    process_instance.status = ProcessInstanceStatus.cancelled.value
    process_instance.ended_at = occurred_at
    process_instance.updated_at = occurred_at
    retire_instance_messages(session, process_instance)
    retire_instance_signals(session, process_instance)
    _close_process_instance_runtime_state(
        session,
        process_instance,
        occurred_at=occurred_at,
        # The cancel events name who cancelled; tasks keep who had claimed them.
        user_id=None,
        task_state=TaskState.get_name(TaskState.CANCELLED),
        work_item_state=WorkItemState.CANCELLED,
    )
    close_open_work_items(
        session,
        process_instance,
        state=WorkItemState.CANCELLED,
        occurred_at=occurred_at,
    )
    delete_scheduler_job(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        job_key=build_scheduler_job_key(
            job_type=SchedulerJobType.intermediate_timer,
            process_instance_id=process_instance.id,
        ),
    )
    record_process_instance_event(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        process_instance_id=process_instance.id,
        event_type=ProcessLifecycleEventType.process_instance_cancelled,
        occurred_at=occurred_at,
        user_id=user_id,
    )
