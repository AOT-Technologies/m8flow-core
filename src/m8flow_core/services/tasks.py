#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from SpiffWorkflow.util.task import TaskState
from sqlalchemy import Integer, Select, case, exists, func, literal, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session

from m8flow_core.errors import (
    AuthorizationError,
    InvalidStateError,
    NotFoundError,
    ValidationError,
)
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.future_task import FutureTaskModel
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessLifecycleEventType,
    TaskEventType,
)
from m8flow_core.models.task import TaskModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.user_group_assignment import UserGroupAssignmentModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.models.work_item_user import (
    WorkItemUserAddedBy,
    WorkItemUserModel,
)
from m8flow_core.services.authorization import (
    TASK_CLAIM_COMMAND,
    TASK_COMPLETE_COMMAND,
    TASK_CROSS_GROUP_COMMAND,
    TASK_OVERRIDE_COMMAND,
    TASK_REASSIGN_COMMAND,
    TASK_UNCLAIM_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.collaborations import lock_collaboration_instance
from m8flow_core.services.process_instances import (
    record_process_instance_event,
)
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.work_items import WorkItemState
from m8flow_core.services.workflow_runtime import (
    _persist_task_payload,
    advance_process_instance_workflow,
)


def get_pending_tasks(
    session: Session,
    *,
    tenant_id: str,
    user_id: int | None = None,
    unassigned_only: bool = False,
) -> list[WorkItemModel]:
    if user_id is not None:
        user = ensure_user_belongs_to_tenant(
            session, tenant_id=tenant_id, user_id=user_id
        )
        if user.is_service_account is True:
            return []
    stmt: Select[tuple[WorkItemModel]] = select(WorkItemModel).where(
        WorkItemModel.m8f_tenant_id == tenant_id,
        WorkItemModel.completed.is_(False),
    )
    if user_id is not None:
        stmt = stmt.where(
            (WorkItemModel.actual_owner_id == user_id)
            | exists(
                select(1).where(
                    WorkItemUserModel.work_item_id == WorkItemModel.id,
                    WorkItemUserModel.m8f_tenant_id == tenant_id,
                    WorkItemUserModel.user_id == user_id,
                )
            )
        )
    if unassigned_only:
        human_potential_owner = exists(
            select(1)
            .select_from(WorkItemUserModel)
            .join(UserModel, UserModel.id == WorkItemUserModel.user_id)
            .where(
                WorkItemUserModel.work_item_id == WorkItemModel.id,
                WorkItemUserModel.m8f_tenant_id == tenant_id,
                UserModel.is_service_account.is_not(True),
            )
        )
        human_actual_owner = exists(
            select(1).where(
                UserModel.id == WorkItemModel.actual_owner_id,
                UserModel.is_service_account.is_not(True),
            )
        )
        stmt = stmt.where(~human_potential_owner, ~human_actual_owner)
    return list(session.scalars(stmt.order_by(WorkItemModel.id)).all())


def _open_task_definition_fallback_group_ids(
    session: Session, *, tenant_id: str
) -> list[tuple[int, object]]:
    open_definition_ids = (
        select(ProcessInstanceModel.bpmn_process_definition_id)
        .join(
            WorkItemModel,
            WorkItemModel.process_instance_id == ProcessInstanceModel.id,
        )
        .where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            WorkItemModel.m8f_tenant_id == tenant_id,
            WorkItemModel.completed.is_(False),
            ProcessInstanceModel.bpmn_process_definition_id.is_not(None),
        )
        .distinct()
    )
    return [
        (definition_id, fallback_group_id)
        for definition_id, fallback_group_id in session.execute(
            select(
                BpmnProcessDefinitionModel.id,
                BpmnProcessDefinitionModel.properties_json["fallback_group_id"],
            ).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
                BpmnProcessDefinitionModel.id.in_(open_definition_ids),
            )
        ).all()
    ]


def assign_pending_tasks_for_user(
    session: Session, *, tenant_id: str, user_id: int
) -> list[WorkItemModel]:
    """Add a group member as a potential owner of eligible open work items.

    Lane-group members get the ``lane_assignment`` label. Configured fallback-
    group members get ``fallback_group`` only when the task has no normal human
    potential owner. The fallback group is checked separately from the lane
    group, including for laned tasks. Work items the user already owns are
    skipped. Returns newly assigned work items in ID order.
    """
    user = ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    if user.is_service_account is True:
        raise AuthorizationError("Service accounts cannot be assigned workflow tasks")
    fallback_group_ids: dict[int, int] = {}
    definitions_with_open_tasks = _open_task_definition_fallback_group_ids(
        session, tenant_id=tenant_id
    )
    for definition_id, fallback_group_id in definitions_with_open_tasks:
        if isinstance(fallback_group_id, int) and not isinstance(
            fallback_group_id, bool
        ):
            fallback_group_ids[definition_id] = fallback_group_id
    fallback_group_id_for_definition = (
        case(
            fallback_group_ids,
            value=BpmnProcessDefinitionModel.id,
            else_=None,
        )
        if fallback_group_ids
        else literal(None, type_=Integer)
    )
    lane_assignment_is_fallback_group = exists(
        select(1)
        .select_from(ProcessInstanceModel)
        .join(
            BpmnProcessDefinitionModel,
            BpmnProcessDefinitionModel.id
            == ProcessInstanceModel.bpmn_process_definition_id,
        )
        .where(
            ProcessInstanceModel.id == WorkItemModel.process_instance_id,
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
            WorkItemModel.lane_assignment_id == fallback_group_id_for_definition,
        )
    )
    member_of_lane_group = exists(
        select(1).where(
            UserGroupAssignmentModel.group_id == WorkItemModel.lane_assignment_id,
            UserGroupAssignmentModel.user_id == user_id,
        )
    )
    task_lane_name = func.coalesce(
        TaskModel.properties_json["lane"].as_string(),
        TaskModel.runtime_info["lane"].as_string(),
    )
    task_has_lane_name = exists(
        select(1)
        .select_from(TaskModel)
        .where(
            TaskModel.guid == WorkItemModel.task_guid,
            TaskModel.m8f_tenant_id == tenant_id,
            func.nullif(func.trim(task_lane_name), "").is_not(None),
        )
    )
    has_normal_human_potential_owner = exists(
        select(1)
        .select_from(WorkItemUserModel)
        .join(UserModel, UserModel.id == WorkItemUserModel.user_id)
        .where(
            WorkItemUserModel.m8f_tenant_id == tenant_id,
            WorkItemUserModel.work_item_id == WorkItemModel.id,
            WorkItemUserModel.added_by.is_distinct_from(
                WorkItemUserAddedBy.fallback_group.value
            ),
            UserModel.is_service_account.is_not(True),
        )
    )
    lane_member = member_of_lane_group & (
        ~lane_assignment_is_fallback_group | task_has_lane_name
    )
    member_of_fallback_group = (
        exists(
            select(1)
            .select_from(UserGroupAssignmentModel)
            .join(
                ProcessInstanceModel,
                ProcessInstanceModel.id == WorkItemModel.process_instance_id,
            )
            .join(
                BpmnProcessDefinitionModel,
                BpmnProcessDefinitionModel.id
                == ProcessInstanceModel.bpmn_process_definition_id,
            )
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant_id,
                BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
                UserGroupAssignmentModel.user_id == user_id,
                UserGroupAssignmentModel.group_id == fallback_group_id_for_definition,
            )
        )
        & ~has_normal_human_potential_owner
    )
    already_potential_owner = exists(
        select(1).where(
            WorkItemUserModel.work_item_id == WorkItemModel.id,
            WorkItemUserModel.user_id == user_id,
        )
    )
    newly_assigned_rows = list(
        session.execute(
            select(WorkItemModel, lane_member.label("lane_member"))
            .where(
                WorkItemModel.m8f_tenant_id == tenant_id,
                WorkItemModel.completed.is_(False),
                or_(lane_member, member_of_fallback_group),
                ~already_potential_owner,
            )
            .order_by(WorkItemModel.id)
        ).all()
    )
    session.add_all(
        WorkItemUserModel(
            m8f_tenant_id=tenant_id,
            work_item_id=work_item.id,
            user_id=user_id,
            added_by=(
                WorkItemUserAddedBy.lane_assignment
                if lane_member
                else WorkItemUserAddedBy.fallback_group
            ),
        )
        for work_item, lane_member in newly_assigned_rows
    )
    session.flush()
    return [work_item for work_item, _ in newly_assigned_rows]


def claim_task(
    session: Session, *, tenant_id: str, work_item_id: int, user_id: int
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_CLAIM_COMMAND)
    _require_open(item)
    if item.actual_owner_id == user_id:
        return item
    if not _user_is_assigned(session, tenant_id, item.id, user_id):
        raise AuthorizationError("User is not assigned to this task")
    if item.actual_owner_id is not None:
        raise InvalidStateError("Task is already claimed by another user")
    return _assign_task(session, item, user_id, user_id, TaskEventType.task_claimed)


def unclaim_task(
    session: Session, *, tenant_id: str, work_item_id: int, user_id: int
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_UNCLAIM_COMMAND)
    _require_open(item)
    if item.actual_owner_id is None:
        raise InvalidStateError("Task is already unassigned")
    if item.actual_owner_id != user_id:
        raise AuthorizationError("Only the current owner can unclaim this task")
    return _assign_task(session, item, user_id, None, TaskEventType.task_unclaimed)


def reassign_task(
    session: Session,
    *,
    tenant_id: str,
    work_item_id: int,
    user_id: int,
    assignee_id: int,
    comment: str | None = None,
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_REASSIGN_COMMAND)
    _authorize_task(session, item, user_id, TASK_OVERRIDE_COMMAND)
    _require_open(item)
    if item.actual_owner_id == user_id:
        raise AuthorizationError(
            "Current owners must release the task before reassignment"
        )
    if item.actual_owner_id == assignee_id:
        return item
    if assignee_id == user_id:
        raise ValidationError("Use claim or takeover to assign the task to yourself")
    if comment is not None and (not isinstance(comment, str) or len(comment) > 2000):
        raise ValidationError("Reassignment comment must be at most 2000 characters")
    _authorize_assignee(session, item, user_id, assignee_id)
    return _assign_task(
        session, item, user_id, assignee_id, TaskEventType.task_reassigned, comment
    )


def take_over_task(
    session: Session, *, tenant_id: str, work_item_id: int, user_id: int
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_OVERRIDE_COMMAND)
    _require_claim(item, "takeover")
    if item.actual_owner_id == user_id:
        return item
    _authorize_assignee(session, item, user_id, user_id)
    return _assign_task(session, item, user_id, user_id, TaskEventType.task_taken_over)


def _authorize_assignee(
    session: Session,
    item: WorkItemModel,
    actor_id: int,
    assignee_id: int,
) -> None:
    assignee = ensure_user_belongs_to_tenant(
        session, tenant_id=item.m8f_tenant_id, user_id=assignee_id
    )
    if assignee.is_service_account is True:
        raise AuthorizationError("Service accounts cannot own workflow tasks")
    in_group = item.lane_assignment_id is not None and session.scalar(
        select(
            exists().where(
                UserGroupAssignmentModel.group_id == item.lane_assignment_id,
                UserGroupAssignmentModel.user_id == assignee_id,
            )
        )
    )
    is_fallback_potential_owner = session.scalar(
        select(
            exists().where(
                WorkItemUserModel.m8f_tenant_id == item.m8f_tenant_id,
                WorkItemUserModel.work_item_id == item.id,
                WorkItemUserModel.user_id == assignee_id,
                WorkItemUserModel.added_by == WorkItemUserAddedBy.fallback_group.value,
            )
        )
    )
    # A named lane owner is eligible for this task without being in the group.
    named_owner = session.scalar(
        select(
            exists().where(
                WorkItemUserModel.work_item_id == item.id,
                WorkItemUserModel.user_id == assignee_id,
                WorkItemUserModel.added_by == WorkItemUserAddedBy.lane_owner,
            )
        )
    )
    if not in_group and not is_fallback_potential_owner and not named_owner:
        _authorize_task(session, item, actor_id, TASK_CROSS_GROUP_COMMAND)


def _authorize_task(
    session: Session, item: WorkItemModel, user_id: int, command: str
) -> None:
    tenant_level = command in {TASK_OVERRIDE_COMMAND, TASK_CROSS_GROUP_COMMAND}
    require_command_authorization(
        session,
        tenant_id=item.m8f_tenant_id,
        actor_user_id=user_id,
        command_key=command,
        resource_type="tenant" if tenant_level else "task",
        resource_id=item.m8f_tenant_id
        if tenant_level
        else item.task_guid or str(item.id),
        metadata=_task_authorization_metadata(item),
    )


def _compare_and_update(
    session: Session, item: WorkItemModel, **values: object
) -> None:
    from m8flow_core.services.signal_registry import lock_process_instance

    if item.process_instance is not None:
        # Every task write also updates the instance. Lock it before the task,
        # as cancel and terminate do, or the two can deadlock.
        lock_process_instance(session, item.process_instance)
    result = session.execute(
        update(WorkItemModel)
        .where(
            WorkItemModel.id == item.id,
            WorkItemModel.m8f_tenant_id == item.m8f_tenant_id,
            WorkItemModel.completed.is_(False),
            WorkItemModel.actual_owner_id.is_not_distinct_from(item.actual_owner_id),
            WorkItemModel.claimed_at.is_not_distinct_from(item.claimed_at),
        )
        .values(**values)
        .execution_options(synchronize_session="fetch")
    )
    if not isinstance(result, CursorResult) or result.rowcount != 1:
        raise InvalidStateError(
            "Task assignment changed concurrently. Refresh the task and try again."
        )
    session.refresh(item)


def _assign_task(
    session: Session,
    item: WorkItemModel,
    actor_id: int,
    assignee_id: int | None,
    event_type: TaskEventType,
    comment: str | None = None,
) -> WorkItemModel:
    now = datetime.now(UTC)
    previous_owner = item.actual_owner_id
    _compare_and_update(
        session,
        item,
        actual_owner_id=assignee_id,
        claimed_at=now if assignee_id is not None else None,
        task_status=WorkItemState.CLAIMED
        if assignee_id is not None
        else WorkItemState.READY,
        updated_at=now,
    )
    item.process_instance.task_updated_at = now
    record_process_instance_event(
        session,
        tenant_id=item.m8f_tenant_id,
        process_instance_id=item.process_instance_id,
        task_guid=item.task_guid,
        event_type=event_type,
        occurred_at=now,
        user_id=actor_id,
        assignment={
            "work_item_id": item.id,
            "from_user_id": previous_owner,
            "to_user_id": assignee_id,
            "comment": comment,
        },
    )
    return item


def _require_open(item: WorkItemModel) -> None:
    if item.completed:
        raise InvalidStateError("Task is already completed")


def _require_claim(item: WorkItemModel, action: str) -> int:
    _require_open(item)
    if item.actual_owner_id is None:
        raise InvalidStateError(f"Task must be claimed before {action}")
    return item.actual_owner_id


def _load_task_for_write(
    session: Session, tenant_id: str, work_item_id: int, user_id: int
) -> WorkItemModel:
    from m8flow_core.services.signal_registry import lock_event_instance

    user = ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    if user.is_service_account is True:
        raise AuthorizationError("Service accounts cannot act on workflow tasks")
    item = _load_work_item(session, tenant_id=tenant_id, work_item_id=work_item_id)
    instance = item.process_instance
    lock_collaboration_instance(session, instance)
    lock_event_instance(session, instance)
    session.refresh(item)
    return item


def complete_task(
    session: Session,
    *,
    tenant_id: str,
    work_item_id: int,
    user_id: int,
    completed_at: datetime | None = None,
    task_payload: Mapping[str, object] | None = None,
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_COMPLETE_COMMAND)
    if item.actual_owner_id is None and not _user_is_assigned(
        session, tenant_id, item.id, user_id
    ):
        raise AuthorizationError("User is not assigned to this task")
    owner_id = _require_claim(item, "completion")
    if owner_id != user_id:
        raise AuthorizationError(
            "User does not own this task; take over before completion"
        )
    process_instance = item.process_instance
    if (
        process_instance is not None
        and process_instance.status == ProcessInstanceStatus.suspended.value
        and "m8f_compensation" in (process_instance.workflow_state_json or "")
    ):
        raise InvalidStateError(
            "Cannot complete a task while compensation is suspended"
        )
    completed_at = completed_at or datetime.now(UTC)
    if process_instance is None or process_instance.workflow_state_json is None:
        # Without workflow state there is nothing to advance; keep the payload.
        _persist_task_payload(
            session,
            tenant_id=tenant_id,
            process_instance_id=item.process_instance_id,
            task_payload=task_payload,
            completed_at=completed_at,
        )
    _compare_and_update(
        session,
        item,
        completed=True,
        completed_by_user_id=user_id,
        task_status=WorkItemState.COMPLETED,
        updated_at=completed_at,
    )
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=item.process_instance_id,
        event_type=TaskEventType.task_completed,
        task_guid=item.task_guid,
        user_id=user_id,
        occurred_at=completed_at,
    )
    task_model = item.task_model
    if task_model is not None:
        task_model.state = TaskState.get_name(TaskState.COMPLETED)
        task_model.ended_at = completed_at
        completed_guid = task_model.guid
    else:
        completed_guid = item.task_guid
    if completed_guid is not None:
        future_task = session.get(FutureTaskModel, completed_guid)
        if future_task is not None:
            future_task.completed = True
    if process_instance is not None:
        process_instance.task_updated_at = completed_at
        if process_instance.workflow_state_json is not None:
            process_instance = advance_process_instance_workflow(
                session,
                tenant_id=tenant_id,
                process_instance_id=item.process_instance_id,
                completed_task_guid=completed_guid or "",
                completed_at=completed_at,
                task_payload=task_payload,
            )
            if process_instance.status == ProcessInstanceStatus.complete.value:
                record_process_instance_event(
                    session,
                    tenant_id=tenant_id,
                    process_instance_id=item.process_instance_id,
                    event_type=ProcessLifecycleEventType.process_instance_completed,
                    task_guid=item.task_guid,
                    user_id=user_id,
                    occurred_at=completed_at,
                )
    session.flush()
    return item


def _load_work_item(
    session: Session, *, tenant_id: str, work_item_id: int
) -> WorkItemModel:
    item = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.m8f_tenant_id == tenant_id,
            WorkItemModel.id == work_item_id,
        )
    )
    if item is None:
        raise NotFoundError(
            f"Work item {work_item_id} was not found for tenant {tenant_id}"
        )
    return item


def _user_is_assigned(
    session: Session, tenant_id: str, work_item_id: int, user_id: int
) -> bool:
    return (
        session.scalar(
            select(WorkItemUserModel).where(
                WorkItemUserModel.m8f_tenant_id == tenant_id,
                WorkItemUserModel.work_item_id == work_item_id,
                WorkItemUserModel.user_id == user_id,
            )
        )
        is not None
    )


def _task_authorization_metadata(item: WorkItemModel) -> dict[str, object]:
    return {
        "work_item_id": item.id,
        "process_instance_id": item.process_instance_id,
        "task_guid": item.task_guid,
        "task_name": item.task_name,
        "task_status": item.task_status,
        "actual_owner_id": item.actual_owner_id,
        "claimed_at": item.claimed_at,
        "lane_name": item.lane_name,
        "lane_assignment_id": item.lane_assignment_id,
        "completed": item.completed,
    }
