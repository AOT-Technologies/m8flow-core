#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from SpiffWorkflow.util.task import TaskState
from sqlalchemy import Select, and_, exists, func, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from m8flow_core.errors import (
    AuthorizationError,
    InvalidStateError,
    NotFoundError,
    ValidationError,
)
from m8flow_core.models.future_task import FutureTaskModel
from m8flow_core.models.group import GroupModel
from m8flow_core.models.process_instance import (
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessLifecycleEventType,
    TaskEventType,
)
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user_group_assignment import UserGroupAssignmentModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.models.work_item_user import (
    WorkItemUserAddedBy,
    WorkItemUserModel,
)
from m8flow_core.services.authorization import (
    TASK_ANY_REASSIGN_COMMAND,
    TASK_CLAIM_COMMAND,
    TASK_COMPLETE_COMMAND,
    TASK_CROSS_GROUP_COMMAND,
    TASK_GROUP_REASSIGN_COMMAND,
    TASK_OVERRIDE_COMMAND,
    TASK_REASSIGN_COMMAND,
    TASK_UNCLAIM_COMMAND,
    build_authorization_request,
    require_command_authorization,
    resolve_authorization_policy,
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
    session: Session, *, tenant_id: str, user_id: int | None = None
) -> list[WorkItemModel]:
    if user_id is not None:
        ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    stmt: Select[tuple[WorkItemModel]] = select(WorkItemModel).where(
        WorkItemModel.m8f_tenant_id == tenant_id,
        WorkItemModel.completed.is_(False),
    )
    if user_id is not None:
        stmt = stmt.where(task_candidate_condition(user_id))
    return list(session.scalars(stmt.order_by(WorkItemModel.id)).all())


def assign_pending_tasks_for_user(
    session: Session, *, tenant_id: str, user_id: int
) -> list[WorkItemModel]:
    """Add ``user_id`` to open lane work items of the groups they belong to.

    Covers every open work item in the tenant whose lane group currently
    includes the user and that the user is not yet a potential owner of. Each
    gets a ``lane_assignment`` row. Returns the newly assigned work items in
    ID order; work items without a lane group are never touched.
    """
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    member_of_lane_group = exists(
        select(1).where(
            UserGroupAssignmentModel.group_id == WorkItemModel.lane_assignment_id,
            UserGroupAssignmentModel.user_id == user_id,
        )
    )
    already_potential_owner = exists(
        select(1).where(
            WorkItemUserModel.work_item_id == WorkItemModel.id,
            WorkItemUserModel.user_id == user_id,
        )
    )
    newly_assigned = list(
        session.scalars(
            select(WorkItemModel)
            .where(
                WorkItemModel.m8f_tenant_id == tenant_id,
                WorkItemModel.completed.is_(False),
                WorkItemModel.lane_assignment_id.is_not(None),
                member_of_lane_group,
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
            added_by=WorkItemUserAddedBy.lane_assignment,
        )
        for work_item in newly_assigned
    )
    session.flush()
    return newly_assigned


def claim_task(
    session: Session, *, tenant_id: str, work_item_id: int, user_id: int
) -> WorkItemModel:
    item = _load_task_for_write(session, tenant_id, work_item_id, user_id)
    _authorize_task(session, item, user_id, TASK_CLAIM_COMMAND)
    _require_open(item)
    if not _user_is_assigned(session, tenant_id, item.id, user_id):
        raise AuthorizationError("User is not assigned to this task")
    if item.actual_owner_id == user_id:
        return item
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
        # Return to queue: a non-owner needs the takeover grant.
        _authorize_task(session, item, user_id, TASK_OVERRIDE_COMMAND)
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
    broad_reassign = _allows_tenant_task_command(
        session, item, user_id, TASK_ANY_REASSIGN_COMMAND
    )
    delegated = _allows_tenant_task_command(
        session, item, user_id, TASK_GROUP_REASSIGN_COMMAND
    )
    if not broad_reassign and not delegated:
        _authorize_task(session, item, user_id, TASK_OVERRIDE_COMMAND)
    _require_open(item)
    if item.actual_owner_id == user_id:
        raise AuthorizationError(
            "Current owners must release the task before reassignment"
        )
    if assignee_id == user_id:
        raise ValidationError("Use claim or takeover to assign the task to yourself")
    if comment is not None and (not isinstance(comment, str) or len(comment) > 2000):
        raise ValidationError("Reassignment comment must be at most 2000 characters")
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=assignee_id)
    in_group = _is_eligible_assignee(session, item, assignee_id)
    if (
        delegated
        and not broad_reassign
        and not _allows_tenant_task_command(
            session, item, user_id, TASK_OVERRIDE_COMMAND
        )
    ):
        if not in_group or not _is_lane_member(session, item, user_id):
            raise AuthorizationError(
                "Delegated reassignment requires membership in the task group"
            )
    elif not in_group and not broad_reassign:
        _authorize_task(session, item, user_id, TASK_CROSS_GROUP_COMMAND)
    if item.actual_owner_id == assignee_id and (
        in_group or item.owner_assigned_outside_lane
    ):
        return item
    return _assign_task(
        session,
        item,
        user_id,
        assignee_id,
        TaskEventType.task_reassigned,
        comment,
        outside_lane=not in_group,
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
    return _assign_task(
        session,
        item,
        user_id,
        user_id,
        TaskEventType.task_taken_over,
        outside_lane=not _is_eligible_assignee(session, item, user_id),
    )


def _authorize_assignee(
    session: Session,
    item: WorkItemModel,
    actor_id: int,
    assignee_id: int,
) -> None:
    ensure_user_belongs_to_tenant(
        session, tenant_id=item.m8f_tenant_id, user_id=assignee_id
    )
    if not _is_eligible_assignee(session, item, assignee_id):
        _authorize_task(session, item, actor_id, TASK_CROSS_GROUP_COMMAND)


def _is_lane_member(session: Session, item: WorkItemModel, user_id: int) -> bool:
    return item.lane_assignment_id is not None and bool(
        session.scalar(
            select(
                exists().where(
                    WorkItemModel.id == item.id,
                    _lane_member_condition(user_id),
                )
            )
        )
    )


def _is_named_lane_owner(session: Session, item: WorkItemModel, user_id: int) -> bool:
    """A named lane owner is eligible for this task without being in the group.

    Follows the same rule as ``task_candidate_condition``, so reassignment never
    treats as inside the lane someone who then cannot see or complete the task.
    """
    return bool(
        session.scalar(
            select(
                exists().where(
                    WorkItemModel.id == item.id,
                    WorkItemUserModel.work_item_id == WorkItemModel.id,
                    WorkItemUserModel.m8f_tenant_id == WorkItemModel.m8f_tenant_id,
                    WorkItemUserModel.user_id == user_id,
                    WorkItemUserModel.added_by == WorkItemUserAddedBy.lane_owner,
                    _direct_candidates_apply(),
                )
            )
        )
    )


def _is_eligible_assignee(session: Session, item: WorkItemModel, user_id: int) -> bool:
    return _is_lane_member(session, item, user_id) or _is_named_lane_owner(
        session, item, user_id
    )


def _allows_tenant_task_command(
    session: Session, item: WorkItemModel, user_id: int, command: str
) -> bool:
    request = build_authorization_request(
        tenant_id=item.m8f_tenant_id,
        actor_user_id=user_id,
        command_key=command,
        metadata=_task_authorization_metadata(item),
    )
    return resolve_authorization_policy().authorize(session, request).allowed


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
    actor_id: int | None,
    assignee_id: int | None,
    event_type: TaskEventType,
    comment: str | None = None,
    *,
    outside_lane: bool = False,
) -> WorkItemModel:
    now = datetime.now(UTC)
    previous_owner = item.actual_owner_id
    _compare_and_update(
        session,
        item,
        actual_owner_id=assignee_id,
        owner_assigned_outside_lane=outside_lane,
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
    ensure_user_belongs_to_tenant(session, tenant_id=tenant_id, user_id=user_id)
    return _lock_task(session, tenant_id, work_item_id)


def _lock_task(session: Session, tenant_id: str, work_item_id: int) -> WorkItemModel:
    from m8flow_core.services.signal_registry import lock_event_instance

    item = _load_work_item(session, tenant_id=tenant_id, work_item_id=work_item_id)
    instance = item.process_instance
    lock_collaboration_instance(session, instance)
    lock_event_instance(session, instance)
    session.refresh(item)
    return item


def reconcile_task_owner(
    session: Session,
    *,
    tenant_id: str,
    work_item_id: int,
    expected_owner_id: int,
    expected_claimed_at: datetime | None,
    reason: str,
) -> bool:
    """Release an observed open claim if it remains ineligible after locking.

    The trusted embedder verifies inactivity or tenant removal. Core checks
    current group membership again before releasing for loss of group access.
    """
    reasons = {
        "owner_inactive": "Released: user deactivated",
        "owner_removed": "Released: user removed from tenant",
        "owner_not_in_group": "Released: user removed from task group",
    }
    if reason not in reasons:
        raise ValidationError("Unknown automatic release reason")
    item = _lock_task(session, tenant_id, work_item_id)
    if (
        item.completed
        or item.actual_owner_id != expected_owner_id
        or item.claimed_at != expected_claimed_at
    ):
        return False
    if reason == "owner_not_in_group" and _user_is_assigned(
        session, tenant_id, item.id, expected_owner_id
    ):
        return False
    try:
        _assign_task(
            session, item, None, None, TaskEventType.task_unclaimed, reasons[reason]
        )
    except InvalidStateError:
        return False
    return True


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
    if item.actual_owner_id is not None and item.actual_owner_id != user_id:
        raise AuthorizationError(
            "User does not own this task; take over before completion"
        )
    if not _user_is_assigned(session, tenant_id, item.id, user_id):
        raise AuthorizationError("User is not assigned to this task")
    _require_claim(item, "completion")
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


def _lane_member_condition(user_id: int | None) -> ColumnElement[bool]:
    """Current member of the work item's lane group, within the item's tenant.

    Group membership carries no tenant, and a legacy unqualified group can be
    shared by tenants. Membership counts directly only for a group qualified
    with the item's tenant (``{tenant}:{lane}``). For any other group it also
    needs the tenant's ``lane_assignment`` row, written after a tenant check.
    ``user_id=None`` asks whether the lane has any such member.
    """
    tenant_prefix = func.lower(WorkItemModel.m8f_tenant_id) + ":"
    tenant_qualified = exists().where(
        GroupModel.id == WorkItemModel.lane_assignment_id,
        # Not LIKE: "_" in a tenant id would match any character.
        func.substr(func.lower(GroupModel.identifier), 1, func.length(tenant_prefix))
        == tenant_prefix,
    )
    tenant_lane_row = exists().where(
        WorkItemUserModel.work_item_id == WorkItemModel.id,
        WorkItemUserModel.m8f_tenant_id == WorkItemModel.m8f_tenant_id,
        WorkItemUserModel.user_id == UserGroupAssignmentModel.user_id,
        WorkItemUserModel.added_by == WorkItemUserAddedBy.lane_assignment,
    )
    conditions = [
        UserGroupAssignmentModel.group_id == WorkItemModel.lane_assignment_id,
        or_(tenant_qualified, tenant_lane_row),
    ]
    if user_id is not None:
        conditions.append(UserGroupAssignmentModel.user_id == user_id)
    return exists().where(*conditions)


def _direct_candidates_apply() -> ColumnElement[bool]:
    """Whether direct candidate rows count for a WorkItemModel.

    Directory-managed tenants use authoritative lane membership, except that
    direct (fallback) candidates count while the lane has no current member.
    """
    return or_(
        ~exists().where(
            M8flowTenantModel.id == WorkItemModel.m8f_tenant_id,
            M8flowTenantModel.directory_managed_lanes.is_(True),
        ),
        ~_lane_member_condition(None),
    )


def task_candidate_condition(user_id: int) -> ColumnElement[bool]:
    """SQL condition for current assignment eligibility on a WorkItemModel."""
    current_member = _lane_member_condition(user_id)
    direct_candidate = exists().where(
        WorkItemUserModel.work_item_id == WorkItemModel.id,
        WorkItemUserModel.m8f_tenant_id == WorkItemModel.m8f_tenant_id,
        WorkItemUserModel.user_id == user_id,
    )
    # Standalone embedders may persist direct, legacy assignments on lane tasks,
    # and named lane owners own a task without joining its group.
    standalone_direct = (
        exists().where(
            WorkItemUserModel.work_item_id == WorkItemModel.id,
            WorkItemUserModel.m8f_tenant_id == WorkItemModel.m8f_tenant_id,
            WorkItemUserModel.user_id == user_id,
            or_(
                WorkItemUserModel.added_by.is_(None),
                WorkItemUserModel.added_by != WorkItemUserAddedBy.lane_assignment,
            ),
        )
        & _direct_candidates_apply()
    )
    owner = WorkItemModel.actual_owner_id == user_id
    return or_(
        and_(WorkItemModel.lane_assignment_id.is_not(None), current_member),
        and_(WorkItemModel.lane_assignment_id.is_(None), or_(direct_candidate, owner)),
        and_(owner, WorkItemModel.owner_assigned_outside_lane.is_(True)),
        standalone_direct,
    )


def _user_is_assigned(
    session: Session, tenant_id: str, work_item_id: int, user_id: int
) -> bool:
    return bool(
        session.scalar(
            select(
                exists().where(
                    WorkItemModel.m8f_tenant_id == tenant_id,
                    WorkItemModel.id == work_item_id,
                    task_candidate_condition(user_id),
                )
            )
        )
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
