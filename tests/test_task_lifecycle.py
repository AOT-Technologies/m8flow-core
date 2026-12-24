#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from unittest.mock import Mock

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.bpmn_process import BpmnProcessModel
from m8flow_core.models.bpmn_process_definition import (
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.future_task import FutureTaskModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.task import TaskModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.user_group_assignment import UserGroupAssignmentModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.models.work_item_user import WorkItemUserAddedBy, WorkItemUserModel
from m8flow_core.services import tasks
from m8flow_core.services.authorization import (
    ROLE_USER,
    ensure_v1_role,
    find_or_create_group,
    grant_permission_to_user,
)
from m8flow_core.services.tasks import claim_task, complete_task, get_pending_tasks
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.workflow_runtime import _upsert_work_item


def _seed_assignment_queue(session):
    tenant = M8flowTenantModel(id="tenant-a", name="Tenant A", slug="tenant-a")
    users = {
        name: UserModel(
            username=name,
            service="https://example.test/realms/m8flow",
            service_id=name,
            realm_identifier="tenant-b" if name == "foreign" else tenant.id,
        )
        for name in (
            "asha",
            "ravi",
            "auditor",
            "tenant_admin",
            "administrator",
            "foreign",
        )
    }
    session.add_all([tenant, *users.values()])
    session.flush()
    ids = {name: user.id for name, user in users.items()}
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_USER, user_ids=ids.values()
    )
    group = find_or_create_group(session, identifier="tenant-a:finance", name="Finance")
    instance = ProcessInstanceModel(
        m8f_tenant_id=tenant.id,
        process_model_identifier="invoice",
        process_model_display_name="Invoice",
        process_initiator_id=ids["asha"],
    )
    session.add(instance)
    session.flush()
    item = WorkItemModel(
        m8f_tenant_id=tenant.id,
        process_instance_id=instance.id,
        lane_assignment_id=group.id,
        task_status="READY",
        completed=False,
    )
    session.add(item)
    session.flush()
    for name in ("asha", "ravi"):
        session.add_all(
            [
                UserGroupAssignmentModel(group_id=group.id, user_id=ids[name]),
                WorkItemUserModel(
                    m8f_tenant_id=tenant.id, work_item_id=item.id, user_id=ids[name]
                ),
            ]
        )
    for name, permission in (
        ("tenant_admin", api.TASK_OVERRIDE_COMMAND),
        ("tenant_admin", api.TASK_REASSIGN_COMMAND),
        ("administrator", api.TASK_REASSIGN_COMMAND),
        ("administrator", api.TASK_OVERRIDE_COMMAND),
        ("administrator", api.TASK_CROSS_GROUP_COMMAND),
    ):
        grant_permission_to_user(
            session,
            user_id=ids[name],
            permission="execute",
            command=permission,
            resource_type="tenant",
            resource_id=tenant.id,
        )
    session.flush()
    return tenant, group, instance, item, ids


def test_task_handoff_keeps_original_queue_and_audits_actual_actor(session) -> None:
    tenant, group, instance, item, ids = _seed_assignment_queue(session)
    claim = api.ClaimTaskCommand(tenant.id, item.id, ids["asha"])
    api.execute_command(session, claim)
    original_claimed_at = item.claimed_at
    assert (
        original_claimed_at is not None
        and original_claimed_at.utcoffset() == timedelta(0)
    )
    api.execute_command(session, claim)
    assert item.claimed_at == original_claimed_at
    with pytest.raises(api.InvalidStateError, match="already claimed by another user"):
        api.execute_command(
            session, api.ClaimTaskCommand(tenant.id, item.id, ids["ravi"])
        )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.TakeOverTaskCommand(tenant.id, item.id, ids["tenant_admin"])
        )
    with session.begin_nested() as rollback:
        api.execute_command(
            session, api.UnclaimTaskCommand(tenant.id, item.id, ids["asha"])
        )
        rollback.rollback()
    assert item.actual_owner_id == ids["asha"]
    for actor, recipient in (
        ("asha", "auditor"),
        ("asha", "ravi"),
        ("tenant_admin", "auditor"),
        ("administrator", "foreign"),
    ):
        with pytest.raises(api.AuthorizationError):
            api.execute_command(
                session,
                api.ReassignTaskCommand(tenant.id, item.id, ids[actor], ids[recipient]),
            )
    api.execute_command(
        session,
        api.ReassignTaskCommand(
            tenant.id,
            item.id,
            ids["tenant_admin"],
            ids["ravi"],
            "Coverage",
        ),
    )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.CompleteTaskCommand(tenant.id, item.id, ids["asha"])
        )
    api.execute_command(
        session,
        api.ReassignTaskCommand(
            tenant.id, item.id, ids["administrator"], ids["auditor"]
        ),
    )
    assert api.get_pending_tasks(
        session, tenant_id=tenant.id, user_id=ids["auditor"]
    ) == [item]
    api.execute_command(
        session, api.UnclaimTaskCommand(tenant.id, item.id, ids["auditor"])
    )
    assert item.actual_owner_id is item.claimed_at is None
    assert item.lane_assignment_id == group.id
    assert (
        api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["auditor"])
        == []
    )
    api.execute_command(session, claim)
    with pytest.raises(api.AuthorizationError, match="does not own this task"):
        api.execute_command(
            session, api.CompleteTaskCommand(tenant.id, item.id, ids["tenant_admin"])
        )
    session.add(
        UserGroupAssignmentModel(group_id=group.id, user_id=ids["tenant_admin"])
    )
    session.flush()
    api.execute_command(
        session, api.TakeOverTaskCommand(tenant.id, item.id, ids["tenant_admin"])
    )
    api.execute_command(
        session, api.CompleteTaskCommand(tenant.id, item.id, ids["tenant_admin"])
    )
    assert item.actual_owner_id == ids["tenant_admin"]
    assert item.completed_by_user_id == ids["tenant_admin"]
    events = api.get_process_instance_events(
        session, tenant_id=tenant.id, process_instance_id=instance.id
    )
    assert [event.event_type for event in events] == [
        "task_claimed",
        "task_reassigned",
        "task_reassigned",
        "task_unclaimed",
        "task_claimed",
        "task_taken_over",
        "task_completed",
    ]
    assert events[1].assignment == {
        "work_item_id": item.id,
        "from_user_id": ids["asha"],
        "to_user_id": ids["ravi"],
        "comment": "Coverage",
    }
    assert events[-2].assignment == {
        "work_item_id": item.id,
        "from_user_id": ids["asha"],
        "to_user_id": ids["tenant_admin"],
        "comment": None,
    }
    assert events[-1].assignment is None
    assert events[-1].user_id == ids["tenant_admin"]


@pytest.mark.parametrize(
    ("added_by", "directory_managed", "allowed"),
    [
        (WorkItemUserAddedBy.lane_owner, False, True),
        # A leftover row of someone who has left the lane group.
        (WorkItemUserAddedBy.lane_assignment, False, False),
        # Directory-managed lanes ignore named owners, as view and complete do.
        (WorkItemUserAddedBy.lane_owner, True, False),
    ],
)
def test_reassigning_to_a_named_lane_owner_needs_no_cross_group_permission(
    session, added_by: WorkItemUserAddedBy, directory_managed: bool, allowed: bool
) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    tenant.directory_managed_lanes = directory_managed
    session.add(
        WorkItemUserModel(
            m8f_tenant_id=tenant.id,
            work_item_id=item.id,
            user_id=ids["auditor"],
            added_by=added_by,
        )
    )
    api.execute_command(session, api.ClaimTaskCommand(tenant.id, item.id, ids["asha"]))
    reassign = api.ReassignTaskCommand(
        tenant.id, item.id, ids["tenant_admin"], ids["auditor"]
    )

    if allowed:
        api.execute_command(session, reassign)
        assert item.actual_owner_id == ids["auditor"]
    else:
        with pytest.raises(api.AuthorizationError):
            api.execute_command(session, reassign)


def test_reassign_without_claim_requires_override(session) -> None:
    tenant, _, instance, item, ids = _seed_assignment_queue(session)
    for actor in ("asha", "ravi"):
        with pytest.raises(api.AuthorizationError):
            api.execute_command(
                session,
                api.ReassignTaskCommand(tenant.id, item.id, ids[actor], ids["ravi"]),
            )
    with pytest.raises(api.ValidationError):
        api.execute_command(
            session,
            api.ReassignTaskCommand(
                tenant.id, item.id, ids["tenant_admin"], ids["tenant_admin"]
            ),
        )
    api.execute_command(
        session,
        api.ReassignTaskCommand(
            tenant.id, item.id, ids["tenant_admin"], ids["ravi"], "Please cover"
        ),
    )
    assert item.actual_owner_id == ids["ravi"]
    assert item.claimed_at is not None
    events = api.get_process_instance_events(
        session, tenant_id=tenant.id, process_instance_id=instance.id
    )
    assert [event.event_type for event in events] == ["task_reassigned"]
    assert events[0].user_id == ids["tenant_admin"]
    assert events[0].assignment == {
        "work_item_id": item.id,
        "from_user_id": None,
        "to_user_id": ids["ravi"],
        "comment": "Please cover",
    }
    # Ownership does not give a reviewer permission to hand off the claim.
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session,
            api.ReassignTaskCommand(tenant.id, item.id, ids["ravi"], ids["asha"]),
        )
    assert item.actual_owner_id == ids["ravi"]


def test_owner_cannot_reassign_even_with_all_assignment_grants(
    session,
) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    actor = ids["asha"]
    for command in (api.TASK_REASSIGN_COMMAND, api.TASK_CROSS_GROUP_COMMAND):
        grant_permission_to_user(
            session,
            user_id=actor,
            permission="execute",
            command=command,
            resource_type="tenant",
            resource_id=tenant.id,
        )
    api.execute_command(session, api.ClaimTaskCommand(tenant.id, item.id, actor))
    handoff = api.ReassignTaskCommand(tenant.id, item.id, actor, ids["auditor"])

    with pytest.raises(api.AuthorizationError, match="task.override"):
        api.execute_command(session, handoff)
    assert item.actual_owner_id == actor

    grant_permission_to_user(
        session,
        user_id=actor,
        permission="execute",
        command=api.TASK_OVERRIDE_COMMAND,
        resource_type="tenant",
        resource_id=tenant.id,
    )
    for recipient in (ids["ravi"], ids["auditor"]):
        with pytest.raises(api.AuthorizationError, match="must release"):
            api.execute_command(
                session, api.ReassignTaskCommand(tenant.id, item.id, actor, recipient)
            )
    assert item.actual_owner_id == actor
    api.execute_command(session, api.UnclaimTaskCommand(tenant.id, item.id, actor))
    api.execute_command(session, handoff)
    assert item.actual_owner_id == ids["auditor"]


def test_basic_admin_role_can_override_task_assignments(session) -> None:
    from m8flow_core.services.authorization import (
        ROLE_ADMIN,
        ROLE_MANAGER,
        V1_BASIC_ROLE_COMMAND_KEYS,
    )

    assert api.TASK_OVERRIDE_COMMAND in V1_BASIC_ROLE_COMMAND_KEYS[ROLE_ADMIN]
    for role in (ROLE_USER, ROLE_MANAGER):
        assert api.TASK_OVERRIDE_COMMAND not in V1_BASIC_ROLE_COMMAND_KEYS[role]
        assert api.TASK_REASSIGN_COMMAND not in V1_BASIC_ROLE_COMMAND_KEYS[role]
    for role in (ROLE_USER, ROLE_MANAGER, ROLE_ADMIN):
        assert api.TASK_CROSS_GROUP_COMMAND not in V1_BASIC_ROLE_COMMAND_KEYS[role]
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    admin = UserModel(
        username="role-admin",
        service="https://example.test/realms/m8flow",
        service_id="role-admin",
        realm_identifier=tenant.id,
    )
    session.add(admin)
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[admin.id]
    )
    # Outside the lane group, the basic admin needs task.reassign_cross_group.
    with pytest.raises(api.AuthorizationError, match="task.reassign_cross_group"):
        api.execute_command(
            session,
            api.ReassignTaskCommand(tenant.id, item.id, admin.id, ids["auditor"]),
        )
    api.execute_command(
        session, api.ReassignTaskCommand(tenant.id, item.id, admin.id, ids["asha"])
    )
    assert item.actual_owner_id == ids["asha"]
    with pytest.raises(api.AuthorizationError, match="task.reassign_cross_group"):
        api.execute_command(
            session, api.TakeOverTaskCommand(tenant.id, item.id, admin.id)
        )
    assert item.actual_owner_id == ids["asha"]


def test_verified_members_scope_covers_only_the_listed_tenant_users(session) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    handoff = api.ReassignTaskCommand(
        tenant.id, item.id, ids["administrator"], ids["foreign"]
    )

    # A verified actor does not vouch for an unlisted recipient.
    with api.verified_tenant_members_scope(tenant.id, (ids["administrator"],)):
        with pytest.raises(api.AuthorizationError, match="does not belong"):
            api.execute_command(session, handoff)
    # Pairs verified for another tenant do not apply here.
    with api.verified_tenant_members_scope("tenant-b", (ids["foreign"],)):
        with pytest.raises(api.AuthorizationError, match="does not belong"):
            api.execute_command(session, handoff)
    with api.verified_tenant_members_scope(tenant.id, (ids["foreign"],)):
        api.execute_command(session, handoff)
    assert item.actual_owner_id == ids["foreign"]

    # The scope ends with its block.
    with pytest.raises(api.AuthorizationError, match="does not belong"):
        ensure_user_belongs_to_tenant(
            session, tenant_id=tenant.id, user_id=ids["foreign"]
        )


@pytest.mark.parametrize(
    "already_claimed", [False, True], ids=["two-claims", "handoff-and-complete"]
)
def test_competing_assignment_writes_have_one_winner(
    engine, monkeypatch, already_claimed: bool
) -> None:
    with Session(engine) as session, session.begin():
        tenant, _, instance, item, ids = _seed_assignment_queue(session)
        tenant_id, instance_id, item_id = tenant.id, instance.id, item.id
        first_claim = api.ClaimTaskCommand(tenant_id, item_id, ids["asha"])
        if already_claimed:
            api.execute_command(session, first_claim)
            commands = [
                api.ReassignTaskCommand(
                    tenant_id, item_id, ids["tenant_admin"], ids["ravi"]
                ),
                api.CompleteTaskCommand(tenant_id, item_id, ids["asha"]),
            ]
        else:
            commands = [
                first_claim,
                api.ClaimTaskCommand(tenant_id, item_id, ids["ravi"]),
            ]

    compare_and_update = tasks._compare_and_update
    barrier = Barrier(2, timeout=10)

    def update_together(*args, **values):
        barrier.wait()
        return compare_and_update(*args, **values)

    monkeypatch.setattr(tasks, "_compare_and_update", update_together)

    def run(command):
        try:
            with Session(engine) as session, session.begin():
                api.execute_command(session, command)
            return True
        except api.InvalidStateError:
            return False

    with ThreadPoolExecutor(2) as workers:
        assert sorted(workers.map(run, commands)) == [False, True]
    with Session(engine) as session:
        events = api.get_process_instance_events(
            session, tenant_id=tenant_id, process_instance_id=instance_id
        )
        assert len(events) == (2 if already_claimed else 1)


def test_task_claim_and_complete_marks_future_task_completed(session) -> None:
    tenant = M8flowTenantModel(id="tenant-a", name="Tenant A", slug="tenant-a")
    service_url = f"http://localhost:7002/realms/{tenant.slug}"
    user = UserModel(
        username="alice",
        email="alice@example.com",
        service=service_url,
        service_id="alice-keycloak",
        display_name="Alice",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )

    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=tenant.id,
        role_name=ROLE_USER,
        user_ids=[user.id],
    )

    definition = BpmnProcessDefinitionModel(
        m8f_tenant_id=tenant.id,
        process_xml_digest="test-definition-digest",
        bpmn_identifier="invoice-approval",
        bpmn_name="Invoice Approval",
        properties_json={"version": 1},
        bpmn_version_control_type="git",
        bpmn_version_control_identifier="main",
        created_at=datetime.fromtimestamp(900, UTC),
        updated_at=datetime.fromtimestamp(900, UTC),
    )
    session.add(definition)
    session.flush()

    bpmn_process = BpmnProcessModel(
        m8f_tenant_id=tenant.id,
        guid="process-a",
        bpmn_process_definition_id=definition.id,
        top_level_process_id=None,
        direct_parent_process_id=None,
        properties_json={"root": "task-root"},
        json_data_hash="process-json-a",
    )
    session.add(bpmn_process)
    session.flush()

    task_definition = TaskDefinitionModel(
        m8f_tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        bpmn_identifier="approve_invoice",
        bpmn_name="Approve Invoice",
        typename="UserTask",
        properties_json={"allowGuest": False},
        created_at=datetime.fromtimestamp(950, UTC),
        updated_at=datetime.fromtimestamp(950, UTC),
    )
    session.add(task_definition)
    session.flush()

    process_instance = ProcessInstanceModel(
        m8f_tenant_id=tenant.id,
        process_model_identifier="invoice-approval",
        process_model_display_name="invoice-approval",
        process_initiator_id=user.id,
        bpmn_process_definition_id=definition.id,
        bpmn_process_id=bpmn_process.id,
        status="running",
        created_at=datetime.fromtimestamp(1_000, UTC),
        updated_at=datetime.fromtimestamp(1_000, UTC),
    )
    session.add(process_instance)
    session.flush()

    task = TaskModel(
        m8f_tenant_id=tenant.id,
        guid="task-a",
        bpmn_process_id=bpmn_process.id,
        process_instance_id=process_instance.id,
        task_definition_id=task_definition.id,
        state="READY",
        properties_json={"task_spec": "Approve Invoice"},
        json_data_hash="json-hash-a",
        python_env_data_hash="env-hash-a",
    )
    session.add(task)
    session.flush()

    human_task = WorkItemModel(
        m8f_tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        task_guid=task.guid,
        lane_assignment_id=None,
        completed_by_user_id=None,
        actual_owner_id=None,
        task_status="READY",
        completed=False,
    )
    session.add(human_task)
    session.flush()
    session.add(
        WorkItemUserModel(
            m8f_tenant_id=tenant.id,
            work_item_id=human_task.id,
            user_id=user.id,
            added_by=None,
        )
    )
    session.flush()

    session.add(
        FutureTaskModel(
            m8f_tenant_id=tenant.id,
            guid=task.guid,
            run_at=datetime.fromtimestamp(100, UTC),
            queued_to_run_at=datetime.fromtimestamp(90, UTC),
            updated_at=datetime.fromtimestamp(100, UTC),
        )
    )
    session.flush()

    seeded_future_task = session.get(FutureTaskModel, task.guid)
    assert seeded_future_task is not None
    seeded_future_task.run_at = datetime.fromtimestamp(200, UTC)
    seeded_future_task.queued_to_run_at = datetime.fromtimestamp(150, UTC)
    session.flush()

    future_task_count = session.scalar(
        select(func.count())
        .select_from(FutureTaskModel)
        .where(FutureTaskModel.guid == task.guid)
    )
    assert future_task_count == 1
    future_task = session.get(FutureTaskModel, task.guid)
    assert future_task is not None
    assert future_task.queued_to_run_at is not None
    assert future_task.run_at.tzinfo is not None
    assert future_task.queued_to_run_at.tzinfo is not None
    assert future_task.updated_at.tzinfo is not None
    assert future_task.run_at.timestamp() == 200
    assert future_task.queued_to_run_at.timestamp() == 150
    assert future_task.completed is False

    claimed_task = claim_task(
        session,
        tenant_id=tenant.id,
        work_item_id=human_task.id,
        user_id=user.id,
    )
    _upsert_work_item(
        session,
        process_instance=process_instance,
        task_model=task,
        task=Mock(),
        task_definition=task_definition,
        occurred_at=datetime.now(UTC),
    )
    assert claimed_task.actual_owner_id == user.id
    assert claimed_task.claimed_at is not None
    assert claimed_task.actual_owner_id == user.id
    assert claimed_task.task_status == "CLAIMED"
    assert [
        task.id
        for task in get_pending_tasks(session, tenant_id=tenant.id, user_id=user.id)
    ] == [human_task.id]

    completed_task = complete_task(
        session,
        tenant_id=tenant.id,
        work_item_id=human_task.id,
        user_id=user.id,
        completed_at=datetime.fromtimestamp(1_234, UTC),
    )
    assert completed_task.completed is True
    assert completed_task.completed_by_user_id == user.id
    assert completed_task.task_status == "COMPLETED"
    assert completed_task.task_model.state == "COMPLETED"
    assert completed_task.task_model.ended_at.timestamp() == 1_234

    future_task = session.get(FutureTaskModel, task.guid)
    assert future_task is not None
    assert future_task.completed is True
    assert get_pending_tasks(session, tenant_id=tenant.id, user_id=user.id) == []

    # A closed task that becomes ready again (retry or re-entry) drops the old claim.
    _upsert_work_item(
        session,
        process_instance=process_instance,
        task_model=task,
        task=Mock(),
        task_definition=task_definition,
        occurred_at=datetime.now(UTC),
    )
    assert completed_task.task_status == "READY"
    assert completed_task.completed is False
    assert completed_task.actual_owner_id is None
    assert completed_task.claimed_at is None


def test_directory_lane_revocation_and_reconciliation(session) -> None:
    from sqlalchemy import delete

    tenant, group, instance, item, ids = _seed_assignment_queue(session)
    tenant.directory_managed_lanes = True
    api.execute_command(session, api.ClaimTaskCommand(tenant.id, item.id, ids["asha"]))
    claimed_at = item.claimed_at
    session.execute(
        delete(UserGroupAssignmentModel).where(
            UserGroupAssignmentModel.group_id == group.id,
            UserGroupAssignmentModel.user_id == ids["asha"],
        )
    )
    assert (
        api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["asha"]) == []
    )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ClaimTaskCommand(tenant.id, item.id, ids["asha"])
        )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.CompleteTaskCommand(tenant.id, item.id, ids["asha"])
        )
    command = api.ReconcileTaskOwnerCommand(
        tenant.id, item.id, ids["asha"], claimed_at, "owner_not_in_group"
    )
    assert api.execute_command(session, command) is True
    assert api.execute_command(session, command) is False
    assert item.actual_owner_id is None and item.claimed_at is None
    events = api.get_process_instance_events(
        session, tenant_id=tenant.id, process_instance_id=instance.id
    )
    assert events[-1].user_id is None
    assert events[-1].assignment["comment"] == "Released: user removed from task group"
    session.add(UserGroupAssignmentModel(group_id=group.id, user_id=ids["auditor"]))
    session.flush()
    assert api.get_pending_tasks(
        session, tenant_id=tenant.id, user_id=ids["auditor"]
    ) == [item]


def test_legacy_lane_group_membership_needs_tenant_row(session) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    tenant.directory_managed_lanes = True
    # An unqualified legacy group can be shared by tenants; membership gained
    # through another tenant must not reach this tenant's task.
    legacy = find_or_create_group(session, identifier="finance", name="finance")
    item.lane_assignment_id = legacy.id
    for name in ("asha", "auditor"):
        session.add(UserGroupAssignmentModel(group_id=legacy.id, user_id=ids[name]))
    session.get(
        WorkItemUserModel, (item.id, ids["asha"])
    ).added_by = WorkItemUserAddedBy.lane_assignment
    session.flush()
    assert (
        api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["auditor"])
        == []
    )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ClaimTaskCommand(tenant.id, item.id, ids["auditor"])
        )
    assert api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["asha"]) == [
        item
    ]


def test_directory_lane_without_members_keeps_direct_candidates(session) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    tenant.directory_managed_lanes = True
    empty = find_or_create_group(session, identifier="tenant-a:empty", name="Empty")
    item.lane_assignment_id = empty.id
    session.flush()
    assert api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["asha"]) == [
        item
    ]
    api.execute_command(session, api.ClaimTaskCommand(tenant.id, item.id, ids["asha"]))
    assert item.actual_owner_id == ids["asha"]
    # Once the lane has a current member, direct candidates no longer count.
    session.add(UserGroupAssignmentModel(group_id=empty.id, user_id=ids["auditor"]))
    session.flush()
    assert (
        api.get_pending_tasks(session, tenant_id=tenant.id, user_id=ids["ravi"]) == []
    )
    assert api.get_pending_tasks(
        session, tenant_id=tenant.id, user_id=ids["auditor"]
    ) == [item]


def test_new_reassign_permissions_and_explicit_owner(session) -> None:
    tenant, _, _, item, ids = _seed_assignment_queue(session)
    tenant.directory_managed_lanes = True
    for user, command in (
        ("asha", api.TASK_REASSIGN_COMMAND),
        ("asha", api.TASK_GROUP_REASSIGN_COMMAND),
        ("tenant_admin", api.TASK_ANY_REASSIGN_COMMAND),
    ):
        grant_permission_to_user(
            session,
            user_id=ids[user],
            permission="execute",
            command=command,
            resource_type="tenant",
            resource_id=tenant.id,
        )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session,
            api.ReassignTaskCommand(tenant.id, item.id, ids["asha"], ids["auditor"]),
        )
    api.execute_command(
        session, api.ReassignTaskCommand(tenant.id, item.id, ids["asha"], ids["ravi"])
    )
    assert not item.owner_assigned_outside_lane
    api.execute_command(
        session,
        api.ReassignTaskCommand(
            tenant.id, item.id, ids["tenant_admin"], ids["auditor"]
        ),
    )
    assert item.owner_assigned_outside_lane
    assert api.get_pending_tasks(
        session, tenant_id=tenant.id, user_id=ids["auditor"]
    ) == [item]
    assert not api.execute_command(
        session,
        api.ReconcileTaskOwnerCommand(
            tenant.id, item.id, ids["auditor"], item.claimed_at, "owner_not_in_group"
        ),
    )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.TakeOverTaskCommand(tenant.id, item.id, ids["tenant_admin"])
        )
    assert api.execute_command(
        session,
        api.ReconcileTaskOwnerCommand(
            tenant.id, item.id, ids["auditor"], item.claimed_at, "owner_inactive"
        ),
    )
    assert not item.owner_assigned_outside_lane


def test_override_holder_returns_another_users_claim_to_queue(session) -> None:
    tenant, group, instance, item, ids = _seed_assignment_queue(session)
    grant_permission_to_user(
        session,
        user_id=ids["ravi"],
        permission="execute",
        command=api.TASK_GROUP_REASSIGN_COMMAND,
        resource_type="tenant",
        resource_id=tenant.id,
    )
    api.execute_command(session, api.ClaimTaskCommand(tenant.id, item.id, ids["asha"]))
    # Neither a fellow candidate nor a delegated reassigner may release it.
    for actor in ("ravi", "auditor"):
        with pytest.raises(api.AuthorizationError):
            api.execute_command(
                session, api.UnclaimTaskCommand(tenant.id, item.id, ids[actor])
            )
    assert item.actual_owner_id == ids["asha"]

    api.execute_command(
        session, api.UnclaimTaskCommand(tenant.id, item.id, ids["tenant_admin"])
    )

    assert item.actual_owner_id is item.claimed_at is None
    assert item.task_status == "READY"
    assert item.lane_assignment_id == group.id
    events = api.get_process_instance_events(
        session, tenant_id=tenant.id, process_instance_id=instance.id
    )
    assert [event.event_type for event in events] == ["task_claimed", "task_unclaimed"]
    assert events[-1].user_id == ids["tenant_admin"]
    assert events[-1].assignment == {
        "work_item_id": item.id,
        "from_user_id": ids["asha"],
        "to_user_id": None,
        "comment": None,
    }
