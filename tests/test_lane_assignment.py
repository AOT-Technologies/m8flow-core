#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import logging
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import event, select, text
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.group import GroupModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.user_group_assignment import UserGroupAssignmentModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.models.work_item_user import WorkItemUserAddedBy, WorkItemUserModel
from m8flow_core.services import tasks as task_services
from m8flow_core.services.authorization import ROLE_ADMIN, ROLE_USER, ensure_v1_role
from m8flow_core.services.lane_assignment import (
    LaneGroupScope,
    lane_group_identifier,
    lane_group_names,
)

TENANT_A = "tenant-lanes-a"
TENANT_B = "tenant-lanes-b"
NO_LANE = None
UNNAMED_LANE = ""
_TIMESTAMP = datetime.fromtimestamp(10, UTC)


def _bpmn(
    lane: str | None,
    *,
    process_id: str = "Process_lanes",
    script: str | None = None,
    later_script: str | None = None,
    extra_lanes: tuple[str, ...] = (),
) -> str:
    """Build start -> [scripts] -> user task -> end, with the task in ``lane``.

    ``lane=None`` puts the task outside any lane; ``lane=""`` puts it in a
    lane element without a ``name`` attribute.
    """
    script_xml = ""
    first_target = "Task_work"
    later_target = "Task_work" if later_script is None else "Task_later"
    incoming = "Flow_script" if script is not None else "Flow_start"
    if script is not None:
        first_target = "Task_script"
        script_xml = f"""
    <bpmn:scriptTask id="Task_script" name="Script">
      <bpmn:incoming>Flow_start</bpmn:incoming>
      <bpmn:outgoing>Flow_script</bpmn:outgoing>
      <bpmn:script>{script}</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:sequenceFlow id="Flow_script"
      sourceRef="Task_script" targetRef="{later_target}" />"""
    if later_script is not None:
        incoming = "Flow_later"
        script_xml += f"""
    <bpmn:scriptTask id="Task_later" name="Later script">
      <bpmn:incoming>Flow_script</bpmn:incoming>
      <bpmn:outgoing>Flow_later</bpmn:outgoing>
      <bpmn:script>{later_script}</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:sequenceFlow id="Flow_later"
      sourceRef="Task_later" targetRef="Task_work" />"""
    lane_xml = ""
    lane_elements: list[str] = []
    if lane is not None:
        name_attr = f' name="{lane}"' if lane else ""
        lane_elements.append(
            f'<bpmn:lane id="Lane_task"{name_attr}>'
            "<bpmn:flowNodeRef>Task_work</bpmn:flowNodeRef></bpmn:lane>"
        )
    for index, extra in enumerate(extra_lanes):
        lane_elements.append(f'<bpmn:lane id="Lane_extra_{index}" name="{extra}" />')
    if lane_elements:
        lane_xml = (
            '<bpmn:laneSet id="LaneSet_1">' + "".join(lane_elements) + "</bpmn:laneSet>"
        )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_lanes" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:collaboration id="Collaboration_1">
    <bpmn:participant id="Participant_1" processRef="{process_id}" />
  </bpmn:collaboration>
  <bpmn:process id="{process_id}" isExecutable="true">
    {lane_xml}
    <bpmn:startEvent id="StartEvent_1">
      <bpmn:outgoing>Flow_start</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="Flow_start"
      sourceRef="StartEvent_1" targetRef="{first_target}" />
    {script_xml}
    <bpmn:userTask id="Task_work" name="Work">
      <bpmn:incoming>{incoming}</bpmn:incoming>
      <bpmn:outgoing>Flow_end</bpmn:outgoing>
    </bpmn:userTask>
    <bpmn:sequenceFlow id="Flow_end" sourceRef="Task_work" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1">
      <bpmn:incoming>Flow_end</bpmn:incoming>
    </bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>
"""


def _chain(*nodes: tuple[str, str], loop: bool = False) -> str:
    """Build a process that runs ``(kind, value)`` nodes in order.

    A ``script`` node runs ``value``; a ``user`` node is a user task in the lane
    ``value``. ``loop`` puts the chain in a multi-instance subprocess.
    """
    lanes = body = ""
    ids = ["ChainStart", *(f"Node_{i}" for i in range(len(nodes))), "ChainEnd"]
    for index, (kind, value) in enumerate(nodes, start=1):
        content = f"<bpmn:script>{value}</bpmn:script>" if kind == "script" else ""
        body += (
            f'<bpmn:{kind}Task id="{ids[index]}" name="{ids[index]}">'
            f"<bpmn:incoming>Flow_{index}</bpmn:incoming>"
            f"<bpmn:outgoing>Flow_{index + 1}</bpmn:outgoing>{content}"
            f"</bpmn:{kind}Task>"
        )
        if kind == "user":
            lanes += (
                f'<bpmn:lane id="Lane_{index}" name="{value}">'
                f"<bpmn:flowNodeRef>{ids[index]}</bpmn:flowNodeRef></bpmn:lane>"
            )
    for index in range(1, len(ids)):
        body += (
            f'<bpmn:sequenceFlow id="Flow_{index}" '
            f'sourceRef="{ids[index - 1]}" targetRef="{ids[index]}" />'
        )
    body = (
        '<bpmn:startEvent id="ChainStart"><bpmn:outgoing>Flow_1</bpmn:outgoing>'
        f"</bpmn:startEvent>{body}"
        f'<bpmn:endEvent id="ChainEnd"><bpmn:incoming>Flow_{len(ids) - 1}'
        "</bpmn:incoming></bpmn:endEvent>"
    )
    if loop:
        body = f"""
    <bpmn:startEvent id="LoopStart"><bpmn:outgoing>In</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="In" sourceRef="LoopStart" targetRef="Loop" />
    <bpmn:subProcess id="Loop" name="Loop">
      <bpmn:incoming>In</bpmn:incoming><bpmn:outgoing>Out</bpmn:outgoing>
      <bpmn:multiInstanceLoopCharacteristics isSequential="true">
        <bpmn:loopCardinality>2</bpmn:loopCardinality>
      </bpmn:multiInstanceLoopCharacteristics>
      {body}
    </bpmn:subProcess>
    <bpmn:sequenceFlow id="Out" sourceRef="Loop" targetRef="LoopEnd" />
    <bpmn:endEvent id="LoopEnd"><bpmn:incoming>Out</bpmn:incoming></bpmn:endEvent>"""
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_chain" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:collaboration id="Collaboration_1">
    <bpmn:participant id="Participant_1" processRef="Process_chain" />
  </bpmn:collaboration>
  <bpmn:process id="Process_chain" isExecutable="true">
    <bpmn:laneSet id="LaneSet_1">{lanes}</bpmn:laneSet>
    {body}
  </bpmn:process>
</bpmn:definitions>
"""


def _tenant(session: Session, tenant_id: str) -> M8flowTenantModel:
    tenant = session.get(M8flowTenantModel, tenant_id)
    if tenant is None:
        tenant = M8flowTenantModel(id=tenant_id, name=tenant_id, slug=tenant_id)
        session.add(tenant)
        session.flush()
    return tenant


def _user(
    session: Session,
    username: str,
    *,
    tenant_id: str = TENANT_A,
    email: str | None = None,
    admin: bool = False,
) -> UserModel:
    _tenant(session, tenant_id)
    user = UserModel(
        username=username,
        email=email,
        service=f"http://localhost:7002/realms/{tenant_id}",
        service_id=f"{username}-{tenant_id}",
        created_at=_TIMESTAMP,
        updated_at=_TIMESTAMP,
    )
    session.add(user)
    session.flush()
    if admin:
        ensure_v1_role(
            session, tenant_id=tenant_id, role_name=ROLE_ADMIN, user_ids=[user.id]
        )
    return user


def _lane_group(session: Session, lane: str, tenant_id: str = TENANT_A) -> GroupModel:
    group_id = api.resolve_lane_assignment_id(lane, tenant_id)
    group = session.get(GroupModel, group_id)
    if group is None:
        identifier = lane_group_identifier(lane, tenant_id)
        group = GroupModel(id=group_id, name=identifier, identifier=identifier)
        session.add(group)
        session.flush()
    return group


def _join(session: Session, group: GroupModel, *users: UserModel) -> None:
    for user in users:
        session.add(UserGroupAssignmentModel(user_id=user.id, group_id=group.id))
    session.flush()


def _leave(session: Session, group: GroupModel, user: UserModel) -> None:
    assignment = session.scalars(
        select(UserGroupAssignmentModel).where(
            UserGroupAssignmentModel.group_id == group.id,
            UserGroupAssignmentModel.user_id == user.id,
        )
    ).one()
    session.delete(assignment)
    session.flush()


def _group_member_ids(
    session: Session, lane: str, tenant_id: str = TENANT_A
) -> set[int]:
    return set(
        session.scalars(
            select(UserGroupAssignmentModel.user_id).where(
                UserGroupAssignmentModel.group_id
                == api.resolve_lane_assignment_id(lane, tenant_id)
            )
        )
    )


def _import(
    session: Session,
    importer: UserModel,
    bpmn_xml: str,
    *,
    properties_json: dict[str, object] | None,
    tenant_id: str = TENANT_A,
    bpmn_identifier: str = "lane-assignment",
) -> BpmnProcessDefinitionModel:
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_identifier=bpmn_identifier,
            user_id=importer.id,
            source_bpmn_xml=bpmn_xml,
            properties_json=properties_json,
            created_at=_TIMESTAMP,
            updated_at=_TIMESTAMP,
        ),
    )
    assert isinstance(definition, BpmnProcessDefinitionModel)
    return definition


def _start(
    session: Session,
    definition: BpmnProcessDefinitionModel,
    initiator: UserModel,
    *,
    tenant_id: str = TENANT_A,
) -> WorkItemModel:
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=initiator.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    work_items = [item for item in process_instance.work_items if not item.completed]
    assert len(work_items) == 1
    return work_items[0]


def _owners(session: Session, work_item: WorkItemModel) -> set[tuple[str, str | None]]:
    rows = session.execute(
        select(UserModel.username, WorkItemUserModel.added_by)
        .join(UserModel, UserModel.id == WorkItemUserModel.user_id)
        .where(WorkItemUserModel.work_item_id == work_item.id)
    ).all()
    return {(username, added_by) for username, added_by in rows}


def _run(
    session: Session,
    bpmn_xml: str,
    properties_json: dict[str, object] | None,
    initiator: UserModel,
) -> WorkItemModel:
    definition = _import(session, initiator, bpmn_xml, properties_json=properties_json)
    return _start(session, definition, initiator)


# -- Scenarios 1 and 2: no lane, unnamed lane ---------------------------------


@pytest.mark.parametrize("lane", [NO_LANE, UNNAMED_LANE, "   "])
def test_task_without_lane_name_goes_to_initiator(
    session: Session, lane: str | None
) -> None:
    alice = _user(session, "alice", admin=True)

    work_item = _run(session, _bpmn(lane), None, alice)

    assert _owners(session, work_item) == {("alice", "process_initiator")}
    assert work_item.lane_assignment_id is None


# -- Scenarios 3 to 5: initiator lanes ----------------------------------------


def test_initiator_lane_opt_in_ignores_lane_group(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bob = _user(session, "bob")
    carol = _user(session, "carol")
    _join(session, _lane_group(session, "Requester"), bob, carol)

    work_item = _run(
        session,
        _bpmn("Requester"),
        {"initiator_lanes": ["Requester"]},
        alice,
    )

    assert _owners(session, work_item) == {("alice", "process_initiator")}
    assert work_item.lane_assignment_id is None


def test_initiator_lane_matching_is_normalized(session: Session) -> None:
    alice = _user(session, "alice", admin=True)

    work_item = _run(
        session,
        _bpmn("REQUESTER"),
        {"initiator_lanes": [" requester ", "Requester"]},
        alice,
    )

    assert _owners(session, work_item) == {("alice", "process_initiator")}
    assert work_item.lane_assignment_id is None


def test_initiator_lane_ignores_lane_owners_from_task_data(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bob = _user(session, "bob")

    work_item = _run(
        session,
        _bpmn(
            "Requester",
            script='lane_owners = {"Requester": ["bob"]}',
        ),
        {"initiator_lanes": ["Requester"]},
        alice,
    )

    assert _owners(session, work_item) == {("alice", "process_initiator")}
    assert bob.id not in _group_member_ids(session, "Requester")


def test_lane_named_like_initiator_is_an_ordinary_lane(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bob = _user(session, "bob")
    _join(session, _lane_group(session, "Process Initiator"), bob)

    work_item = _run(session, _bpmn("Process Initiator"), None, alice)

    assert _owners(session, work_item) == {("bob", "lane_assignment")}
    assert work_item.lane_assignment_id == api.resolve_lane_assignment_id(
        "Process Initiator", TENANT_A
    )


def test_lane_named_like_initiator_with_empty_group_has_no_owners(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)

    work_item = _run(session, _bpmn("Process Initiator"), None, alice)

    assert _owners(session, work_item) == set()
    assert work_item.task_status == "READY"


# -- Scenarios 6 to 10: lane owners -------------------------------------------


@pytest.mark.parametrize("source", ["definition", "script"])
def test_lane_owners_get_only_the_task_they_are_named_for(
    session: Session, source: str
) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james")
    kim = _user(session, "kim")
    _join(session, _lane_group(session, "Finance"), kim)
    named = {"Finance": ["james"]}
    in_script = source == "script"

    first = _run(
        session,
        _bpmn("Finance", script=f"lane_owners = {named}" if in_script else None),
        None if in_script else {"lane_owners": named},
        alice,
    )
    later = _start(
        session,
        _import(
            session,
            alice,
            _bpmn("Finance", process_id="Process_later"),
            properties_json=None,
            bpmn_identifier="later",
        ),
        alice,
    )

    assert _owners(session, first) == {
        ("james", "lane_owner"),
        ("kim", "lane_assignment"),
    }
    assert _owners(session, later) == {("kim", "lane_assignment")}
    assert _group_member_ids(session, "Finance") == {kim.id}


def test_owner_key_case_is_normalized(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james")
    kim = _user(session, "kim")
    _join(session, _lane_group(session, "Finance"), kim)

    work_item = _run(
        session,
        _bpmn("Finance"),
        {"lane_owners": {"finance": ["james"]}},
        alice,
    )

    assert _owners(session, work_item) == {
        ("james", "lane_owner"),
        ("kim", "lane_assignment"),
    }


def test_duplicate_owner_identifiers_produce_one_row(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james", email="james@example.com")

    work_item = _run(
        session,
        _bpmn("Finance"),
        {
            "lane_owners": {
                "Finance": ["james", " james ", "james@example.com"],
                "FINANCE": ["james"],
            }
        },
        alice,
    )

    assert _owners(session, work_item) == {("james", "lane_owner")}


def test_owner_identifier_falls_back_to_username_before_at(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james")
    _user(session, "kim", email="kimberly@example.com")
    _user(session, "kimberly")

    work_item = _run(
        session,
        _bpmn("Finance"),
        {"lane_owners": {"Finance": [f"james@{TENANT_A}", "kimberly@example.com"]}},
        alice,
    )

    # ``kimberly@example.com`` matches kim's email, so the fallback to the
    # ``kimberly`` username is not used for it.
    assert _owners(session, work_item) == {
        ("james", "lane_owner"),
        ("kim", "lane_owner"),
    }


def test_unknown_and_foreign_owners_are_skipped_with_warning(
    session: Session, caplog: pytest.LogCaptureFixture
) -> None:
    alice = _user(session, "alice", admin=True)
    zed = _user(session, "zed", tenant_id=TENANT_B)

    with caplog.at_level(
        logging.WARNING, logger="m8flow_core.services.lane_assignment"
    ):
        work_item = _run(
            session,
            _bpmn("Finance"),
            {
                "lane_owners": {
                    "Finance": ["ghost", "zed", 7, ""],
                    "Broken": "not-a-list",
                    3: ["alice"],
                }
            },
            alice,
        )

    assert _owners(session, work_item) == set()
    assert work_item.task_status == "READY"
    assert zed.id not in _group_member_ids(session, "Finance")
    assert _group_member_ids(session, "Finance") == set()
    messages = [record.getMessage() for record in caplog.records]
    assert any("'ghost'" in message and "'finance'" in message for message in messages)
    assert any("'zed'" in message and "'finance'" in message for message in messages)


# -- Scenarios 11 and 12: tenant boundaries -----------------------------------


def test_legacy_unqualified_group_with_mixed_tenant_members_is_not_reused(
    session: Session, caplog: pytest.LogCaptureFixture
) -> None:
    alice = _user(session, "alice", admin=True)
    anna = _user(session, "anna")
    bert = _user(session, "bert", tenant_id=TENANT_B)
    legacy = GroupModel(name="finance", identifier=" Finance ")
    session.add(legacy)
    session.flush()
    _join(session, legacy, anna, bert)

    with caplog.at_level(
        logging.WARNING, logger="m8flow_core.services.lane_assignment"
    ):
        work_item = _run(session, _bpmn("Finance"), None, alice)

    assert _owners(session, work_item) == set()
    assert work_item.lane_assignment_id == api.resolve_lane_assignment_id(
        "Finance", TENANT_A
    )
    assert legacy.identifier == " Finance "
    messages = [record.getMessage() for record in caplog.records]
    assert any(
        f"[{legacy.id}]" in message and "skipped" in message for message in messages
    )


@pytest.mark.parametrize("group_name", ["Approvers", "Finance", "Approvers, Finance"])
@pytest.mark.parametrize("has_exclusive_member", [False, True])
def test_legacy_comma_lane_group_cannot_leak_shared_user_across_tenants(
    session: Session, group_name: str, has_exclusive_member: bool
) -> None:
    alice = _user(session, "alice", admin=True)
    bea = _user(session, "bea", tenant_id=TENANT_B, admin=True)
    shared = _user(session, "shared", tenant_id=TENANT_B)
    shared.external_org_id = TENANT_A
    ensure_v1_role(
        session, tenant_id=TENANT_A, role_name=ROLE_USER, user_ids=[shared.id]
    )
    legacy = GroupModel(name=group_name, identifier=group_name)
    session.add(legacy)
    session.flush()
    _join(session, legacy, shared)
    if has_exclusive_member:
        _join(session, legacy, bea)

    lane = "Approvers, Finance"
    item_a = _run(session, _bpmn(lane), None, alice)
    assert _owners(session, item_a) == set()
    assert item_a.lane_assignment_id == api.resolve_lane_assignment_id(
        "Approvers", TENANT_A
    )

    # Previously persisted tasks can still reference an unqualified group.
    item_a.lane_assignment_id = legacy.id
    session.flush()
    assert (
        api.assign_pending_tasks_for_user(
            session, tenant_id=TENANT_A, user_id=shared.id
        )
        == []
    )
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ReassignTaskCommand(TENANT_A, item_a.id, alice.id, shared.id)
        )
    assert _owners(session, item_a) == set()
    assert item_a.actual_owner_id is None

    definition_b = _import(
        session,
        bea,
        _bpmn(lane),
        properties_json=None,
        tenant_id=TENANT_B,
    )
    item_b = _start(session, definition_b, bea, tenant_id=TENANT_B)
    expected = {("shared", "lane_assignment"), ("bea", "lane_assignment")}
    assert _owners(session, item_b) == (expected if has_exclusive_member else set())


def test_same_lane_in_two_tenants_uses_separate_groups(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bea = _user(session, "bea", tenant_id=TENANT_B, admin=True)
    _user(session, "anna")
    _user(session, "bert", tenant_id=TENANT_B)

    item_a = _run(
        session, _bpmn("Finance"), {"lane_owners": {"Finance": ["anna"]}}, alice
    )
    definition_b = _import(
        session,
        bea,
        _bpmn("Finance", process_id="Process_lanes_b"),
        properties_json={"lane_owners": {"Finance": ["bert", "anna"]}},
        tenant_id=TENANT_B,
    )
    item_b = _start(session, definition_b, bea, tenant_id=TENANT_B)

    assert item_a.lane_assignment_id != item_b.lane_assignment_id
    assert _owners(session, item_a) == {("anna", "lane_owner")}
    assert _owners(session, item_b) == {("bert", "lane_owner")}


# -- Scenario 13: run-time override -------------------------------------------


def test_script_lane_owners_replace_definition_lane_owners(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james")
    _user(session, "kim")
    finance = _lane_group(session, "Finance")

    work_item = _run(
        session,
        _bpmn("Finance", script='lane_owners = {"Finance": ["james"]}'),
        {"lane_owners": {"Finance": ["kim"]}},
        alice,
    )

    assert _owners(session, work_item) == {("james", "lane_owner")}
    assert _group_member_ids(session, "Finance") == set()
    assert finance.id == work_item.lane_assignment_id


@pytest.mark.parametrize(
    ("later_script", "expected"),
    [
        ("lane_owners = None", {("kim", "lane_owner")}),
        ("lane_owners = {}", set()),
        ('lane_owners = {"Other": ["james"]}', set()),
    ],
)
def test_later_script_resets_or_removes_named_owners(
    session: Session, later_script: str, expected: set[tuple[str, str]]
) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "james")
    _user(session, "kim")

    work_item = _run(
        session,
        _bpmn(
            "Finance",
            script='lane_owners = {"Finance": ["james"]}',
            later_script=later_script,
        ),
        {"lane_owners": {"Finance": ["kim"]}},
        alice,
    )

    assert _owners(session, work_item) == expected


# -- Submitted data cannot name task owners -----------------------------------

_REQUEST_THEN_APPROVE = (("user", "Requester"), ("user", "Approver"))
_REQUEST_OWNERS = {"Requester": ["requester"], "Approver": ["boss"]}
_SELF_APPROVAL = {"lane_owners": "{'Approver': ['requester']}"}


def _requester_and_boss(session: Session) -> tuple[UserModel, UserModel, UserModel]:
    alice = _user(session, "alice", admin=True)
    requester, boss = _user(session, "requester"), _user(session, "boss")
    ensure_v1_role(
        session,
        tenant_id=TENANT_A,
        role_name=ROLE_USER,
        user_ids=[requester.id, boss.id],
    )
    return alice, requester, boss


def _complete(
    session: Session,
    work_item: WorkItemModel,
    user: UserModel,
    payload: dict[str, str] | None = None,
) -> WorkItemModel:
    """Complete ``work_item`` and return the instance's next open work item."""
    for command in (
        api.ClaimTaskCommand(TENANT_A, work_item.id, user.id),
        api.CompleteTaskCommand(TENANT_A, work_item.id, user.id, task_payload=payload),
    ):
        api.execute_command(session, command)
    return session.scalars(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == work_item.process_instance_id,
            WorkItemModel.completed.is_(False),
        )
    ).one()


@pytest.mark.parametrize("source", ["form", "loop form", "start data", "metadata"])
def test_submitted_lane_owners_never_name_task_owners(
    session: Session, source: str
) -> None:
    alice, requester, _ = _requester_and_boss(session)
    definition = _import(
        session,
        alice,
        _chain(*_REQUEST_THEN_APPROVE, loop=source == "loop form"),
        properties_json={"lane_owners": _REQUEST_OWNERS},
    )
    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_A,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=alice.id,
            submission_metadata=_SELF_APPROVAL if source == "start data" else None,
        ),
    )
    request = next(item for item in instance.work_items if not item.completed)
    assert _owners(session, request) == {("requester", "lane_owner")}
    if source == "metadata":
        api.execute_command(
            session,
            api.UpsertProcessInstanceMetadataCommand(
                TENANT_A,
                instance.id,
                "lane_owners",
                _SELF_APPROVAL["lane_owners"],
                updated_at=_TIMESTAMP,
            ),
        )

    payload = _SELF_APPROVAL if source.endswith("form") else None
    approval = _complete(session, request, requester, payload)

    assert _owners(session, approval) == {("boss", "lane_owner")}
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ClaimTaskCommand(TENANT_A, approval.id, requester.id)
        )


def test_form_sending_back_script_lane_owners_keeps_the_scripts_in_charge(
    session: Session,
) -> None:
    alice, requester, boss = _requester_and_boss(session)
    _user(session, "kim")
    first = "{'Requester': ['requester'], 'Approver': ['kim']}"
    request = _run(
        session,
        _chain(
            ("script", f"lane_owners = {first}"),
            ("user", "Requester"),
            ("script", 'lane_owners = {"Approver": ["boss"], "Audit": [auditor]}'),
            ("user", "Approver"),
            ("user", "Audit"),
        ),
        None,
        alice,
    )

    approval = _complete(
        session, request, requester, {"lane_owners": first, "auditor": "kim"}
    )
    assert _owners(session, approval) == {("boss", "lane_owner")}

    audit = _complete(session, approval, boss, {"note": "ok"})
    assert _owners(session, audit) == {("kim", "lane_owner")}


# -- Scenarios 14 and 15: import validation -----------------------------------


def test_initiator_lane_conflicting_with_lane_owners_is_rejected(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "x")

    with pytest.raises(api.ValidationError, match="Manager"):
        _import(
            session,
            alice,
            _bpmn("Manager"),
            properties_json={
                "initiator_lanes": ["Manager"],
                "lane_owners": {"manager": ["x"]},
            },
        )

    assert session.scalars(select(BpmnProcessDefinitionModel)).all() == []
    assert (
        session.get(GroupModel, api.resolve_lane_assignment_id("Manager", TENANT_A))
        is None
    )


@pytest.mark.parametrize(
    ("initiator_lanes", "message"),
    [
        ("Requester", "must be a list"),
        ([""], "non-empty strings"),
        (["  "], "non-empty strings"),
        ([42], "non-empty strings"),
        (["Requestor"], "Requestor"),
    ],
)
def test_invalid_initiator_lanes_are_rejected(
    session: Session, initiator_lanes: object, message: str
) -> None:
    alice = _user(session, "alice", admin=True)

    with pytest.raises(api.ValidationError, match=message):
        _import(
            session,
            alice,
            _bpmn("Requester", extra_lanes=("Manager",)),
            properties_json={"initiator_lanes": initiator_lanes},
        )

    assert session.scalars(select(BpmnProcessDefinitionModel)).all() == []


def test_initiator_lanes_may_name_a_lane_without_tasks(session: Session) -> None:
    alice = _user(session, "alice", admin=True)

    definition = _import(
        session,
        alice,
        _bpmn("Requester", extra_lanes=("Manager",)),
        properties_json={"initiator_lanes": ["manager"], "initiator_lanes_x": 1},
    )

    assert definition.properties_json["initiator_lanes"] == ["manager"]


def test_reimport_without_properties_validates_stored_properties(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    bpmn_xml = _bpmn("Requester")
    definition = _import(
        session, alice, bpmn_xml, properties_json={"initiator_lanes": ["Requester"]}
    )

    reimported = _import(session, alice, bpmn_xml, properties_json=None)

    assert reimported.id == definition.id
    assert reimported.properties_json["initiator_lanes"] == ["Requester"]

    with pytest.raises(api.ValidationError, match="Requester"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_A,
                bpmn_identifier="lane-assignment",
                user_id=alice.id,
                source_bpmn_xml=_bpmn("Approver"),
                process_xml_digest=definition.process_xml_digest,
            ),
        )


# -- Scenario 16: assign_pending_tasks_for_user -------------------------------


def test_assign_pending_tasks_for_user_fills_empty_lane(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    bert = _user(session, "bert", tenant_id=TENANT_B)
    work_item = _run(session, _bpmn("Finance"), None, alice)
    initiator_item = _run(
        session,
        _bpmn("Requester", process_id="Process_initiator_lane"),
        {"initiator_lanes": ["Requester"]},
        alice,
    )
    assert _owners(session, work_item) == set()

    _join(session, _lane_group(session, "Finance"), kim)
    assigned = api.assign_pending_tasks_for_user(
        session, tenant_id=TENANT_A, user_id=kim.id
    )

    assert [item.id for item in assigned] == [work_item.id]
    assert _owners(session, work_item) == {("kim", "lane_assignment")}
    assert _owners(session, initiator_item) == {("alice", "process_initiator")}
    assert work_item.task_status == "READY"
    assert work_item.actual_owner_id is None
    assert (
        api.assign_pending_tasks_for_user(session, tenant_id=TENANT_A, user_id=kim.id)
        == []
    )
    with pytest.raises(api.AuthorizationError):
        api.assign_pending_tasks_for_user(session, tenant_id=TENANT_A, user_id=bert.id)
    with pytest.raises(api.NotFoundError):
        api.assign_pending_tasks_for_user(session, tenant_id=TENANT_A, user_id=99999)


# -- Lanes that list several groups --------------------------------------------


@pytest.mark.parametrize(
    ("lane", "expected"),
    [
        ("approvers", ["approvers"]),
        ("approvers, finance", ["approvers", "finance"]),
        (" approvers ,finance,, approvers ", ["approvers", "finance"]),
        (",", []),
    ],
)
def test_lane_group_names_splits_on_commas(lane: str, expected: list[str]) -> None:
    assert lane_group_names(lane) == expected


@pytest.mark.parametrize("lane", ["Approvers, Finance", " approvers ,FINANCE,"])
def test_lane_listing_several_groups_assigns_members_of_each(
    session: Session, lane: str
) -> None:
    alice = _user(session, "alice", admin=True)
    ann = _user(session, "ann")
    fred = _user(session, "fred")
    _user(session, "olga")
    approvers = _lane_group(session, "Approvers")
    _join(session, approvers, ann)
    _join(session, _lane_group(session, "Finance"), fred)

    work_item = _run(session, _bpmn(lane), None, alice)

    assert _owners(session, work_item) == {
        ("ann", "lane_assignment"),
        ("fred", "lane_assignment"),
    }
    assert work_item.lane_assignment_id == approvers.id
    assert (
        session.get(GroupModel, api.resolve_lane_assignment_id(lane, TENANT_A)) is None
    )


def test_named_comma_lane_owner_owns_only_this_task(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    owner = _user(session, "owner", admin=True)
    other = _user(session, "other", admin=True)
    lane = "Approvers, Finance"
    item = _run(
        session,
        _bpmn(lane, script='lane_owners = {"Approvers, Finance": ["other"]}'),
        {"lane_owners": {lane: ["owner"]}},
        alice,
    )

    # The script's mapping replaces the definition's, and no one joins a group.
    assert _owners(session, item) == {("other", "lane_owner")}
    for group in (lane, "Approvers", "Finance"):
        assert _group_member_ids(session, group) == set()
    assert item.lane_assignment_id == api.resolve_lane_assignment_id(
        "Approvers", TENANT_A
    )

    # Reassigning to the named owner needs no cross-group grant; to the
    # definition's owner, who is no longer named, it does.
    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ReassignTaskCommand(TENANT_A, item.id, alice.id, owner.id)
        )
    api.execute_command(
        session, api.ReassignTaskCommand(TENANT_A, item.id, alice.id, other.id)
    )
    assert item.actual_owner_id == other.id


def test_existing_whole_comma_group_members_are_assigned(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    _join(session, _lane_group(session, "Legal, Risk"), kim)

    item = _run(session, _bpmn("Legal, Risk"), None, alice)

    assert _owners(session, item) == {("kim", "lane_assignment")}
    assert item.lane_assignment_id == api.resolve_lane_assignment_id("Legal", TENANT_A)


@pytest.mark.parametrize("group_name", ["Approvers", "Finance", "Approvers, Finance"])
@pytest.mark.parametrize("runtime_lane", [False, True])
def test_late_joiner_of_any_listed_group_is_assigned(
    session: Session,
    group_name: str,
    runtime_lane: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    work_item = _run(session, _bpmn("Approvers, Finance"), None, alice)
    unrelated = _run(
        session, _bpmn("Legal", process_id="Process_unrelated"), None, alice
    )
    unrelated_comma = _run(
        session, _bpmn("Legal, Risk", process_id="Process_unrelated_comma"), None, alice
    )
    assert _owners(session, work_item) == set()
    if runtime_lane:
        task = work_item.task_model
        assert task is not None
        task.properties_json = {
            key: value for key, value in task.properties_json.items() if key != "lane"
        }
        task.runtime_info = {**(task.runtime_info or {}), "lane": "Approvers, Finance"}
        session.flush()

    _join(session, _lane_group(session, group_name), kim)
    checked_items: list[int] = []
    original_lane_group_ids = task_services._lane_group_ids

    def record_group_lookup(
        session: Session,
        item: WorkItemModel,
        groups_by_lane: dict[str, set[int]] | None = None,
        scope: LaneGroupScope | None = None,
    ) -> set[int]:
        checked_items.append(item.id)
        return original_lane_group_ids(session, item, groups_by_lane, scope)

    monkeypatch.setattr(task_services, "_lane_group_ids", record_group_lookup)
    assigned = api.assign_pending_tasks_for_user(
        session, tenant_id=TENANT_A, user_id=kim.id
    )

    assert [item.id for item in assigned] == [work_item.id]
    assert _owners(session, work_item) == {("kim", "lane_assignment")}
    assert _owners(session, unrelated) == set()
    assert _owners(session, unrelated_comma) == set()
    assert unrelated.id not in checked_items
    assert (
        api.assign_pending_tasks_for_user(session, tenant_id=TENANT_A, user_id=kim.id)
        == []
    )


def test_pending_assignment_reuses_group_lookups_for_identical_lanes(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    definition = _import(
        session, alice, _bpmn("Approvers, Finance"), properties_json=None
    )
    first_items = [_start(session, definition, alice) for _ in range(2)]
    finance = _lane_group(session, "Finance")
    _join(session, finance, kim)

    def reconcile(items: list[WorkItemModel]) -> int:
        selects: list[str] = []

        def track_selects(conn, cursor, statement, parameters, context, many):
            if statement.lstrip().upper().startswith("SELECT"):
                selects.append(statement)

        connection = session.connection()
        event.listen(connection, "before_cursor_execute", track_selects)
        try:
            assigned = api.assign_pending_tasks_for_user(
                session, tenant_id=TENANT_A, user_id=kim.id
            )
        finally:
            event.remove(connection, "before_cursor_execute", track_selects)
        assert [item.id for item in assigned] == [item.id for item in items]
        return len(selects)

    first_count = reconcile(first_items)
    _leave(session, finance, kim)
    more_items = [_start(session, definition, alice) for _ in range(12)]
    _join(session, finance, kim)

    assert reconcile(more_items) == first_count


def test_reassign_within_any_listed_group_needs_no_cross_group_grant(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    fred = _user(session, "fred")
    olga = _user(session, "olga")
    ensure_v1_role(
        session, tenant_id=TENANT_A, role_name=ROLE_USER, user_ids=[fred.id, olga.id]
    )
    _join(session, _lane_group(session, "Finance"), fred)
    work_item = _run(session, _bpmn("Approvers, Finance"), None, alice)

    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session,
            api.ReassignTaskCommand(TENANT_A, work_item.id, alice.id, olga.id),
        )
    api.execute_command(
        session, api.ReassignTaskCommand(TENANT_A, work_item.id, alice.id, fred.id)
    )
    assert work_item.actual_owner_id == fred.id


# -- Users and legacy names in lane names ---------------------------------------


def test_lane_name_can_list_a_user(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    ann = _user(session, "ann")
    bob = _user(session, "bob")
    olga = _user(session, "olga")
    ensure_v1_role(
        session, tenant_id=TENANT_A, role_name=ROLE_USER, user_ids=[bob.id, olga.id]
    )
    approvers = _lane_group(session, "Approvers")
    _join(session, approvers, ann)

    item = _run(session, _bpmn("Approvers, bob"), None, alice)

    assert _owners(session, item) == {
        ("ann", "lane_assignment"),
        ("bob", "lane_owner"),
    }
    assert item.lane_assignment_id == approvers.id
    assert (
        session.get(GroupModel, api.resolve_lane_assignment_id("bob", TENANT_A)) is None
    )
    # Like lane_owners, a user named in the lane joins no group.
    assert _group_member_ids(session, "Approvers, bob") == set()
    assert _group_member_ids(session, "Approvers") == {ann.id}

    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session, api.ReassignTaskCommand(TENANT_A, item.id, alice.id, olga.id)
        )
    api.execute_command(
        session, api.ReassignTaskCommand(TENANT_A, item.id, alice.id, bob.id)
    )
    assert item.actual_owner_id == bob.id


def test_single_lane_naming_a_user_assigns_that_user(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "bob", email="bob@example.com")
    # An empty group left by an earlier run does not hide the user.
    _lane_group(session, "bob@example.com")

    definition = _import(session, alice, _bpmn("bob@example.com"), properties_json=None)
    first = _start(session, definition, alice)
    second = _start(session, definition, alice)

    assert {name for name, _ in _owners(session, first)} == {"bob"}
    assert {name for name, _ in _owners(session, second)} == {"bob"}


def test_group_with_members_wins_over_user_with_the_same_name(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    _user(session, "finance")
    fred = _user(session, "fred")
    _join(session, _lane_group(session, "Finance"), fred)

    item = _run(session, _bpmn("Approvers, Finance"), None, alice)

    assert _owners(session, item) == {("fred", "lane_assignment")}


def test_lane_name_matching_no_group_or_user_is_logged(
    session: Session, caplog: pytest.LogCaptureFixture
) -> None:
    alice = _user(session, "alice", admin=True)
    ann = _user(session, "ann")
    _join(session, _lane_group(session, "Approvers"), ann)

    with caplog.at_level(
        logging.WARNING, logger="m8flow_core.services.lane_assignment"
    ):
        item = _run(session, _bpmn("Approvers, ghost"), None, alice)

    assert _owners(session, item) == {("ann", "lane_assignment")}
    messages = [record.getMessage() for record in caplog.records]
    assert any("'ghost'" in message and "no group" in message for message in messages)
    assert not any("'Approvers'" in message for message in messages)


def test_colon_lane_name_reuses_its_legacy_group(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bill = _user(session, "bill")
    legacy = GroupModel(name="Billing: West", identifier="Billing: West")
    session.add(legacy)
    session.flush()
    _join(session, legacy, bill)

    item = _run(session, _bpmn("Billing: West"), None, alice)

    assert _owners(session, item) == {("bill", "lane_assignment")}
    assert item.lane_assignment_id == legacy.id


def test_tenant_qualified_group_of_another_tenant_is_not_reused(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    bert = _user(session, "bert", tenant_id=TENANT_B)
    other = _lane_group(session, "Finance", TENANT_B)
    _join(session, other, bert)

    item = _run(session, _bpmn(f"{TENANT_B}:Finance"), None, alice)

    assert _owners(session, item) == set()
    assert item.lane_assignment_id != other.id


def test_legacy_group_checks_use_a_fixed_number_of_queries(session: Session) -> None:
    _user(session, "alice", admin=True)
    kim = _user(session, "kim")

    def count_selects() -> int:
        selects: list[str] = []

        def track(conn, cursor, statement, parameters, context, many):
            if statement.lstrip().upper().startswith("SELECT"):
                selects.append(statement)

        connection = session.connection()
        event.listen(connection, "before_cursor_execute", track)
        try:
            api.assign_pending_tasks_for_user(
                session, tenant_id=TENANT_A, user_id=kim.id
            )
        finally:
            event.remove(connection, "before_cursor_execute", track)
        return len(selects)

    def add_legacy_group(name: str) -> None:
        group = GroupModel(name=name, identifier=name)
        session.add(group)
        session.flush()
        _join(session, group, kim)

    add_legacy_group("Legacy 0")
    one_group = count_selects()
    for index in range(1, 4):
        add_legacy_group(f"Legacy {index}")

    assert count_selects() == one_group


def test_sample_multi_group_lanes_workflow(
    session: Session, caplog: pytest.LogCaptureFixture
) -> None:
    alice = _user(session, "alice", admin=True)
    ann = _user(session, "ann")
    fred = _user(session, "fred")
    _user(session, "bob")
    lena = _user(session, "lena")
    leo = _user(session, "leo")
    bill = _user(session, "bill")
    _join(session, _lane_group(session, "Approvers"), ann)
    _join(session, _lane_group(session, "Finance"), fred)
    _join(session, _lane_group(session, "Legal, Risk"), lena)
    _join(session, _lane_group(session, "Legal"), leo)
    billing = GroupModel(name="Billing: West", identifier="Billing: West")
    session.add(billing)
    session.flush()
    _join(session, billing, bill)
    source = (Path(__file__).parent / "fixtures" / "multi_group_lanes.bpmn").read_text(
        encoding="utf-8"
    )
    definition = _import(
        session,
        alice,
        source,
        properties_json=None,
        bpmn_identifier="multi_group_lanes",
    )

    with caplog.at_level(
        logging.WARNING, logger="m8flow_core.services.lane_assignment"
    ):
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT_A,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=alice.id,
                started_at=datetime.fromtimestamp(20, UTC),
            ),
        )

    owners = {
        item.lane_name: _owners(session, item)
        for item in process_instance.work_items
        if not item.completed
    }
    assert owners == {
        "Approvers, Finance": {
            ("ann", "lane_assignment"),
            ("fred", "lane_assignment"),
        },
        "Approvers, bob": {("ann", "lane_assignment"), ("bob", "lane_owner")},
        "Legal, Risk": {("leo", "lane_assignment"), ("lena", "lane_assignment")},
        "Billing: West": {("bill", "lane_assignment")},
        "Approvers, ghost": {("ann", "lane_assignment")},
    }
    messages = [record.getMessage() for record in caplog.records]
    assert any("'ghost'" in message for message in messages)


# -- Scenario 17: re-materialization ------------------------------------------


@pytest.mark.parametrize("path", ["suspend-resume", "error-retry"])
def test_rematerialization_keeps_existing_owners(session: Session, path: str) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    lee = _user(session, "lee")
    finance = _lane_group(session, "Finance")
    _join(session, finance, kim)
    work_item = _run(session, _bpmn("Finance"), None, alice)
    process_instance_id = work_item.process_instance_id
    assert _owners(session, work_item) == {("kim", "lane_assignment")}

    _leave(session, finance, kim)
    _join(session, finance, lee)
    if path == "suspend-resume":
        first: object = api.SuspendProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=process_instance_id,
            user_id=alice.id,
        )
        second: object = api.ResumeProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=process_instance_id,
            user_id=alice.id,
        )
    else:
        first = api.ErrorProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=process_instance_id,
            user_id=alice.id,
        )
        second = api.RetryProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=process_instance_id,
            user_id=alice.id,
        )
    api.execute_command(session, first)
    api.execute_command(session, second)

    open_items = session.scalars(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == process_instance_id,
            WorkItemModel.completed.is_(False),
        )
    ).all()
    assert [item.id for item in open_items] == [work_item.id]
    assert _owners(session, work_item) == {
        ("kim", "lane_assignment"),
        ("lee", "lane_assignment"),
    }


def test_rematerialization_is_idempotent(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    kim = _user(session, "kim")
    _join(session, _lane_group(session, "Finance"), kim)
    work_item = _run(session, _bpmn("Finance"), None, alice)
    count_before = len(session.scalars(select(WorkItemUserModel)).all())

    for command in (
        api.SuspendProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=work_item.process_instance_id,
            user_id=alice.id,
        ),
        api.ResumeProcessInstanceCommand(
            tenant_id=TENANT_A,
            process_instance_id=work_item.process_instance_id,
            user_id=alice.id,
        ),
    ):
        api.execute_command(session, command)

    assert len(session.scalars(select(WorkItemUserModel)).all()) == count_before


# -- Scenarios 18 and 19: added_by labels -------------------------------------


def test_legacy_added_by_labels_stay_readable_and_usable(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    legacy_labels = {"guest": None, "manual": None, None: None, "something-else": None}
    users = {
        label: _user(session, f"legacy-{label}", admin=True) for label in legacy_labels
    }
    work_items = []
    for index, (label, user) in enumerate(users.items()):
        item = _run(
            session,
            _bpmn("Finance", process_id=f"Process_legacy_{index}"),
            None,
            alice,
        )
        session.execute(
            text(
                "INSERT INTO work_item_user (m8f_tenant_id, work_item_id, user_id, "
                "added_by) VALUES (:tenant, :work_item, :user, :label)"
            ),
            {"tenant": TENANT_A, "work_item": item.id, "user": user.id, "label": label},
        )
        work_items.append((label, user, item))
    session.expire_all()

    for label, user, item in work_items:
        row = session.scalars(
            select(WorkItemUserModel).where(
                WorkItemUserModel.work_item_id == item.id,
                WorkItemUserModel.user_id == user.id,
            )
        ).one()
        assert row.added_by == label

        pending = api.execute_query(
            session, api.GetPendingTasksQuery(tenant_id=TENANT_A, user_id=user.id)
        )
        assert [pending_item.id for pending_item in pending] == [item.id]
        api.execute_command(
            session,
            api.ClaimTaskCommand(
                tenant_id=TENANT_A, work_item_id=item.id, user_id=user.id
            ),
        )
        api.execute_command(
            session,
            api.CompleteTaskCommand(
                tenant_id=TENANT_A, work_item_id=item.id, user_id=user.id
            ),
        )
        session.refresh(item)
        assert item.completed is True


@pytest.mark.parametrize("label", ["manual", "guest", "", "LANE_OWNER", 3])
def test_writing_unknown_added_by_raises(session: Session, label: object) -> None:
    with pytest.raises(api.ValidationError) as excinfo:
        WorkItemUserModel(
            m8f_tenant_id=TENANT_A, work_item_id=1, user_id=1, added_by=label
        )
    assert isinstance(excinfo.value, ValueError)


@pytest.mark.parametrize(
    "label",
    [
        None,
        "lane_owner",
        "lane_assignment",
        "process_initiator",
        WorkItemUserAddedBy.lane_owner,
    ],
)
def test_writing_known_added_by_succeeds(label: object) -> None:
    row = WorkItemUserModel(m8f_tenant_id=TENANT_A, work_item_id=1, user_id=1)
    row.added_by = label  # type: ignore[assignment]
    assert row.added_by == (None if label is None else str(label))


# -- Scenarios 20 and 22: public surface --------------------------------------


def test_claim_task_command_has_no_added_by() -> None:
    with pytest.raises(TypeError):
        api.ClaimTaskCommand(  # type: ignore[call-arg]
            tenant_id=TENANT_A, work_item_id=1, user_id=1, added_by="manual"
        )
    command = api.ClaimTaskCommand(tenant_id=TENANT_A, work_item_id=1, user_id=1)
    with pytest.raises(FrozenInstanceError):
        command.user_id = 2  # type: ignore[misc]


def test_claim_task_function_rejects_added_by(session: Session) -> None:
    with pytest.raises(TypeError):
        api.claim_task(  # type: ignore[call-arg]
            session, tenant_id=TENANT_A, work_item_id=1, user_id=1, added_by="manual"
        )


def test_work_item_user_added_by_has_three_members() -> None:
    assert sorted((member.name, member.value) for member in WorkItemUserAddedBy) == [
        ("lane_assignment", "lane_assignment"),
        ("lane_owner", "lane_owner"),
        ("process_initiator", "process_initiator"),
    ]


# -- Precedence ---------------------------------------------------------------


def test_initiator_in_normal_lane_is_labelled_like_anyone_else(
    session: Session,
) -> None:
    alice = _user(session, "alice", admin=True)
    james = _user(session, "james")
    _join(session, _lane_group(session, "Finance"), alice, james)

    work_item = _run(
        session,
        _bpmn("Finance"),
        {"lane_owners": {"Finance": ["james"]}},
        alice,
    )

    assert _owners(session, work_item) == {
        ("alice", "lane_assignment"),
        ("james", "lane_owner"),
    }


def test_missing_initiator_raises_not_found(session: Session) -> None:
    alice = _user(session, "alice", admin=True)
    bob = _user(session, "bob", admin=True)
    definition = _import(session, alice, _bpmn(NO_LANE), properties_json=None)
    first_item = _start(session, definition, bob)
    process_instance = first_item.process_instance
    session.execute(
        text("DELETE FROM work_item_user WHERE work_item_id = :id"),
        {"id": first_item.id},
    )
    session.flush()

    from m8flow_core.services.lane_assignment import assign_work_item_potential_owners

    # The user FK forbids persisting a dangling initiator, so point at a
    # missing user in memory only and restore it before the fixture commits.
    original_initiator_id = process_instance.process_initiator_id
    with session.no_autoflush:
        process_instance.process_initiator_id = 99999
        try:
            with pytest.raises(api.NotFoundError):
                assign_work_item_potential_owners(
                    session,
                    process_instance=process_instance,
                    work_item=first_item,
                    lane_name=None,
                    task_data=None,
                    definition_properties=None,
                )
        finally:
            process_instance.process_initiator_id = original_initiator_id
