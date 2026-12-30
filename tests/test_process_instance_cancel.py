#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Cancel a process instance: undo completed work, then end it as cancelled."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier, Event

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import (
    M8flowTenantModel,
    ProcessInstanceModel,
    SchedulerJobModel,
    TaskModel,
    UserModel,
    WorkItemModel,
)
from m8flow_core.models.task_search_variable import TaskSearchVariableModel
from m8flow_core.services import messages, scheduler_runtime, signals
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.scheduler_jobs import (
    build_scheduler_job_key,
    upsert_scheduler_job,
)
from test_signal_publication import deploy, seed_actor

FIXTURES = Path(__file__).parent / "fixtures" / "process_cancel"
TENANT = "bank"
CASE = {"case_id": "CASE-1001", "customer_name": "Priya Nair"}


def make_user(session: Session, tenant: str, name: str, *, admin: bool) -> int:
    now = datetime.now(UTC)
    user = UserModel(
        username=name, service=tenant, service_id=name, created_at=now, updated_at=now
    )
    session.add(user)
    session.flush()
    if admin:
        ensure_v1_role(
            session, tenant_id=tenant, role_name=ROLE_ADMIN, user_ids=[user.id]
        )
    return user.id


@pytest.fixture()
def operator(session: Session) -> int:
    session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
    session.flush()
    return make_user(session, TENANT, "operator", admin=True)


def start(session: Session, user_id: int, model: str, **case: str) -> int:
    return start_xml(
        session, user_id, model, (FIXTURES / f"{model}.bpmn").read_text(), **case
    )


def start_xml(
    session: Session, user_id: int, model: str, source: str, **case: str
) -> int:
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(TENANT, model, user_id, source),
    )
    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            TENANT, definition.id, user_id
        ),
    )
    finish(session, user_id, instance.id, "OpenCase", {**CASE, **case})
    return instance.id


def open_items(session: Session, instance_id: int) -> list:
    return [
        item
        for item in api.execute_query(session, api.GetPendingTasksQuery(TENANT))
        if item.process_instance_id == instance_id
    ]


def open_task_ids(session: Session, instance_id: int) -> list[str]:
    return sorted(item.task_name for item in open_items(session, instance_id))


def finish(
    session: Session,
    user_id: int,
    instance_id: int,
    task_name: str,
    payload: dict[str, str] | None = None,
) -> None:
    item = next(i for i in open_items(session, instance_id) if i.task_name == task_name)
    api.execute_command(session, api.ClaimTaskCommand(TENANT, item.id, user_id))
    api.execute_command(
        session, api.CompleteTaskCommand(TENANT, item.id, user_id, task_payload=payload)
    )


def cancel(session: Session, user_id: int, instance_id: int):
    return api.execute_command(
        session, api.CancelProcessInstanceCommand(TENANT, instance_id, user_id)
    )


def status(session: Session, instance_id: int) -> str:
    return api.execute_query(
        session, api.GetProcessInstanceQuery(TENANT, instance_id)
    ).status


def undo_order(session: Session, instance_id: int) -> list[str]:
    """Undone activities, in the order their handlers completed."""
    records = api.execute_query(
        session, api.GetProcessInstanceCompensationsQuery(TENANT, instance_id)
    )
    by_handler = {r.handler_task_guid: r.activity_id for r in records}
    events = api.execute_query(
        session, api.GetProcessInstanceEventsQuery(TENANT, instance_id)
    )
    return [
        by_handler[e.task_guid]
        for e in sorted(events, key=lambda e: e.id)
        if e.event_type == "compensation_completed"
    ]


def lifecycle_events(
    session: Session, instance_id: int
) -> list[tuple[str, int | None]]:
    events = api.execute_query(
        session, api.GetProcessInstanceEventsQuery(TENANT, instance_id)
    )
    return [
        (e.event_type, e.user_id)
        for e in sorted(events, key=lambda e: e.id)
        if e.event_type.startswith("process_instance_cancel")
    ]


def test_cancel_undoes_completed_work_newest_first(session, operator):
    instance_id = start(session, operator, "account-opening-cancel")
    assert open_task_ids(session, instance_id) == ["ComplianceReview"]

    instance = cancel(session, operator, instance_id)

    assert instance.status == "cancelled"
    assert instance.ended_at is not None
    assert undo_order(session, instance_id) == ["ReserveAccount", "CreateCustomer"]
    assert open_task_ids(session, instance_id) == []
    assert lifecycle_events(session, instance_id) == [
        ("process_instance_cancel_requested", operator),
        ("process_instance_cancelled", operator),
    ]


def test_cancel_without_undo_steps_ends_at_once(session, operator):
    instance_id = start(session, operator, "kyc-review-no-undo")

    instance = cancel(session, operator, instance_id)

    assert instance.status == "cancelled"
    assert open_task_ids(session, instance_id) == []
    assert lifecycle_events(session, instance_id) == [
        ("process_instance_cancel_requested", operator),
        ("process_instance_cancelled", operator),
    ]
    work_items = session.scalars(
        select(WorkItemModel).where(WorkItemModel.process_instance_id == instance_id)
    ).all()
    assert all(item.completed for item in work_items)
    # Open work is recorded as cancelled, as on the undo path, not as terminated.
    assert "CANCELLED" in {item.task_status for item in work_items}
    assert "TERMINATED" not in {item.task_status for item in work_items}
    task_states = set(
        session.scalars(
            select(TaskModel.state).where(TaskModel.process_instance_id == instance_id)
        )
    )
    assert "TERMINATED" not in task_states


def test_human_undo_step_keeps_instance_cancelling_until_done(session, operator):
    instance_id = start(session, operator, "card-issuance-human-undo")

    assert cancel(session, operator, instance_id).status == "cancelling"
    assert undo_order(session, instance_id) == ["ChargeFee"]
    assert open_task_ids(session, instance_id) == ["RecallCard"]
    # A second cancel changes nothing.
    assert cancel(session, operator, instance_id).status == "cancelling"

    finish(session, operator, instance_id, "RecallCard")

    assert status(session, instance_id) == "cancelled"
    assert undo_order(session, instance_id) == ["ChargeFee", "IssueCard"]
    assert open_task_ids(session, instance_id) == []


def test_cancel_while_a_thrown_undo_waits_for_a_person(session, operator):
    """The running undo goes on, then the rest is undone, each step once."""
    source = process_xml(
        undoable("A", "a = 1", '<userTask id="UndoA" isForCompensation="true"/>')
        + undoable("Z", "z = 1", undo_script("Z", "z = 0"))
        + '<intermediateThrowEvent id="ThrowA">'
        '<compensateEventDefinition activityRef="A"/></intermediateThrowEvent>'
        '<userTask id="Review"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "A"),
        ("A", "Z"),
        ("Z", "ThrowA"),
        ("ThrowA", "Review"),
        ("Review", "Closed"),
    )
    instance_id = start_xml(session, operator, "thrown-undo", source)
    [undo_a] = open_items(session, instance_id)
    assert undo_a.task_name == "UndoA"

    assert cancel(session, operator, instance_id).status == "cancelling"
    assert [item.id for item in open_items(session, instance_id)] == [undo_a.id]
    assert undo_order(session, instance_id) == []

    finish(session, operator, instance_id, "UndoA")

    assert status(session, instance_id) == "cancelled"
    assert undo_order(session, instance_id) == ["A", "Z"]
    assert open_task_ids(session, instance_id) == []
    attempts = {
        r.activity_id: r.attempts
        for r in api.execute_query(
            session, api.GetProcessInstanceCompensationsQuery(TENANT, instance_id)
        )
    }
    assert attempts == {"A": 1, "Z": 1}


def test_failed_undo_step_recovers_with_retry_and_ends_cancelled(engine):
    with Session(engine) as session:
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        instance_id = start(
            session, operator, "loan-disbursement-failing-undo", gateway_outage="yes"
        )
        session.commit()
        with pytest.raises(api.CompensationExecutionError) as failure:
            cancel(session, operator, instance_id)
        assert failure.value.compensation_recovery_flushed
        session.commit()

    with Session(engine) as session:
        assert status(session, instance_id) == "error"
        assert open_task_ids(session, instance_id) == []
        with pytest.raises(api.InvalidStateError):
            cancel(session, operator, instance_id)

        api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                TENANT, instance_id, operator, compensation_only=True
            ),
        )
        session.commit()

        assert status(session, instance_id) == "cancelled"
        assert open_task_ids(session, instance_id) == []
        assert undo_order(session, instance_id) == ["Disburse", "BookLoan"]
        attempts = {
            r.activity_id: r.attempts
            for r in api.execute_query(
                session, api.GetProcessInstanceCompensationsQuery(TENANT, instance_id)
            )
        }
        assert attempts == {"Disburse": 2, "BookLoan": 1}


def finished_work(session: Session, instance_id: int) -> tuple[dict, dict]:
    """When each finished task ended, and who claimed and completed each item."""
    session.expire_all()
    ended = {
        task.guid: task.ended_at
        for task in session.scalars(
            select(TaskModel).where(
                TaskModel.process_instance_id == instance_id,
                TaskModel.state == "COMPLETED",
            )
        )
    }
    owners = {
        item.id: (item.completed_by_user_id, item.actual_owner_id, item.claimed_at)
        for item in session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instance_id,
                WorkItemModel.task_status == "COMPLETED",
            )
        )
    }
    assert ended and owners
    return ended, owners


def assert_kept(before: tuple[dict, dict], after: tuple[dict, dict]) -> None:
    for old, new in zip(before, after, strict=True):
        assert {key: new.get(key) for key in old} == old


@pytest.mark.parametrize(
    ("model", "command"),
    [
        ("kyc-review-no-undo", "cancel"),
        ("loan-disbursement-failing-undo", "cancel"),
        ("kyc-review-no-undo", "terminate"),
    ],
)
def test_ending_an_instance_keeps_when_finished_tasks_ended(
    session, operator, model, command
):
    instance_id = start(session, operator, model, gateway_outage="no")
    before = finished_work(session, instance_id)
    later = datetime.now(UTC) + timedelta(hours=1)
    api.execute_command(
        session,
        api.CancelProcessInstanceCommand(TENANT, instance_id, operator, later)
        if command == "cancel"
        else api.TerminateProcessInstanceCommand(TENANT, instance_id, operator, later),
    )

    assert status(session, instance_id) in {"cancelled", "terminated"}
    assert_kept(before, finished_work(session, instance_id))


@pytest.mark.parametrize("compensation_only", [True, False])
def test_retrying_a_failed_cancel_keeps_finished_work(
    session, operator, compensation_only
):
    instance_id = start(
        session, operator, "loan-disbursement-failing-undo", gateway_outage="yes"
    )
    claimed = open_items(session, instance_id)[0].id
    api.execute_command(session, api.ClaimTaskCommand(TENANT, claimed, operator))
    before = finished_work(session, instance_id)
    with pytest.raises(api.CompensationExecutionError):
        cancel(session, operator, instance_id)

    api.execute_command(
        session,
        api.RetryProcessInstanceCommand(
            TENANT,
            instance_id,
            operator,
            datetime.now(UTC) + timedelta(hours=1),
            compensation_only=compensation_only,
        ),
    )

    assert status(session, instance_id) == "cancelled"
    assert_kept(before, finished_work(session, instance_id))
    # The task that was open keeps who had claimed it, as after a clean cancel.
    item = session.get(WorkItemModel, claimed)
    assert (item.task_status, item.actual_owner_id) == ("CANCELLED", operator)
    assert item.claimed_at is not None


def test_cancel_keeps_who_had_claimed_an_open_task(session, operator):
    manager = make_user(session, TENANT, "manager", admin=True)
    instance_id = start(session, operator, "kyc-review-no-undo")
    item = open_items(session, instance_id)[0]
    api.execute_command(session, api.ClaimTaskCommand(TENANT, item.id, operator))

    cancel(session, manager, instance_id)

    session.refresh(item)
    assert item.task_status == "CANCELLED"
    assert (item.actual_owner_id, item.completed_by_user_id) == (operator, None)
    assert {user for _, user in lifecycle_events(session, instance_id)} == {manager}


def test_cancel_closes_every_open_task_of_parallel_branches(session, operator):
    instance_id = start(session, operator, "mortgage-parallel-checks")
    assert open_task_ids(session, instance_id) == ["Underwriting", "Valuation"]

    assert cancel(session, operator, instance_id).status == "cancelled"

    assert open_task_ids(session, instance_id) == []
    assert sorted(undo_order(session, instance_id)) == ["LockRate", "PlaceLien"]


def test_cancel_inside_running_subprocess_undoes_its_work_first(session, operator):
    instance_id = start(session, operator, "trade-settlement-subprocess")

    assert cancel(session, operator, instance_id).status == "cancelled"

    assert undo_order(session, instance_id) == ["DebitCash", "BlockFunds"]
    assert open_task_ids(session, instance_id) == []


def test_suspended_instance_must_be_resumed_before_cancel(session, operator):
    instance_id = start(session, operator, "account-opening-cancel")
    api.execute_command(
        session, api.SuspendProcessInstanceCommand(TENANT, instance_id, operator)
    )

    with pytest.raises(api.InvalidStateError, match="Resume"):
        cancel(session, operator, instance_id)
    assert undo_order(session, instance_id) == []

    api.execute_command(
        session, api.ResumeProcessInstanceCommand(TENANT, instance_id, operator)
    )
    assert cancel(session, operator, instance_id).status == "cancelled"
    assert undo_order(session, instance_id) == ["ReserveAccount", "CreateCustomer"]


def test_cancelled_instance_cannot_change_state_again(session, operator):
    instance_id = start(session, operator, "account-opening-cancel")
    cancel(session, operator, instance_id)

    for command in (
        api.ResumeProcessInstanceCommand(TENANT, instance_id, operator),
        api.RetryProcessInstanceCommand(TENANT, instance_id, operator),
        api.SuspendProcessInstanceCommand(TENANT, instance_id, operator),
        api.ErrorProcessInstanceCommand(TENANT, instance_id, operator),
        api.TerminateProcessInstanceCommand(TENANT, instance_id, operator),
    ):
        with pytest.raises(api.InvalidStateError):
            api.execute_command(session, command)
    assert cancel(session, operator, instance_id).status == "cancelled"


@pytest.mark.parametrize("command", ["complete", "terminate"])
def test_finished_instances_cannot_be_cancelled(session, operator, command):
    instance_id = start(session, operator, "kyc-review-no-undo")
    if command == "terminate":
        api.execute_command(
            session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
        )
    else:
        finish(session, operator, instance_id, "VerifyDocuments")
        finish(session, operator, instance_id, "ApproveKyc")
    with pytest.raises(api.InvalidStateError, match="Cannot cancel"):
        cancel(session, operator, instance_id)


def test_terminate_stops_a_cancelling_instance_without_more_undo(session, operator):
    instance_id = start(session, operator, "card-issuance-human-undo")
    cancel(session, operator, instance_id)

    api.execute_command(
        session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
    )

    assert status(session, instance_id) == "terminated"
    assert open_task_ids(session, instance_id) == []
    assert undo_order(session, instance_id) == ["ChargeFee"]


def test_terminate_still_skips_undo(session, operator):
    instance_id = start(session, operator, "account-opening-cancel")

    api.execute_command(
        session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
    )

    assert status(session, instance_id) == "terminated"
    assert undo_order(session, instance_id) == []


def test_cancel_requires_process_cancel_permission(session, operator):
    instance_id = start(session, operator, "kyc-review-no-undo")
    clerk = make_user(session, TENANT, "clerk", admin=False)
    ensure_v1_role(session, tenant_id=TENANT, role_name="user", user_ids=[clerk])

    with pytest.raises(api.AuthorizationError, match="process.cancel"):
        cancel(session, clerk, instance_id)
    assert status(session, instance_id) == "user_input_required"


def test_cancel_cannot_reach_another_tenants_instance(session, operator):
    instance_id = start(session, operator, "kyc-review-no-undo")
    session.add(M8flowTenantModel(id="other", name="Other", slug="other"))
    session.flush()
    outsider = make_user(session, "other", "outsider", admin=False)
    ensure_v1_role(
        session, tenant_id="other", role_name=ROLE_ADMIN, user_ids=[outsider]
    )

    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session, api.CancelProcessInstanceCommand("other", instance_id, outsider)
        )
    assert status(session, instance_id) == "user_input_required"


def test_cancelling_and_cancelled_statuses():
    assert api.ProcessInstanceStatus.cancelling.value == "cancelling"
    assert api.ProcessInstanceStatus.cancelled.value == "cancelled"
    assert "cancelling" in ProcessInstanceModel.active_statuses()
    assert "cancelled" not in ProcessInstanceModel.active_statuses()


def test_compensation_only_retry_needs_a_failed_undo_step(session, operator):
    instance_id = start(session, operator, "kyc-review-no-undo")
    api.execute_command(
        session, api.ErrorProcessInstanceCommand(TENANT, instance_id, operator)
    )

    with pytest.raises(api.InvalidStateError, match="no failed compensation"):
        api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                TENANT, instance_id, operator, compensation_only=True
            ),
        )


@pytest.mark.parametrize("suspended", [False, True])
def test_cancelling_instance_cannot_be_errored(session, operator, suspended):
    instance_id = start(session, operator, "card-issuance-human-undo")
    cancel(session, operator, instance_id)
    if suspended:
        api.execute_command(
            session, api.SuspendProcessInstanceCommand(TENANT, instance_id, operator)
        )

    with pytest.raises(api.InvalidStateError, match="being cancelled"):
        api.execute_command(
            session, api.ErrorProcessInstanceCommand(TENANT, instance_id, operator)
        )

    if suspended:
        api.execute_command(
            session, api.ResumeProcessInstanceCommand(TENANT, instance_id, operator)
        )
    assert status(session, instance_id) == "cancelling"
    assert open_task_ids(session, instance_id) == ["RecallCard"]
    finish(session, operator, instance_id, "RecallCard")
    assert status(session, instance_id) == "cancelled"


def test_cancelled_event_names_who_cancelled_not_who_finished_the_undo(
    session, operator
):
    other = make_user(session, TENANT, "other", admin=True)
    instance_id = start(session, operator, "card-issuance-human-undo")
    cancel(session, other, instance_id)
    finish(session, operator, instance_id, "RecallCard")

    assert lifecycle_events(session, instance_id) == [
        ("process_instance_cancel_requested", other),
        ("process_instance_cancelled", other),
    ]


def process_xml(body: str, *flows: tuple[str, str]) -> str:
    sequence = "".join(
        f'<sequenceFlow id="flow_{i}" sourceRef="{a}" targetRef="{b}"/>'
        for i, (a, b) in enumerate(flows)
    )
    return (
        '<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiff="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'id="defs" targetNamespace="urn:m8flow:process-cancel">'
        '<process id="inline" isExecutable="true"><startEvent id="Opened"/>'
        f'<userTask id="OpenCase"/>{body}{sequence}</process></definitions>'
    )


def undoable(activity: str, script: str, handler: str) -> str:
    """A script task ``activity`` whose undo step is the element ``handler``."""
    return (
        f'<scriptTask id="{activity}"><script>{script}</script></scriptTask>'
        f'<boundaryEvent id="{activity}_undo" attachedToRef="{activity}" '
        'cancelActivity="false"><compensateEventDefinition/></boundaryEvent>'
        f"{handler}"
        f'<association id="{activity}_link" associationDirection="One" '
        f'sourceRef="{activity}_undo" targetRef="Undo{activity}"/>'
    )


def undo_script(activity: str, script: str) -> str:
    return (
        f'<scriptTask id="Undo{activity}" isForCompensation="true">'
        f"<script>{script}</script></scriptTask>"
    )


def test_human_undo_step_whose_own_script_fails_can_be_retried(engine):
    refund = (
        '<userTask id="UndoCharge" isForCompensation="true"><extensionElements>'
        "<spiff:postScript>assert refund_ref == 'R-1'</spiff:postScript>"
        "</extensionElements></userTask>"
    )
    source = process_xml(
        undoable("Charge", "paid = True", refund)
        + '<userTask id="Review"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Charge"),
        ("Charge", "Review"),
        ("Review", "Closed"),
    )
    with Session(engine) as session:
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        instance_id = start_xml(session, operator, "refund", source)
        assert cancel(session, operator, instance_id).status == "cancelling"
        session.commit()
        with pytest.raises(api.CompensationExecutionError) as failure:
            finish(session, operator, instance_id, "UndoCharge", {"refund_ref": "?"})
        assert failure.value.compensation_recovery_flushed
        session.commit()

    with Session(engine) as session:
        assert status(session, instance_id) == "error"
        assert open_task_ids(session, instance_id) == []
        api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                TENANT, instance_id, operator, compensation_only=True
            ),
        )
        session.commit()
        assert status(session, instance_id) == "cancelling"
        finish(session, operator, instance_id, "UndoCharge", {"refund_ref": "R-1"})
        session.commit()
        assert status(session, instance_id) == "cancelled"
        assert undo_order(session, instance_id) == ["Charge"]


@pytest.mark.parametrize("join", [False, True], ids=["branch-ended", "at-join"])
def test_undo_sees_data_of_a_branch_with_no_open_task(session, operator, join):
    seat = undoable("BookSeat", "seat = 'A1'", undo_script("BookSeat", "freed = seat"))
    merge = '<parallelGateway id="Merge"/>' if join else '<endEvent id="Merge"/>'
    source = process_xml(
        '<parallelGateway id="Split"/><userTask id="Approve"/>'
        f'<endEvent id="Closed"/>{merge}{seat}',
        ("Opened", "OpenCase"),
        ("OpenCase", "Split"),
        ("Split", "BookSeat"),
        ("BookSeat", "Merge"),
        ("Split", "Approve"),
        *(
            [("Approve", "Merge"), ("Merge", "Closed")]
            if join
            else [("Approve", "Closed")]
        ),
    )
    instance_id = start_xml(session, operator, "seat", source)
    assert open_task_ids(session, instance_id) == ["Approve"]

    assert cancel(session, operator, instance_id).status == "cancelled"
    assert undo_order(session, instance_id) == ["BookSeat"]


def test_undo_uses_its_own_branch_value_of_a_shared_variable(session, operator):
    # Each undo step fails unless it gets the value its own activity left.
    branches = "".join(
        undoable(name, f"ref = '{name}'", undo_script(name, f"assert ref == '{name}'"))
        + f'<userTask id="Wait{name}"/><endEvent id="Closed{name}"/>'
        for name in ("Hotel", "Flight")
    )
    source = process_xml(
        f'<parallelGateway id="Split"/>{branches}',
        ("Opened", "OpenCase"),
        ("OpenCase", "Split"),
        *(
            pair
            for name in ("Hotel", "Flight")
            for pair in (
                ("Split", name),
                (name, f"Wait{name}"),
                (f"Wait{name}", f"Closed{name}"),
            )
        ),
    )
    instance_id = start_xml(session, operator, "trip", source)

    assert cancel(session, operator, instance_id).status == "cancelled"
    assert sorted(undo_order(session, instance_id)) == ["Flight", "Hotel"]


def test_undo_still_sees_data_set_after_its_activity(session, operator):
    source = process_xml(
        undoable("Book", "ref = 1", undo_script("Book", "assert (ref, code) == (1, 2)"))
        + '<scriptTask id="Confirm"><script>code = 2</script></scriptTask>'
        '<userTask id="Approve"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Book"),
        ("Book", "Confirm"),
        ("Confirm", "Approve"),
        ("Approve", "Closed"),
    )
    instance_id = start_xml(session, operator, "book", source)

    assert cancel(session, operator, instance_id).status == "cancelled"


def test_cancel_without_undo_steps_removes_the_timer_job(session, operator):
    source = process_xml(
        '<userTask id="Approve"/><endEvent id="Closed"/><endEvent id="Late"/>'
        '<boundaryEvent id="Reminder" attachedToRef="Approve"><timerEventDefinition>'
        '<timeDuration xsi:type="tFormalExpression">"P1D"</timeDuration>'
        "</timerEventDefinition></boundaryEvent>",
        ("Opened", "OpenCase"),
        ("OpenCase", "Approve"),
        ("Approve", "Closed"),
        ("Reminder", "Late"),
    )
    instance_id = start_xml(session, operator, "reminder", source)
    jobs = select(SchedulerJobModel).where(
        SchedulerJobModel.process_instance_id == instance_id
    )
    assert len(session.scalars(jobs).all()) == 1

    assert cancel(session, operator, instance_id).status == "cancelled"
    assert session.scalars(jobs).all() == []


def test_cancel_stops_a_running_called_process(engine):
    # A model can't combine undo steps with a call activity: import rejects it.
    parent = process_xml(
        '<callActivity id="CheckCredit" calledElement="credit"/><endEvent id="Closed"/>'
        '<userTask id="Decide"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "CheckCredit"),
        ("CheckCredit", "Decide"),
        ("Decide", "Closed"),
    )
    child = (
        process_xml(
            '<userTask id="ReviewScore"/><endEvent id="Scored"/>',
            ("Opened", "OpenCase"),
            ("OpenCase", "ReviewScore"),
            ("ReviewScore", "Scored"),
        )
        .replace('id="inline"', 'id="credit"')
        .replace('"OpenCase"', '"RequestScore"')
    )
    with Session(engine) as session, session.begin():
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(TENANT, "loan", operator, parent),
        )
        instance_id = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                TENANT,
                definition.id,
                operator,
                call_activity_resolver=lambda _: api.CallActivityDefinition(
                    process_id="credit", bpmn_xml=child
                ),
            ),
        ).id
        finish(session, operator, instance_id, "OpenCase")
        finish(session, operator, instance_id, "RequestScore")

    with Session(engine) as session, session.begin():
        assert open_task_ids(session, instance_id) == ["ReviewScore"]
        assert cancel(session, operator, instance_id).status == "cancelled"

    with Session(engine) as session:
        assert status(session, instance_id) == "cancelled"
        assert open_task_ids(session, instance_id) == []
        states = session.scalars(
            select(TaskModel.state).where(TaskModel.process_instance_id == instance_id)
        ).all()
        assert set(states) <= {"COMPLETED", "CANCELLED"}


def commit_start(engine, model: str) -> tuple[int, int]:
    with Session(engine) as session, session.begin():
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        return operator, start(session, operator, model)


def run_together(engine, *commands) -> list[object]:
    """Run each command in its own transaction, starting at the same moment."""
    barrier = Barrier(len(commands), timeout=10)

    def run(command):
        with Session(engine) as session:
            barrier.wait()
            try:
                result = api.execute_command(session, command)
                outcome = getattr(result, "status", "done")
                session.commit()
            except api.InvalidStateError as exc:
                session.rollback()
                return exc
            return outcome

    with ThreadPoolExecutor(len(commands)) as workers:
        return list(workers.map(run, commands))


@pytest.fixture()
def postgres(engine):
    if engine.dialect.name != "postgresql":
        pytest.skip("SQLite has no row locks")
    return engine


@pytest.mark.parametrize(
    ("model", "final"),
    [("card-issuance-human-undo", "cancelling"), ("kyc-review-no-undo", "cancelled")],
)
def test_concurrent_cancels_undo_once(postgres, model, final):
    operator, instance_id = commit_start(postgres, model)
    command = api.CancelProcessInstanceCommand(TENANT, instance_id, operator)

    assert run_together(postgres, command, command) == [final, final]

    with Session(postgres) as session:
        events = [name for name, _ in lifecycle_events(session, instance_id)]
        assert events.count("process_instance_cancel_requested") == 1
        assert events.count("process_instance_cancelled") == (final == "cancelled")
        undone = undo_order(session, instance_id)
        assert undone == (["ChargeFee"] if final == "cancelling" else [])


@pytest.mark.parametrize("model", ["card-issuance-human-undo", "kyc-review-no-undo"])
@pytest.mark.parametrize("other", ["complete", "claim", "terminate"])
def test_cancel_and_another_command_do_not_deadlock(postgres, model, other):
    operator, instance_id = commit_start(postgres, model)
    with Session(postgres) as session, session.begin():
        item_id = open_items(session, instance_id)[0].id
        if other == "complete":
            api.execute_command(
                session, api.ClaimTaskCommand(TENANT, item_id, operator)
            )
    command = {
        "complete": api.CompleteTaskCommand(TENANT, item_id, operator),
        "claim": api.ClaimTaskCommand(TENANT, item_id, operator),
        "terminate": api.TerminateProcessInstanceCommand(TENANT, instance_id, operator),
    }[other]

    # Any other error, such as a deadlock, propagates and fails the test.
    outcomes = run_together(
        postgres,
        api.CancelProcessInstanceCommand(TENANT, instance_id, operator),
        command,
    )

    with Session(postgres) as session:
        final = status(session, instance_id)
        if isinstance(outcomes[0], api.InvalidStateError):
            assert final in {"complete", "terminated"}  # the other one went first
        elif other == "terminate":
            assert final in {"cancelled", "terminated"}
        else:
            assert final in {"cancelling", "cancelled"}
        assert [
            item for item in open_task_ids(session, instance_id) if item != "RecallCard"
        ] == []


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("cancel", "suspend"),
        ("cancel", "error"),
        ("terminate", "suspend"),
        ("terminate", "error"),
        ("terminate", "resume"),
    ],
)
def test_command_that_waited_for_an_ending_is_refused(postgres, first, second):
    """``kyc-review-no-undo`` has no undo steps, signals or messages."""
    commands = {
        "cancel": api.CancelProcessInstanceCommand,
        "terminate": api.TerminateProcessInstanceCommand,
        "suspend": api.SuspendProcessInstanceCommand,
        "error": api.ErrorProcessInstanceCommand,
        "resume": api.ResumeProcessInstanceCommand,
    }
    operator, instance_id = commit_start(postgres, "kyc-review-no-undo")
    if second == "resume":
        with Session(postgres) as session, session.begin():
            api.execute_command(
                session, commands["suspend"](TENANT, instance_id, operator)
            )

    with ThreadPoolExecutor(1) as pool:
        with Session(postgres) as session, session.begin():
            ended = api.execute_command(
                session, commands[first](TENANT, instance_id, operator)
            ).status
            waiting = pool.submit(
                run_together,
                postgres,
                commands[second](TENANT, instance_id, operator),
            )
            wait_for_a_lock(postgres)
        [outcome] = waiting.result(30)

    assert isinstance(outcome, api.InvalidStateError)
    with Session(postgres) as session:
        assert status(session, instance_id) == ended
        assert open_task_ids(session, instance_id) == []
        for reopen in ("resume", "retry"):
            command = {
                "resume": api.ResumeProcessInstanceCommand,
                "retry": api.RetryProcessInstanceCommand,
            }[reopen]
            with pytest.raises(api.InvalidStateError):
                api.execute_command(session, command(TENANT, instance_id, operator))


class FailingPayment:
    connector_key = "payment"

    def list_commands(self):
        return (api.ServiceTaskCommandDefinition("payment", "Pay"),)

    def execute(self, request):
        raise RuntimeError("Payment provider unavailable")


PAY = (
    '<serviceTask id="Pay"><extensionElements>'
    '<spiff:serviceTaskOperator id="payment/Pay" resultVariable="payment">'
    "<spiff:parameters/></spiff:serviceTaskOperator>"
    "</extensionElements></serviceTask>"
)


def test_service_task_failure_after_a_completed_task_is_saved(engine):
    """Completing holds the instance's row lock while the failure is saved."""
    source = process_xml(
        f'{PAY}<endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Pay"),
        ("Pay", "Closed"),
    )
    registry = api.ServiceTaskRegistry(connectors=(FailingPayment(),))
    with api.service_task_registry_scope(registry), Session(engine) as session:
        if engine.dialect.name == "postgresql":
            session.execute(text("SET lock_timeout = '5s'"))
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(TENANT, "pay", operator, source),
        )
        instance_id = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                TENANT, definition.id, operator
            ),
        ).id
        session.commit()
        with pytest.raises(api.ServiceTaskExecutionError):
            finish(session, operator, instance_id, "OpenCase")
        session.commit()

    with Session(engine) as session:
        assert status(session, instance_id) == "error"
        assert open_task_ids(session, instance_id) == []


def timer_model(kind: str, *, pay_fails: bool) -> str:
    """A timer, then a payment, next to an open task ``Review``."""
    charge = '<scriptTask id="Charge"><script>paid = True</script></scriptTask>'
    if kind == "undo":
        charge = undoable(
            "Charge", "paid = True", undo_script("Charge", "refunded = paid")
        )
    source = process_xml(
        charge + '<parallelGateway id="Split"/><intermediateCatchEvent id="CoolingOff">'
        '<timerEventDefinition><timeDuration xsi:type="tFormalExpression">'
        '"PT1S"</timeDuration></timerEventDefinition></intermediateCatchEvent>'
        + (PAY if pay_fails else '<userTask id="Pay"/>')
        + '<userTask id="Review"/><userTask id="Approve"/>'
        '<endEvent id="Paid"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Charge"),
        ("Charge", "Split"),
        ("Split", "CoolingOff"),
        ("CoolingOff", "Pay"),
        ("Pay", "Paid"),
        ("Split", "Review"),
        ("Review", "Approve"),
        ("Approve", "Closed"),
    )
    if kind == "signal":
        source = source.replace(
            "</process>",
            '<intermediateCatchEvent id="Recall"><signalEventDefinition '
            'signalRef="recall"/></intermediateCatchEvent><endEvent id="Recalled"/>'
            '<sequenceFlow id="s1" sourceRef="Split" targetRef="Recall"/>'
            '<sequenceFlow id="s2" sourceRef="Recall" targetRef="Recalled"/>'
            '</process><signal id="recall" name="recall"/>',
        )
    return source


@pytest.mark.parametrize("undo", [False, True], ids=["no-undo", "human-undo"])
def test_cancel_drops_open_tasks_from_the_variable_search(session, operator, undo):
    """Values of open tasks leave the index; those of completed tasks stay."""
    handler = '<userTask id="UndoCharge" isForCompensation="true"/>'
    charge = '<scriptTask id="Charge"><script>fee = 25</script></scriptTask>'
    source = process_xml(
        (undoable("Charge", "fee = 25", handler) if undo else charge)
        + '<userTask id="Review"/><userTask id="Approve"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Charge"),
        ("Charge", "Review"),
        ("Review", "Approve"),
        ("Approve", "Closed"),
    ).replace(
        '<startEvent id="Opened"/>',
        '<extensionElements><searchVariable name="fee" type="number" '
        'xmlns="https://m8flow.io/schema/bpmn/1.0"/></extensionElements>'
        '<startEvent id="Opened"/>',
    )
    instance_id = start_xml(session, operator, "fee", source)
    finish(session, operator, instance_id, "Review")

    def indexed(*, completed: bool) -> list[int]:
        session.expire_all()
        return [
            int(row.number_value)
            for row in session.scalars(
                select(TaskSearchVariableModel).where(
                    TaskSearchVariableModel.process_instance_id == instance_id,
                    TaskSearchVariableModel.snapshot.is_(completed),
                )
            )
        ]

    assert indexed(completed=False) == indexed(completed=True) == [25]
    cancel(session, operator, instance_id)
    if undo:
        assert indexed(completed=False) == [25]  # the undo task is open
        finish(session, operator, instance_id, "UndoCharge")

    assert status(session, instance_id) == "cancelled"
    assert indexed(completed=False) == []
    assert set(indexed(completed=True)) == {25}


def wait_for_a_lock(engine) -> None:
    """Return once some transaction waits for a lock, or after two seconds."""
    with engine.connect() as connection:
        for _ in range(100):
            if connection.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = "
                    "current_database() AND wait_event_type = 'Lock'"
                )
            ):
                return
            time.sleep(0.02)


@pytest.mark.parametrize("pay_fails", [False, True])
@pytest.mark.parametrize("kind", ["plain", "undo", "signal"])
@pytest.mark.parametrize("command", ["cancel", "terminate", "complete"])
def test_timer_that_fires_during_a_command_does_not_deadlock(
    postgres, monkeypatch, command, kind, pay_fails
):
    """The scheduler holds the timer's job when the command starts."""
    with Session(postgres) as session, session.begin():
        session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
        session.flush()
        operator = make_user(session, TENANT, "operator", admin=True)
        instance_id = start_xml(
            session, operator, kind, timer_model(kind, pay_fails=pay_fails)
        )
        review = open_items(session, instance_id)[0].id
        api.execute_command(session, api.ClaimTaskCommand(TENANT, review, operator))

    job_claimed, command_waits = Event(), Event()
    run_timer = scheduler_runtime._execute_intermediate_timer_job

    def run_timer_later(session, **kwargs):
        job_claimed.set()
        assert command_waits.wait(10)
        run_timer(session, **kwargs)

    monkeypatch.setattr(
        scheduler_runtime, "_execute_intermediate_timer_job", run_timer_later
    )

    def in_transaction(work) -> object:
        with Session(postgres) as session:
            session.execute(text("SET lock_timeout = '5s'"))
            try:
                work(session)
                session.commit()
            except api.BpmnCoreError as exc:  # not a deadlock or a lock timeout
                session.rollback()
                return type(exc)
        return None

    requested = {
        "cancel": api.CancelProcessInstanceCommand(TENANT, instance_id, operator),
        "terminate": api.TerminateProcessInstanceCommand(TENANT, instance_id, operator),
        "complete": api.CompleteTaskCommand(TENANT, review, operator),
    }[command]
    later = datetime.now(UTC) + timedelta(minutes=1)
    time.sleep(1.1)  # a timer without undo steps checks the real clock
    registry = api.ServiceTaskRegistry(connectors=(FailingPayment(),))
    with api.service_task_registry_scope(registry), ThreadPoolExecutor(2) as pool:
        timer = pool.submit(
            copy_context().run,
            in_transaction,
            lambda session: api.run_due_scheduler_jobs(session, now=later),
        )
        assert job_claimed.wait(10)
        other = pool.submit(
            copy_context().run,
            in_transaction,
            lambda session: api.execute_command(session, requested),
        )
        wait_for_a_lock(postgres)
        command_waits.set()
        timer_error, command_error = timer.result(30), other.result(30)

    assert timer_error is (api.ServiceTaskExecutionError if pay_fails else None)
    with Session(postgres) as session:
        final = status(session, instance_id)
        if pay_fails and kind == "plain" and command != "terminate":
            # The failure was saved on its own, so the command came too late.
            # Only terminate still accepts an instance in error.
            assert (command_error, final) == (api.InvalidStateError, "error")
            return
        if pay_fails and command == "complete":
            # The timer rolled back, so completing the task ran the due payment.
            assert command_error is api.ServiceTaskExecutionError
            return
        assert command_error is None
        if command == "complete":
            assert "Approve" in open_task_ids(session, instance_id)
        else:
            assert final == {"cancel": "cancelled", "terminate": "terminated"}[command]
            assert open_task_ids(session, instance_id) == []


@pytest.mark.parametrize("event", ["message", "signal"])
def test_event_delivered_during_a_cancel_does_not_deadlock(
    postgres, monkeypatch, event
):
    """The delivery holds the instance of a stored timer when cancel starts."""
    with Session(postgres) as session, session.begin():
        if event == "signal":
            session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
            session.flush()
            tenant, user = TENANT, make_user(session, TENANT, "operator", admin=True)
            instance_id = start_xml(
                session, user, "signal", timer_model("signal", pay_fails=False)
            )
            api.execute_command(
                session, api.PublishSignalCommand(tenant, "recall", user, "recall-1")
            )
            deliver = api.RunSignalDeliveriesCommand(tenant)
        else:
            tenant, user = actor = seed_actor(session, "messages")
            source = (FIXTURES.parent / "message_waiting.bpmn").read_text()
            definition = deploy(session, actor, source)
            instance_id = api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant,
                    definition.id,
                    user,
                    submission_metadata={"case_number": "17", "region": "west"},
                ),
            ).id
            upsert_scheduler_job(
                session,
                tenant_id=tenant,
                job_key=build_scheduler_job_key(
                    job_type="intermediate_timer",
                    process_instance_id=instance_id,
                ),
                job_type="intermediate_timer",
                run_at=datetime.now(UTC) + timedelta(days=1),
                process_instance_id=instance_id,
            )
            deliver = api.CorrelateMessageCommand(
                tenant,
                "Payment received",
                user,
                "payment-1",
                {"payment": {"caseNumber": 17, "region": "west"}},
            )

    delivering, cancel_waits = Event(), Event()
    module, name = {
        "message": (messages, "_deliver"),
        "signal": (signals, "_inject_deliveries"),
    }[event]
    run = getattr(module, name)

    def run_later(*args):
        delivering.set()
        assert cancel_waits.wait(10)
        return run(*args)

    monkeypatch.setattr(module, name, run_later)

    def execute(command) -> object:
        with Session(postgres) as session:
            session.execute(text("SET lock_timeout = '5s'"))
            try:
                api.execute_command(session, command)
                session.commit()
            except api.BpmnCoreError as exc:  # not a deadlock or a lock timeout
                session.rollback()
                return type(exc)
        return None

    with ThreadPoolExecutor(2) as pool:
        delivery = pool.submit(execute, deliver)
        assert delivering.wait(10)
        cancelling = pool.submit(
            execute, api.CancelProcessInstanceCommand(tenant, instance_id, user)
        )
        wait_for_a_lock(postgres)
        cancel_waits.set()
        outcomes = delivery.result(30), cancelling.result(30)

    # The message completes its instance, so the cancel comes too late there.
    late = api.InvalidStateError if event == "message" else None
    assert outcomes == (None, late)
    with Session(postgres) as session:
        final = session.get(ProcessInstanceModel, instance_id).status
        assert final == ("complete" if event == "message" else "cancelled")


def test_failed_service_task_undo_is_kept_and_retried_once(engine):
    """Its failure is saved while the cancel holds the instance's row lock."""

    class PaymentConnector:
        connector_key = "payment"

        def __init__(self) -> None:
            self.fail = True
            self.calls = 0

        def list_commands(self):
            return (api.ServiceTaskCommandDefinition("payment", "Refund"),)

        def execute(self, request):
            self.calls += 1
            if self.fail:
                raise RuntimeError("Payment provider unavailable")
            return api.ServiceTaskResult(payload={"refunded": True})

    source = process_xml(
        undoable(
            "Charge",
            "paid = True",
            '<serviceTask id="UndoCharge" isForCompensation="true"><extensionElements>'
            '<spiff:serviceTaskOperator id="payment/Refund" resultVariable="refund">'
            "<spiff:parameters/></spiff:serviceTaskOperator>"
            "</extensionElements></serviceTask>",
        )
        + '<userTask id="Approve"/><endEvent id="Closed"/>',
        ("Opened", "OpenCase"),
        ("OpenCase", "Charge"),
        ("Charge", "Approve"),
        ("Approve", "Closed"),
    )
    connector = PaymentConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        with Session(engine) as session:
            session.add(M8flowTenantModel(id=TENANT, name="Bank", slug=TENANT))
            session.flush()
            operator = make_user(session, TENANT, "operator", admin=True)
            instance_id = start_xml(session, operator, "charge", source)
            session.commit()
            with pytest.raises(api.ServiceTaskExecutionError):
                cancel(session, operator, instance_id)
            session.commit()

        connector.fail = False
        with Session(engine) as session:
            assert status(session, instance_id) == "error"
            api.execute_command(
                session,
                api.RetryProcessInstanceCommand(
                    TENANT, instance_id, operator, compensation_only=True
                ),
            )
            session.commit()
            assert status(session, instance_id) == "cancelled"
    assert connector.calls == 2


@pytest.mark.parametrize("undo_failed", [False, True])
def test_errored_instance_can_be_terminated(session, operator, undo_failed):
    if undo_failed:
        instance_id = start(
            session, operator, "loan-disbursement-failing-undo", gateway_outage="yes"
        )
        with pytest.raises(api.CompensationExecutionError):
            cancel(session, operator, instance_id)
    else:
        instance_id = start(session, operator, "account-opening-cancel")
        api.execute_command(
            session, api.ErrorProcessInstanceCommand(TENANT, instance_id, operator)
        )

    assert status(session, instance_id) == "error"
    undone = undo_order(session, instance_id)

    api.execute_command(
        session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
    )

    assert status(session, instance_id) == "terminated"
    assert open_task_ids(session, instance_id) == []
    assert undo_order(session, instance_id) == undone
    events = api.execute_query(
        session, api.GetProcessInstanceEventsQuery(TENANT, instance_id)
    )
    assert [
        event.user_id
        for event in events
        if event.event_type == "process_instance_terminated"
    ] == [operator]
    with pytest.raises(api.InvalidStateError):
        api.execute_command(
            session, api.RetryProcessInstanceCommand(TENANT, instance_id, operator)
        )


@pytest.mark.parametrize("ending", ["complete", "cancelled"])
def test_finished_instance_cannot_be_terminated(session, operator, ending):
    instance_id = start(session, operator, "account-opening-cancel")
    session.get_one(ProcessInstanceModel, instance_id).status = ending
    session.flush()

    with pytest.raises(api.InvalidStateError, match="Cannot terminate"):
        api.execute_command(
            session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
        )
