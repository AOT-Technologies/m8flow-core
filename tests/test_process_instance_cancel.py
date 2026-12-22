#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Cancel a process instance: undo completed work, then end it as cancelled."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier

import pytest
from sqlalchemy import select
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
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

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
def test_errored_instance_cannot_be_terminated(session, operator, undo_failed):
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

    with pytest.raises(api.InvalidStateError, match="Cannot terminate"):
        api.execute_command(
            session, api.TerminateProcessInstanceCommand(TENANT, instance_id, operator)
        )
