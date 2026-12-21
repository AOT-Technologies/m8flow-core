#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Cancel a process instance: undo completed work, then end it as cancelled."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import (
    M8flowTenantModel,
    ProcessInstanceModel,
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
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            TENANT, model, user_id, (FIXTURES / f"{model}.bpmn").read_text()
        ),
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
        ("process_instance_cancelled", None),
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


def test_cancelled_instance_cannot_be_resumed_retried_suspended_or_errored(
    session, operator
):
    instance_id = start(session, operator, "account-opening-cancel")
    cancel(session, operator, instance_id)

    for command in (
        api.ResumeProcessInstanceCommand(TENANT, instance_id, operator),
        api.RetryProcessInstanceCommand(TENANT, instance_id, operator),
        api.SuspendProcessInstanceCommand(TENANT, instance_id, operator),
        api.ErrorProcessInstanceCommand(TENANT, instance_id, operator),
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
