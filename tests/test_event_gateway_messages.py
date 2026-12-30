# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0

"""External message delivery to the branches of an exclusive event-based gateway."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier

import pytest
from SpiffWorkflow.bpmn.specs.event_definitions import timer
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import (
    MessageSubscriptionModel,
    ProcessInstanceModel,
    SchedulerJobModel,
    SignalSubscriptionModel,
)
from test_receive_tasks import data, start
from test_signal_publication import deploy, publish, run, seed_actor

FIXTURES = Path(__file__).parent / "fixtures"
PARENT = (FIXTURES / "simple-call-activity.bpmn").read_text(encoding="utf-8")
SAMPLE = (
    FIXTURES / "event_gateway" / "row63-event-gateway-message-timer.bpmn"
).read_text(encoding="utf-8")
TIMER = (
    '<bpmn:timerEventDefinition><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">'
    "'PT2M'</bpmn:timeDuration></bpmn:timerEventDefinition>"
)


def edit(xml, *replacements):
    for old, new in replacements:
        assert old in xml, old
        xml = xml.replace(old, new, 1)
    return xml


# The order can also be cancelled by a second message, on the timer's branch.
TWO_MESSAGES = edit(
    SAMPLE,
    (
        "<bpmn:correlationProperty ",
        '<bpmn:message id="Message_cancel" name="Order cancelled" />'
        "<bpmn:correlationProperty ",
    ),
    (
        "</bpmn:correlationProperty>",
        '<bpmn:correlationPropertyRetrievalExpression messageRef="Message_cancel">'
        "<bpmn:messagePath>cancelled/order</bpmn:messagePath>"
        "</bpmn:correlationPropertyRetrievalExpression></bpmn:correlationProperty>",
    ),
    (
        TIMER,
        '<bpmn:messageEventDefinition messageRef="Message_cancel">'
        "<bpmn:extensionElements><spiffworkflow:messageVariable>cancellation"
        "</spiffworkflow:messageVariable></bpmn:extensionElements>"
        "</bpmn:messageEventDefinition>",
    ),
)
SIGNAL = edit(
    SAMPLE,
    (
        "<bpmn:correlationProperty ",
        '<bpmn:signal id="Signal_notice" name="Notice" /><bpmn:correlationProperty ',
    ),
    (TIMER, '<bpmn:signalEventDefinition signalRef="Signal_notice" />'),
)


def in_subprocess(xml):
    """Move the gateway and its branches into an embedded subprocess."""
    head, rest = xml.split('<bpmn:eventBasedGateway id="Gateway_event"', 1)
    nodes, flows = rest.split('<bpmn:sequenceFlow id="Flow_StartEvent_1_Task_order"', 1)
    outer = '<bpmn:sequenceFlow id="Flow_StartEvent_1_Task_order"'
    first, enter, branches = flows.split("/>", 2)
    branches, tail = branches.split("<bpmn:correlationSubscription", 1)
    return (
        f'{head}<bpmn:subProcess id="Wait_scope"><bpmn:startEvent id="Scope_start" />'
        '<bpmn:sequenceFlow id="Scope_flow" sourceRef="Scope_start" '
        'targetRef="Gateway_event" />'
        f'<bpmn:eventBasedGateway id="Gateway_event"{nodes}{branches}'
        f'</bpmn:subProcess><bpmn:endEvent id="Scope_end" />{outer}{first}/>'
        + edit(enter, ('targetRef="Gateway_event"', 'targetRef="Wait_scope"'))
        + '/><bpmn:sequenceFlow id="Flow_scope_end" sourceRef="Wait_scope" '
        f'targetRef="Scope_end" /><bpmn:correlationSubscription{tail}'
    )


@pytest.fixture
def actor(session):
    return seed_actor(session, "gateway")


@pytest.fixture
def clock(monkeypatch):
    """The engine's timer clock, so no test waits for real time to pass."""
    current = [datetime(2026, 1, 1, tzinfo=UTC)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return current[0]

    monkeypatch.setattr(timer, "datetime", Clock)
    return current


def paid(actor, order, delivery_id="payment", **selectors):
    return api.CorrelateMessageCommand(
        actor[0],
        "row63 Payment received",
        actor[1],
        delivery_id,
        {"orderId": order, "amount": 300},
        **selectors,
    )


def cancelled(actor, order, delivery_id="cancel"):
    return api.CorrelateMessageCommand(
        actor[0],
        "Order cancelled",
        actor[1],
        delivery_id,
        {"cancelled": {"order": order}},
    )


def run_timers(session, actor, clock):
    return api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=clock[0])


def subscriptions(session, instance_id):
    return list(
        session.scalars(
            select(MessageSubscriptionModel).where(
                MessageSubscriptionModel.process_instance_id == instance_id
            )
        )
    )


def timer_jobs(session, instance_id):
    return list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.process_instance_id == instance_id
            )
        )
    )


@pytest.mark.parametrize("scope", ["process", "subprocess"])
@pytest.mark.parametrize("winner", ["message", "overdue_message", "timer"])
def test_first_event_wins_after_restart(engine, session, actor, clock, winner, scope):
    xml = SAMPLE if scope == "process" else in_subprocess(SAMPLE)
    definition = deploy(session, actor, xml)
    raced_id = start(session, actor, definition, 202).id
    other_id = start(session, actor, definition, 201).id
    session.commit()
    if winner != "message":
        clock[0] += timedelta(minutes=3)
    with Session(engine) as restarted:
        if winner == "timer":
            assert run_timers(restarted, actor, clock) == 2
        else:
            receipt = api.execute_command(restarted, paid(actor, 202))
            assert receipt.outcome == "delivered"
            assert receipt.process_instance_id == raced_id
        restarted.commit()

    clock[0] += timedelta(minutes=3)
    with Session(engine) as restarted:
        raced = restarted.get(ProcessInstanceModel, raced_id)
        assert raced.status == "complete"
        result = data(raced)
        if winner == "timer":
            assert result["outcome"] == "timed out"
            assert "payment" not in result
        else:
            assert result["outcome"] == "paid"
            assert result["payment"] == {"orderId": 202, "amount": 300}
        assert subscriptions(restarted, raced_id) == []
        assert timer_jobs(restarted, raced_id) == []

        # A message that lost the race, or a second one, reaches nobody.
        with pytest.raises(api.NotFoundError):
            api.execute_command(restarted, paid(actor, 202, "late"))
        # The other order waits for its own event.
        other = restarted.get(ProcessInstanceModel, other_id)
        if winner != "timer":
            assert other.status == "waiting"
            assert run_timers(restarted, actor, clock) == 1
        assert data(other)["outcome"] == "timed out"
        assert data(restarted.get(ProcessInstanceModel, raced_id)) == result


def test_redelivery_returns_the_same_receipt(session, actor):
    instance = start(session, actor, deploy(session, actor, SAMPLE), 202)
    first = api.execute_command(session, paid(actor, 202))
    session.commit()
    again = api.execute_command(session, paid(actor, 202))
    assert (again.process_instance_id, again.task_guid) == (
        instance.id,
        first.task_guid,
    )
    with pytest.raises(api.MessageDeliveryConflictError):
        api.execute_command(session, paid(actor, 203))


@pytest.mark.parametrize("winner", ["payment", "cancellation"])
def test_two_message_branches_select_their_own_path(engine, session, actor, winner):
    instance_id = start(session, actor, deploy(session, actor, TWO_MESSAGES), 202).id
    assert {row.message_name for row in subscriptions(session, instance_id)} == {
        "row63 Payment received",
        "Order cancelled",
    }
    session.commit()
    requests = [paid(actor, 202), cancelled(actor, 202)]
    if winner == "cancellation":
        requests.reverse()
    with Session(engine) as restarted:
        assert api.execute_command(restarted, requests[0]).outcome == "delivered"
        with pytest.raises(api.NotFoundError):
            api.execute_command(restarted, requests[1])
        result = data(restarted.get(ProcessInstanceModel, instance_id))
        assert result["outcome"] == ("paid" if winner == "payment" else "timed out")
        assert result[winner] == requests[0].payload
        assert ("payment" in result) != ("cancellation" in result)


def test_same_message_on_two_branches_is_ambiguous(session, actor):
    # Both branches wait for the same message and key, so neither may win.
    xml = edit(
        TWO_MESSAGES,
        (
            'messageRef="Message_cancel"><bpmn:extensionElements>',
            'messageRef="Message_row63"><bpmn:extensionElements>',
        ),
    )
    instance = start(session, actor, deploy(session, actor, xml), 202)
    with pytest.raises(api.AmbiguousMessageCorrelationError):
        api.execute_command(session, paid(actor, 202))
    assert instance.status == "waiting"


@pytest.mark.parametrize("winner", ["message", "signal"])
def test_message_races_a_signal(session, actor, winner):
    instance = start(session, actor, deploy(session, actor, SIGNAL), 202)
    publish(session, actor, "before")
    if winner == "message":
        assert api.execute_command(session, paid(actor, 202)).outcome == "delivered"
        assert [receipt.status for receipt in run(session, actor[0])] == ["skipped"]
    else:
        assert [receipt.status for receipt in run(session, actor[0])] == ["delivered"]
        with pytest.raises(api.NotFoundError):
            api.execute_command(session, paid(actor, 202))
    assert instance.status == "complete"
    assert data(instance)["outcome"] == ("paid" if winner == "message" else "timed out")
    assert subscriptions(session, instance.id) == []
    assert not session.scalars(
        select(SignalSubscriptionModel).where(
            SignalSubscriptionModel.process_instance_id == instance.id,
            SignalSubscriptionModel.active.is_(True),
        )
    ).all()


def test_key_tenant_and_suspension_guard_the_gateway(session, actor):
    instance = start(session, actor, deploy(session, actor, SAMPLE), 202)
    other_actor = seed_actor(session, "other")
    other = start(session, other_actor, deploy(session, other_actor, SAMPLE), 202)
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, paid(actor, 999))
    assert (
        api.execute_command(session, paid(other_actor, 202)).process_instance_id
        == other.id
    )
    assert instance.status == "waiting"
    ids = {
        "tenant_id": actor[0],
        "user_id": actor[1],
        "process_instance_id": instance.id,
    }
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, paid(actor, 202))
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    assert api.execute_command(session, paid(actor, 202)).outcome == "delivered"
    assert instance.status == "complete"


def test_looping_back_waits_for_a_new_message(session, actor, clock):
    # After a payment the process returns to the gateway for the next event.
    xml = (
        edit(
            SAMPLE,
            (
                'sourceRef="Task_paid" targetRef="End_paid"',
                'sourceRef="Task_paid" targetRef="Gateway_event"',
            ),
            ('<bpmn:endEvent id="End_paid" name="Paid" />', ""),
        ).split("<bpmndi:BPMNDiagram")[0]
        + "</bpmn:definitions>"
    )
    instance = start(session, actor, deploy(session, actor, xml), 202)
    first = api.execute_command(session, paid(actor, 202, "one"))
    assert instance.status == "waiting"
    second = api.execute_command(session, paid(actor, 202, "two"))
    assert first.task_guid != second.task_guid
    assert len(subscriptions(session, instance.id)) == 1
    clock[0] += timedelta(minutes=3)
    assert run_timers(session, actor, clock) == 1
    assert instance.status == "complete"
    assert data(instance)["outcome"] == "timed out"


def test_gateway_in_a_called_process(session, actor):
    child = SAMPLE.replace("bpmn2_row63_event_gateway_race", "child_process")

    def resolver(context):
        return api.CallActivityDefinition(context.called_element, child)

    instance = start(
        session, actor, deploy(session, actor, PARENT), 202, resolver=resolver
    )
    session.commit()
    receipt = api.execute_command(session, paid(actor, 202))
    assert receipt.process_instance_id == instance.id
    assert instance.status == "complete"
    assert data(instance)["outcome"] == "paid"


def test_failure_after_the_message_can_be_retried(session, actor):
    xml = edit(
        SAMPLE,
        ("outcome = &quot;paid&quot;", "assert approved\noutcome = &quot;paid&quot;"),
    )
    instance = start(session, actor, deploy(session, actor, xml), 202)
    assert api.execute_command(session, paid(actor, 202)).outcome == "workflow_error"
    assert instance.status == "error"
    assert subscriptions(session, instance.id) == []
    api.execute_command(
        session,
        api.UpsertProcessInstanceMetadataCommand(
            tenant_id=actor[0],
            process_instance_id=instance.id,
            key="approved",
            value="true",
            updated_at=instance.updated_at,
        ),
    )
    api.execute_command(
        session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
    )
    assert instance.status == "complete"
    assert data(instance)["outcome"] == "paid"
    assert data(instance)["payment"] == {"orderId": 202, "amount": 300}


def test_concurrent_messages_select_one_branch(engine, session, actor):
    instance_id = start(session, actor, deploy(session, actor, TWO_MESSAGES), 202).id
    session.commit()
    ready = Barrier(2)

    def deliver(request):
        with Session(engine) as worker, worker.begin():
            ready.wait(timeout=10)
            try:
                return api.execute_command(worker, request).outcome
            except api.NotFoundError:
                return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(deliver, request)
            for request in (paid(actor, 202), cancelled(actor, 202))
        ]
        results = [future.result(timeout=20) for future in futures]
    assert sorted(results, key=str) == [None, "delivered"]
    session.expire_all()
    result = data(session.get(ProcessInstanceModel, instance_id))
    assert result["outcome"] == ("paid" if results[0] else "timed out")


def test_gateway_message_still_needs_a_complete_key():
    xml = edit(SAMPLE, ("<bpmn:dataPath>order_id</bpmn:dataPath>", ""))
    with pytest.raises(api.ValidationError, match="dataPath"):
        api.validate_message_bpmn(xml)


def test_collaboration_gateway_still_needs_a_message_flow():
    # With two executable pools, a message must arrive through a Message Flow.
    xml = edit(
        SAMPLE,
        (
            '<bpmn:participant id="Participant_row63_payer" name="Payment system" />',
            '<bpmn:participant id="Participant_row63_payer" name="Payment system" '
            'processRef="payer" />',
        ),
        (
            '<bpmn:process id="bpmn2_row63_event_gateway_race"',
            '<bpmn:process id="payer" isExecutable="true">'
            '<bpmn:startEvent id="Payer_start" /></bpmn:process>'
            '<bpmn:process id="bpmn2_row63_event_gateway_race"',
        ),
    )
    with pytest.raises(api.ValidationError, match="modeled collaboration Message Flow"):
        api.validate_message_bpmn(xml)
