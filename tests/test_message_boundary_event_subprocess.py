#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Correlated messages caught by Boundary Events and event subprocess starts."""

from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import MessageSubscriptionModel, ProcessInstanceModel
from m8flow_core.services.workflow_engine import _restore_workflow
from test_message_correlation import BPMN, message, start
from test_signal_publication import deploy, seed_actor

HEADER = BPMN.split("  <process ")[0].replace(
    'name="Payment received"/>',
    'name="Payment received"><extensionElements>'
    "<spiffworkflow:messageVariable xmlns:spiffworkflow="
    '"http://spiffworkflow.org/bpmn/schema/1.0/core">'
    "received</spiffworkflow:messageVariable></extensionElements></message>",
)
SUBSCRIPTION = BPMN[
    BPMN.index("    <correlationSubscription") : BPMN.index("  </process>")
]
DEFINITION = '<messageEventDefinition messageRef="tns:payment_message"/>'
# The message path checks the payload; a failed assert reports workflow_error.
HANDLER = (
    '<scriptTask id="{id}"><script>'
    "assert received['payment']['caseNumber'] == 17</script></scriptTask>"
)
MAIN = (
    '<startEvent id="start"/><userTask id="work"/><endEvent id="end"/>'
    '<sequenceFlow id="to_work" sourceRef="start" targetRef="work"/>'
    '<sequenceFlow id="from_work" sourceRef="work" targetRef="end"/>'
)


def model(body: str) -> str:
    return (
        HEADER
        + '  <process id="wait_for_payment" isExecutable="true">'
        + body
        + SUBSCRIPTION
        + "</process></definitions>"
    )


def boundary(interrupting: bool) -> str:
    return model(
        MAIN + f'<boundaryEvent id="payment_catch" attachedToRef="work" '
        f'cancelActivity="{str(interrupting).lower()}">{DEFINITION}</boundaryEvent>'
        + HANDLER.format(id="check")
        + '<endEvent id="paid"/>'
        '<sequenceFlow id="to_check" sourceRef="payment_catch" targetRef="check"/>'
        '<sequenceFlow id="to_paid" sourceRef="check" targetRef="paid"/>'
    )


def event_subprocess(interrupting: bool) -> str:
    return model(
        MAIN + '<subProcess id="payment_handler" triggeredByEvent="true">'
        f'<startEvent id="payment_catch" isInterrupting="{str(interrupting).lower()}">'
        f"{DEFINITION}</startEvent>"
        + HANDLER.format(id="check")
        + '<endEvent id="paid"/>'
        '<sequenceFlow id="to_check" sourceRef="payment_catch" targetRef="check"/>'
        '<sequenceFlow id="to_paid" sourceRef="check" targetRef="paid"/>'
        "</subProcess>"
    )


# An undoable task before the user task.
COMPENSATION = (
    '<scriptTask id="book"><script>booked = 1</script></scriptTask>'
    '<boundaryEvent id="undo" attachedToRef="book" cancelActivity="false">'
    "<compensateEventDefinition/></boundaryEvent>"
    '<association id="to_undo" sourceRef="undo" targetRef="unbook"/>'
    '<scriptTask id="unbook" isForCompensation="true"><script>booked = 0</script>'
    "</scriptTask>"
    '<sequenceFlow id="to_book" sourceRef="start" targetRef="book"/>'
)


def beside_compensation(xml: str) -> str:
    return xml.replace(
        'sourceRef="start" targetRef="work"/>',
        'sourceRef="book" targetRef="work"/>' + COMPENSATION,
    )


VARIANTS = {
    "boundary-interrupting": (boundary(True), True),
    "boundary-non-interrupting": (boundary(False), False),
    "event-subprocess-interrupting": (event_subprocess(True), True),
    "event-subprocess-non-interrupting": (event_subprocess(False), False),
    "compensation-interrupting": (beside_compensation(event_subprocess(True)), True),
    "compensation-non-interrupting": (
        beside_compensation(event_subprocess(False)),
        False,
    ),
}


@pytest.fixture
def actor(session):
    return seed_actor(session, "messages")


def subscriptions(session: Session, instance_id: int) -> list[str]:
    return list(
        session.scalars(
            select(MessageSubscriptionModel.message_name).where(
                MessageSubscriptionModel.process_instance_id == instance_id
            )
        )
    )


@pytest.mark.parametrize("variant", VARIANTS)
def test_message_is_delivered_after_restart(engine, session, actor, variant):
    xml, interrupting = VARIANTS[variant]
    instance = start(session, actor, deploy(session, actor, xml), 17)
    instance_id = instance.id
    assert subscriptions(session, instance_id) == ["Payment received"]
    session.commit()

    with Session(engine) as restarted:
        receipt = api.execute_command(restarted, message(actor, "first", 17))
        assert (receipt.outcome, receipt.process_instance_id) == (
            "delivered",
            instance_id,
        )
        delivered = restarted.get(ProcessInstanceModel, instance_id)
        if interrupting:
            # The activity or scope was interrupted: nothing is left to wait for.
            assert delivered.status == "complete"
            assert subscriptions(restarted, instance_id) == []
            with pytest.raises(api.NotFoundError):
                api.execute_command(restarted, message(actor, "second", 17))
        else:
            # The user task is still open and the event keeps listening.
            assert delivered.status == "user_input_required"
            assert subscriptions(restarted, instance_id) == ["Payment received"]
            again = api.execute_command(restarted, message(actor, "second", 17))
            assert again.outcome == "delivered"
            assert subscriptions(restarted, instance_id) == ["Payment received"]
        restarted.commit()


@pytest.mark.parametrize("variant", VARIANTS)
def test_suspended_instance_receives_after_resume(session, actor, variant):
    xml, _ = VARIANTS[variant]
    instance = start(session, actor, deploy(session, actor, xml), 17)
    ids = {
        "tenant_id": actor[0],
        "user_id": actor[1],
        "process_instance_id": instance.id,
    }
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, message(actor, "while-suspended", 17))
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    receipt = api.execute_command(session, message(actor, "after-resume", 17))
    assert receipt.outcome == "delivered"


@pytest.mark.parametrize("variant", VARIANTS)
def test_correlation_key_selects_the_instance(session, actor, variant):
    xml, _ = VARIANTS[variant]
    definition = deploy(session, actor, xml)
    start(session, actor, definition, 17, region="east")
    west = start(session, actor, definition, 17)
    receipt = api.execute_command(session, message(actor, "west", 17))
    assert receipt.process_instance_id == west.id


def test_completed_activity_stops_its_boundary_listening(session, actor):
    xml, _ = VARIANTS["boundary-non-interrupting"]
    instance = start(session, actor, deploy(session, actor, xml), 17)
    item = api.get_pending_tasks(session, tenant_id=actor[0], user_id=actor[1])[0]
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(session, api.CompleteTaskCommand(actor[0], item.id, actor[1]))
    assert instance.status == "complete"
    assert subscriptions(session, instance.id) == []


@pytest.mark.parametrize(
    "invalid",
    [
        # Message starts outside an event subprocess.
        model(
            '<subProcess id="plain"><startEvent id="payment_catch">'
            f"{DEFINITION}</startEvent></subProcess>"
        ),
        # Boundary attached to nothing in its scope.
        boundary(True).replace('attachedToRef="work"', 'attachedToRef="missing"'),
        # Event subprocess start without a complete correlation key.
        event_subprocess(True).replace(SUBSCRIPTION, ""),
    ],
)
def test_unsupported_message_contexts_are_rejected(session, actor, invalid):
    with pytest.raises(api.ValidationError):
        deploy(session, actor, invalid)


@pytest.mark.parametrize("interrupting", [True, False])
def test_event_subprocess_handler_sees_data_entered_after_start(
    session, actor, interrupting
):
    """Correlation and the handler both use values a form saved mid-process."""
    xml = model(
        '<startEvent id="start"/><userTask id="register"/><userTask id="work"/>'
        '<endEvent id="end"/>'
        '<sequenceFlow id="f1" sourceRef="start" targetRef="register"/>'
        '<sequenceFlow id="f2" sourceRef="register" targetRef="work"/>'
        '<sequenceFlow id="f3" sourceRef="work" targetRef="end"/>'
        '<subProcess id="payment_handler" triggeredByEvent="true">'
        f'<startEvent id="payment_catch" isInterrupting="{str(interrupting).lower()}">'
        f"{DEFINITION}</startEvent>"
        '<scriptTask id="check"><script>assert region == "north"</script></scriptTask>'
        '<endEvent id="paid"/>'
        '<sequenceFlow id="to_check" sourceRef="payment_catch" targetRef="check"/>'
        '<sequenceFlow id="to_paid" sourceRef="check" targetRef="paid"/>'
        "</subProcess>"
    )
    instance = start(session, actor, deploy(session, actor, xml), 17)
    item = api.get_pending_tasks(session, tenant_id=actor[0], user_id=actor[1])[0]
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            actor[0], item.id, actor[1], task_payload={"region": "north"}
        ),
    )
    receipt = api.execute_command(session, message(actor, "north", 17, "north"))
    assert receipt.outcome == "delivered"
    assert instance.status == ("complete" if interrupting else "user_input_required")


def test_no_new_event_subprocess_while_the_scope_is_completing(session, actor):
    """BPMN 2.0 section 13.4.4: a completing parent starts no new event subprocesses."""
    xml = model(
        MAIN + '<subProcess id="payment_handler" triggeredByEvent="true">'
        '<startEvent id="payment_catch" isInterrupting="false">'
        f"{DEFINITION}</startEvent>"
        '<userTask id="handle"/><endEvent id="paid"/>'
        '<sequenceFlow id="to_handle" sourceRef="payment_catch" targetRef="handle"/>'
        '<sequenceFlow id="to_paid" sourceRef="handle" targetRef="paid"/>'
        "</subProcess>"
    )
    instance = start(session, actor, deploy(session, actor, xml), 17)
    assert (
        api.execute_command(session, message(actor, "first", 17)).outcome == "delivered"
    )

    def complete(name):
        item = next(
            item
            for item in api.get_pending_tasks(
                session, tenant_id=actor[0], user_id=actor[1]
            )
            if item.task_name == name
        )
        api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
        api.execute_command(
            session, api.CompleteTaskCommand(actor[0], item.id, actor[1])
        )

    # The main flow ends while the handler still runs: the process is completing.
    complete("work")
    assert instance.status == "user_input_required"
    assert subscriptions(session, instance.id) == []
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, message(actor, "while-completing", 17))
    complete("handle")
    assert instance.status == "complete"


def _complete(session, actor, name, **payload):
    item = next(
        item
        for item in api.get_pending_tasks(session, tenant_id=actor[0], user_id=actor[1])
        if item.task_name == name
    )
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            actor[0], item.id, actor[1], task_payload=payload or None
        ),
    )


def test_event_subprocess_with_mixed_start_modes_is_rejected(session, actor):
    """Spiff allows one start per event subprocess: no sibling can interrupt."""
    xml = model(
        MAIN + '<subProcess id="payment_handler" triggeredByEvent="true">'
        '<startEvent id="payment_catch" isInterrupting="false">'
        f"{DEFINITION}</startEvent>"
        '<startEvent id="other_catch"/>'
        '<endEvent id="paid"/>'
        '<sequenceFlow id="to_paid" sourceRef="payment_catch" targetRef="paid"/>'
        '<sequenceFlow id="other_to_paid" sourceRef="other_catch" targetRef="paid"/>'
        "</subProcess>"
    )
    with pytest.raises(Exception, match="Exactly one start event"):
        start(session, actor, deploy(session, actor, xml), 17)


def test_event_subprocess_handler_leaves_other_branches_data_alone(session, actor):
    """Seeding the handler must not overwrite branch-local values elsewhere."""
    xml = model(
        '<startEvent id="start"/>'
        '<scriptTask id="set_local"><script>region = "local"</script></scriptTask>'
        '<userTask id="work"/><endEvent id="end"/>'
        '<sequenceFlow id="f1" sourceRef="start" targetRef="set_local"/>'
        '<sequenceFlow id="f2" sourceRef="set_local" targetRef="work"/>'
        '<sequenceFlow id="f3" sourceRef="work" targetRef="end"/>'
        '<subProcess id="payment_handler" triggeredByEvent="true">'
        '<startEvent id="payment_catch" isInterrupting="false">'
        f"{DEFINITION}</startEvent>"
        '<userTask id="handle"/><endEvent id="paid"/>'
        '<sequenceFlow id="to_handle" sourceRef="payment_catch" targetRef="handle"/>'
        '<sequenceFlow id="to_paid" sourceRef="handle" targetRef="paid"/>'
        "</subProcess>"
    )
    instance = start(session, actor, deploy(session, actor, xml), 17)
    receipt = api.execute_command(session, message(actor, "pay", 17))
    assert receipt.outcome == "delivered"
    workflow = _restore_workflow(instance.workflow_state_json)
    (work,) = workflow.get_tasks(spec_name="work")
    (handle,) = workflow.get_tasks(spec_name="handle")
    assert work.data["region"] == "local"
    assert handle.data["region"] == "west"
