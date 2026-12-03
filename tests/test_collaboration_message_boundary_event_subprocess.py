#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Message Flows that target Boundary Events and event subprocess starts."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.process_instance import ProcessInstanceModel
from test_collaboration import NOW, _complete, _deploy, _jobs, _start, _tenant

DEFINITION = '<bpmn:messageEventDefinition messageRef="Ping"/>'
HANDLER = (
    '<bpmn:endEvent id="Handled"/>'
    '<bpmn:sequenceFlow id="ToHandled" sourceRef="Catch" targetRef="Handled"/>'
)


def collaboration(catch: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"'
        ' id="Defs" targetNamespace="urn:m8flow:ping">'
        '<bpmn:message id="Ping" name="Ping"/>'
        '<bpmn:collaboration id="PingCollaboration">'
        '<bpmn:participant id="SenderPool" processRef="Sender"/>'
        '<bpmn:participant id="ReceiverPool" processRef="Receiver"/>'
        '<bpmn:messageFlow id="PingFlow" sourceRef="Send" targetRef="Catch"'
        ' messageRef="Ping"/>'
        "</bpmn:collaboration>"
        '<bpmn:process id="Sender" isExecutable="true">'
        '<bpmn:startEvent id="SenderStart"/><bpmn:userTask id="Approve"/>'
        f'<bpmn:endEvent id="Send">{DEFINITION}</bpmn:endEvent>'
        '<bpmn:sequenceFlow id="S1" sourceRef="SenderStart" targetRef="Approve"/>'
        '<bpmn:sequenceFlow id="S2" sourceRef="Approve" targetRef="Send"/>'
        "</bpmn:process>"
        '<bpmn:process id="Receiver" isExecutable="true">'
        '<bpmn:startEvent id="ReceiverStart"/><bpmn:userTask id="Work"/>'
        '<bpmn:endEvent id="ReceiverEnd"/>'
        '<bpmn:sequenceFlow id="R1" sourceRef="ReceiverStart" targetRef="Work"/>'
        '<bpmn:sequenceFlow id="R2" sourceRef="Work" targetRef="ReceiverEnd"/>'
        f"{catch}</bpmn:process></bpmn:definitions>"
    )


def boundary(interrupting: bool) -> str:
    return collaboration(
        f'<bpmn:boundaryEvent id="Catch" attachedToRef="Work" '
        f'cancelActivity="{str(interrupting).lower()}">{DEFINITION}'
        "</bpmn:boundaryEvent>" + HANDLER
    )


def event_subprocess(interrupting: bool) -> str:
    return collaboration(
        '<bpmn:subProcess id="Handler" triggeredByEvent="true">'
        f'<bpmn:startEvent id="Catch" isInterrupting="{str(interrupting).lower()}">'
        f"{DEFINITION}</bpmn:startEvent>{HANDLER}</bpmn:subProcess>"
    )


VARIANTS = {
    "boundary-interrupting": (boundary(True), True),
    "boundary-non-interrupting": (boundary(False), False),
    "event-subprocess-interrupting": (event_subprocess(True), True),
    "event-subprocess-non-interrupting": (event_subprocess(False), False),
}


def send(session, definition, user_id) -> None:
    sender = _start(session, definition, user_id, "Sender")
    _complete(session, sender, user_id)
    assert sender.status == "complete"


@pytest.mark.parametrize("variant", VARIANTS)
def test_routes_flow_to_catch_kind(session, variant):
    xml, _ = VARIANTS[variant]
    definition = _deploy(session, _tenant(session), source=xml)
    (flow,) = definition.collaboration_metadata["message_flows"]
    expected = "boundary" if variant.startswith("boundary") else "event_subprocess"
    assert flow["target_kind"] == expected


@pytest.mark.parametrize("variant", VARIANTS)
def test_message_flow_is_delivered_after_restart(engine, session, variant):
    xml, interrupting = VARIANTS[variant]
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=xml)
    receiver = _start(session, definition, user_id, "Receiver")
    receiver_id = receiver.id
    send(session, definition, user_id)
    session.commit()

    with Session(engine) as restarted:
        assert api.run_due_scheduler_jobs(restarted, tenant_id="orders", now=NOW) == 1
        delivered = restarted.get(ProcessInstanceModel, receiver_id)
        if interrupting:
            assert delivered.status == "complete"
        else:
            assert delivered.status == "user_input_required"
            definition = restarted.merge(definition)
            send(restarted, definition, user_id)
            assert api.run_due_scheduler_jobs(restarted, now=NOW) == 1
            assert delivered.status == "user_input_required"
        restarted.commit()


@pytest.mark.parametrize("variant", VARIANTS)
def test_suspended_receiver_gets_the_message_after_resume(session, variant):
    xml, _ = VARIANTS[variant]
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=xml)
    receiver = _start(session, definition, user_id, "Receiver")
    ids = {
        "tenant_id": "orders",
        "process_instance_id": receiver.id,
        "user_id": user_id,
    }
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    send(session, definition, user_id)
    assert api.run_due_scheduler_jobs(session, now=NOW) == 0
    assert _jobs(session)[0].payload_json["delivery_status"] == "waiting_for_recipient"
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    assert api.run_due_scheduler_jobs(session, now=NOW + timedelta(seconds=5)) == 1
    assert _jobs(session) == []


def test_no_new_event_subprocess_while_the_receiver_is_completing(session):
    """BPMN 2.0 section 13.4.4: a completing parent starts no new event subprocesses."""
    user_id = _tenant(session)
    xml = collaboration(
        '<bpmn:subProcess id="Handler" triggeredByEvent="true">'
        '<bpmn:startEvent id="Catch" isInterrupting="false">'
        f"{DEFINITION}</bpmn:startEvent>"
        '<bpmn:userTask id="Handle"/><bpmn:endEvent id="Handled"/>'
        '<bpmn:sequenceFlow id="ToHandle" sourceRef="Catch" targetRef="Handle"/>'
        '<bpmn:sequenceFlow id="ToHandled" sourceRef="Handle" targetRef="Handled"/>'
        "</bpmn:subProcess>"
    )
    definition = _deploy(session, user_id, source=xml)
    receiver = _start(session, definition, user_id, "Receiver")
    send(session, definition, user_id)
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    # Finish the main flow while the handler still runs: the receiver is completing.
    work = next(
        item
        for item in api.get_pending_tasks(session, tenant_id="orders", user_id=user_id)
        if item.process_instance_id == receiver.id and item.task_name == "Work"
    )
    api.execute_command(session, api.ClaimTaskCommand("orders", work.id, user_id))
    api.execute_command(session, api.CompleteTaskCommand("orders", work.id, user_id))
    assert receiver.status == "user_input_required"
    send(session, definition, user_id)
    assert api.run_due_scheduler_jobs(session, now=NOW + timedelta(seconds=5)) == 0
    assert _jobs(session)[0].payload_json["delivery_status"] == "waiting_for_recipient"
    _complete(session, receiver, user_id)
    assert receiver.status == "complete"


NESTED = {
    "boundary-in-subprocess": (
        '<bpmn:subProcess id="Stage"><bpmn:userTask id="Review"/>'
        f'<bpmn:boundaryEvent id="Catch" attachedToRef="Review">{DEFINITION}'
        "</bpmn:boundaryEvent>" + HANDLER + "</bpmn:subProcess>"
    ),
    "event-subprocess-in-subprocess": (
        '<bpmn:subProcess id="Stage">'
        '<bpmn:subProcess id="Handler" triggeredByEvent="true">'
        f'<bpmn:startEvent id="Catch">{DEFINITION}</bpmn:startEvent>{HANDLER}'
        "</bpmn:subProcess></bpmn:subProcess>"
    ),
}


@pytest.mark.parametrize("variant", NESTED)
def test_rejects_message_flow_to_nested_catch(session, variant):
    with pytest.raises(api.ValidationError, match="top level of its participant"):
        _deploy(session, _tenant(session), source=collaboration(NESTED[variant]))
