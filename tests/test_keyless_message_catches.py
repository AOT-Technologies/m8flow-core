#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Message events without a correlation key, delivered by process instance ID."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import (
    MessageDeliveryReceiptModel,
    MessageSubscriptionModel,
    ProcessInstanceModel,
)
from m8flow_core.services.tenant_users import verified_tenant_members_scope
from m8flow_core.services.workflow_engine import _restore_workflow
from test_message_correlation import BPMN as KEYED
from test_message_correlation import message as keyed_message
from test_message_correlation import start as start_keyed
from test_signal_publication import deploy, seed_actor

NAME = "Certificat Reçu"
DEFINITION = '<messageEventDefinition messageRef="certificate"/>'
START = '<startEvent id="start"/>'
END = '<endEvent id="end"/>'


def flow(source: str, target: str) -> str:
    return (
        f'<sequenceFlow id="{source}_{target}" '
        f'sourceRef="{source}" targetRef="{target}"/>'
    )


def catch(identifier: str = "wait") -> str:
    return (
        f'<intermediateCatchEvent id="{identifier}" name="Certificate">'
        f"{DEFINITION}</intermediateCatchEvent>"
    )


def model(body: str, *, variable: bool = True, process: str = "certificates") -> str:
    target = (
        "<extensionElements><spiffworkflow:messageVariable>received"
        "</spiffworkflow:messageVariable></extensionElements>"
        if variable
        else ""
    )
    return (
        '<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        'targetNamespace="urn:certificates">'
        f'<message id="certificate" name="{NAME}">{target}</message>'
        f'<process id="{process}" isExecutable="true">{body}</process></definitions>'
    )


WORK = START + '<userTask id="work"/>' + END + flow("start", "work")
WORK += flow("work", "end")
# A failed assert puts the instance into error, so it checks the whole payload.
CHECK = (
    '<scriptTask id="check"><script>'
    "assert received == {'certificateNo': 'C-889'}</script></scriptTask>"
)


def boundary(interrupting: bool) -> str:
    return (
        WORK
        + '<boundaryEvent id="caught" attachedToRef="work" '
        + f'cancelActivity="{str(interrupting).lower()}">{DEFINITION}</boundaryEvent>'
        + CHECK
        + '<endEvent id="handled"/>'
        + flow("caught", "check")
        + flow("check", "handled")
    )


def event_subprocess(interrupting: bool) -> str:
    return (
        WORK
        + '<subProcess id="handler" triggeredByEvent="true">'
        + f'<startEvent id="caught" isInterrupting="{str(interrupting).lower()}">'
        + f"{DEFINITION}</startEvent>"
        + CHECK
        + '<endEvent id="handled"/>'
        + flow("caught", "check")
        + flow("check", "handled")
        + "</subProcess>"
    )


CATCH = START + catch() + CHECK + END + flow("start", "wait") + flow("wait", "check")
CATCH += flow("check", "end")
RECEIVE = CATCH.replace(catch(), '<receiveTask id="wait" messageRef="certificate"/>')
VARIANTS = {
    "catch": (CATCH, True),
    "boundary-interrupting": (boundary(True), True),
    "boundary-non-interrupting": (boundary(False), False),
    "event-subprocess-interrupting": (event_subprocess(True), True),
    "event-subprocess-non-interrupting": (event_subprocess(False), False),
}


@pytest.fixture
def actor(session):
    return seed_actor(session, "certificates")


def start(session, actor, xml, **kwargs) -> ProcessInstanceModel:
    identifier = f"model-{abs(hash(xml))}"
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=deploy(session, actor, xml, identifier).id,
            process_initiator_id=actor[1],
            **kwargs,
        ),
    )


def request(actor, instance_id=None, delivery_id="certificate-1", **kwargs):
    return api.CorrelateMessageCommand(
        actor[0],
        NAME,
        actor[1],
        delivery_id,
        {"certificateNo": "C-889"},
        process_instance_id=instance_id,
        **kwargs,
    )


def waits(session: Session, instance: ProcessInstanceModel) -> list[str]:
    return list(
        session.scalars(
            select(MessageSubscriptionModel.task_guid).where(
                MessageSubscriptionModel.m8f_tenant_id == instance.m8f_tenant_id,
                MessageSubscriptionModel.process_instance_id == instance.id,
            )
        )
    )


def open_tasks(session, actor):
    return api.get_pending_tasks(session, tenant_id=actor[0], user_id=actor[1])


def complete_task(session, actor):
    item = open_tasks(session, actor)[0]
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(session, api.CompleteTaskCommand(actor[0], item.id, actor[1]))


def lifecycle(actor, instance) -> dict:
    return {
        "tenant_id": actor[0],
        "user_id": actor[1],
        "process_instance_id": instance.id,
    }


def refused(session, command, error, text) -> None:
    """The request fails and its delivery ID stays free."""
    with pytest.raises(error, match=text):
        api.execute_command(session, command)
    receipt = MessageDeliveryReceiptModel
    saved = select(func.count()).where(
        receipt.m8f_tenant_id == command.tenant_id,
        receipt.delivery_id == command.delivery_id,
    )
    assert session.scalar(saved) == 0


@pytest.mark.parametrize("variant", VARIANTS)
def test_instance_id_selects_the_wait_after_restart(engine, session, actor, variant):
    body, interrupting = VARIANTS[variant]
    target, other = (start(session, actor, model(body)) for _ in range(2))
    target_id, other_id = target.id, other.id
    session.commit()

    with Session(engine) as restarted:
        first = api.execute_command(restarted, request(actor, target_id))
        assert (first.outcome, first.process_instance_id) == ("delivered", target_id)
        target = restarted.get(ProcessInstanceModel, target_id)
        other = restarted.get(ProcessInstanceModel, other_id)
        assert len(waits(restarted, other)) == 1
        again = request(actor, target_id, "certificate-2")
        if interrupting:
            assert target.status == "complete"
            assert waits(restarted, target) == []
            refused(restarted, again, api.InvalidStateError, "is not active")
        else:
            assert target.status == "user_input_required"
            second = api.execute_command(restarted, again)
            assert (second.outcome, len(waits(restarted, target))) == ("delivered", 1)
            handled = [
                task
                for task in _restore_workflow(target.workflow_state_json).get_tasks()
                if task.task_spec.name == "check" and task.state == TaskState.COMPLETED
            ]
            assert len(handled) == 2
        # The user task is cancelled by an interrupting event and stays otherwise.
        expected = {other_id} if interrupting else {target_id, other_id}
        if variant != "catch":
            assert {
                item.process_instance_id for item in open_tasks(restarted, actor)
            } == expected


@pytest.mark.parametrize("variant", VARIANTS)
def test_message_name_alone_is_refused(session, actor, variant):
    instance = start(session, actor, model(VARIANTS[variant][0]))
    needs_id = "This message needs processInstanceId"
    refused(session, request(actor), api.ValidationError, needs_id)
    by_definition = request(
        actor, process_definition_id=instance.bpmn_process_definition_id
    )
    refused(session, by_definition, api.ValidationError, needs_id)
    # The same delivery ID is still usable once the instance is named.
    receipt = api.execute_command(session, request(actor, instance.id))
    assert receipt.outcome == "delivered"


def test_keyless_waits_do_not_disturb_receive_tasks_or_keyed_catches(session, actor):
    keyless = start(session, actor, model(CATCH))
    receive = start(session, actor, model(RECEIVE))
    receipt = api.execute_command(session, request(actor))
    assert receipt.process_instance_id == receive.id

    same_name = model(CATCH).replace(NAME, "Payment received")
    start(session, actor, same_name)
    keyed = start_keyed(session, actor, deploy(session, actor, KEYED, "keyed"), 17)
    receipt = api.execute_command(session, keyed_message(actor, "keyed", 17))
    assert receipt.process_instance_id == keyed.id
    assert len(waits(session, keyless)) == 1


def test_unknown_foreign_and_mismatched_instances_look_the_same(session, actor):
    other = seed_actor(session, "other")
    foreign = start(session, other, model(CATCH))
    instance = start(session, actor, model(CATCH))
    definition_id = instance.bpmn_process_definition_id
    text = "^No waiting message subscription matches$"
    for command in (
        request(actor, foreign.id),
        request(actor, 2**31 - 1),
        request(actor, instance.id, process_definition_id=definition_id + 1000),
        request(actor, instance.id, collaboration_correlation_key="group"),
    ):
        refused(session, command, api.NotFoundError, text)
    # Another tenant's wait is not hinted at either.
    empty = seed_actor(session, "empty")
    refused(session, request(empty), api.NotFoundError, text)
    assert len(waits(session, foreign)) == len(waits(session, instance)) == 1
    selected = request(actor, instance.id, process_definition_id=definition_id)
    assert api.execute_command(session, selected).outcome == "delivered"


@pytest.mark.parametrize("value", [0, -1, True, "1", 2**31])
def test_instance_id_must_be_a_positive_integer(session, actor, value):
    refused(session, request(actor, value), api.ValidationError, "positive integers")


@pytest.mark.parametrize("value", ["", " ", "x" * 256, "a\0b"])
def test_blank_or_long_identifiers_are_rejected(session, actor, value):
    for field in ("delivery_id", "message_name"):
        with pytest.raises(api.ValidationError, match="at most 255 characters"):
            api.execute_command(session, replace(request(actor, 1), **{field: value}))


@pytest.mark.parametrize("payload", [None, [], "text", 1])
def test_payload_must_be_an_object(session, actor, payload):
    command = replace(request(actor, 1), payload=payload)
    refused(session, command, api.ValidationError, "JSON object")


@pytest.mark.parametrize("variant", VARIANTS)
def test_suspended_instance_receives_after_resume(session, actor, variant):
    instance = start(session, actor, model(VARIANTS[variant][0]))
    ids = lifecycle(actor, instance)
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    command = request(actor, instance.id)
    refused(session, command, api.InvalidStateError, "is suspended$")
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    assert api.execute_command(session, command).outcome == "delivered"


def test_terminated_instance_is_not_active(session, actor):
    instance = start(session, actor, model(CATCH))
    ids = lifecycle(actor, instance)
    api.execute_command(session, api.TerminateProcessInstanceCommand(**ids))
    command = request(actor, instance.id)
    refused(session, command, api.InvalidStateError, "is not active$")


def test_instance_in_error_is_refused(session, actor):
    instance = start(session, actor, model(CATCH))
    wrong = replace(request(actor, instance.id, "wrong"), payload={"bad": 1})
    assert api.execute_command(session, wrong).outcome == "workflow_error"
    command = request(actor, instance.id)
    refused(session, command, api.InvalidStateError, "is in error$")


def test_message_before_the_wait_is_not_held(session, actor):
    body = START + '<userTask id="work"/>' + catch() + END
    body += flow("start", "work") + flow("work", "wait") + flow("wait", "end")
    instance = start(session, actor, model(body))
    command = request(actor, instance.id)
    text = f"Process instance {instance.id} is not waiting for message 'Certificat"
    refused(session, command, api.InvalidStateError, text)
    complete_task(session, actor)
    assert instance.status == "waiting"
    assert api.execute_command(session, command).outcome == "delivered"


def test_cancelled_wait_is_retired(session, actor):
    # The boundary's wait ends with its task; the next task has none.
    body = (
        boundary(True)
        .replace(flow("work", "end"), flow("work", "later") + flow("later", "end"))
        .replace(END, '<userTask id="later"/>' + END)
    )
    instance = start(session, actor, model(body))
    assert len(waits(session, instance)) == 1
    complete_task(session, actor)
    assert waits(session, instance) == []
    command = request(actor, instance.id)
    refused(session, command, api.InvalidStateError, "is not waiting for message")


def test_wait_cancelled_by_a_winning_boundary_is_retired(session, actor):
    body = (
        START
        + '<subProcess id="inner"><startEvent id="inner_start"/>'
        + catch()
        + '<endEvent id="inner_end"/>'
        + flow("inner_start", "wait")
        + flow("wait", "inner_end")
        + "</subProcess>"
        + '<boundaryEvent id="cancelled" attachedToRef="inner">'
        + '<messageEventDefinition messageRef="cancel"/></boundaryEvent>'
        + '<userTask id="close"/><endEvent id="closed"/>'
        + END
        + flow("start", "inner")
        + flow("inner", "end")
        + flow("cancelled", "close")
        + flow("close", "closed")
    )
    cancel = '<message id="cancel" name="Cancel"/><process '
    instance = start(session, actor, model(body).replace("<process ", cancel, 1))
    assert len(waits(session, instance)) == 2
    winner = replace(request(actor, instance.id, "cancel"), message_name="Cancel")
    assert api.execute_command(session, winner).outcome == "delivered"
    assert waits(session, instance) == []
    command = request(actor, instance.id)
    refused(session, command, api.InvalidStateError, "is not waiting for message")


PARALLEL = (
    START
    + '<parallelGateway id="split"/><parallelGateway id="join"/>'
    + catch("one")
    + catch("two")
    + END
    + flow("start", "split")
    + "".join(flow("split", name) + flow(name, "join") for name in ("one", "two"))
    + flow("join", "end")
)
MULTI_INSTANCE = (
    START
    + '<subProcess id="each"><multiInstanceLoopCharacteristics>'
    + "<loopCardinality>2</loopCardinality></multiInstanceLoopCharacteristics>"
    + '<startEvent id="each_start"/>'
    + catch()
    + '<endEvent id="each_end"/>'
    + flow("each_start", "wait")
    + flow("wait", "each_end")
    + "</subProcess>"
    + END
    + flow("start", "each")
    + flow("each", "end")
)
HANDLER_AND_CATCH = event_subprocess(False).replace(
    '<userTask id="work"/>', catch("work")
)


@pytest.mark.parametrize(
    "body",
    [PARALLEL, MULTI_INSTANCE, HANDLER_AND_CATCH],
    ids=["parallel", "multi-instance", "event-subprocess-and-catch"],
)
def test_two_waits_in_one_instance_are_ambiguous(session, actor, body):
    instance = start(session, actor, model(body))
    before = instance.workflow_state_json
    assert len(waits(session, instance)) == 2
    refused(
        session,
        request(actor, instance.id),
        api.AmbiguousMessageCorrelationError,
        "More than one",
    )
    assert instance.workflow_state_json == before


def test_each_pass_of_a_loop_needs_its_own_message(session, actor):
    body = (
        START
        + '<exclusiveGateway id="again"/>'
        + catch()
        + '<userTask id="work"/><exclusiveGateway id="done" default="done_end"/>'
        + END
        + flow("start", "again")
        + flow("again", "wait")
        + flow("wait", "work")
        + flow("work", "done")
        + '<sequenceFlow id="back" sourceRef="done" targetRef="again">'
        + "<conditionExpression>True</conditionExpression></sequenceFlow>"
        + flow("done", "end")
    )
    instance = start(session, actor, model(body))
    first_wait = waits(session, instance)
    first = api.execute_command(session, request(actor, instance.id))
    complete_task(session, actor)
    second_wait = waits(session, instance)
    assert len(second_wait) == 1 and second_wait != first_wait
    # A retry of the old message returns its receipt and leaves the new wait.
    assert api.execute_command(session, request(actor, instance.id)) is first
    assert waits(session, instance) == second_wait
    second = api.execute_command(session, request(actor, instance.id, "second"))
    assert second.task_guid == second_wait[0]


def test_parent_instance_id_finds_a_catch_in_a_called_process(session, actor):
    child = model(CATCH, process="child")
    parent = model(
        START
        + '<callActivity id="call" calledElement="child"/>'
        + END
        + flow("start", "call")
        + flow("call", "end")
    )
    instance = start(
        session,
        actor,
        parent,
        call_activity_resolver=lambda context: api.CallActivityDefinition(
            context.called_element, child
        ),
    )
    refused(session, request(actor), api.ValidationError, "needs processInstanceId")
    receipt = api.execute_command(session, request(actor, instance.id))
    assert (receipt.outcome, instance.status) == ("delivered", "complete")


def test_delivery_id_is_idempotent_and_bound_to_its_inputs(session, actor):
    body = VARIANTS["boundary-non-interrupting"][0]
    target, other = (start(session, actor, model(body)) for _ in range(2))
    command = request(actor, target.id)
    receipt = api.execute_command(session, command)
    state = target.workflow_state_json
    assert api.execute_command(session, command) is receipt
    assert target.workflow_state_json == state
    for changed in (
        replace(command, payload={"certificateNo": "other"}),
        replace(command, message_name="other"),
        replace(command, process_instance_id=other.id),
        replace(command, process_instance_id=None),
    ):
        with pytest.raises(api.MessageDeliveryConflictError):
            api.execute_command(session, changed)


@pytest.mark.parametrize("same_id", [True, False])
def test_concurrent_requests_deliver_once(engine, session, actor, same_id):
    instance_id = start(session, actor, model(CATCH)).id
    session.commit()
    barrier = Barrier(2)

    def deliver(delivery_id):
        with Session(engine) as worker, worker.begin():
            barrier.wait(timeout=10)
            try:
                command = request(actor, instance_id, delivery_id)
                return api.execute_command(worker, command).outcome
            except api.BpmnCoreError as exc:
                return type(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = ["first", "first" if same_id else "second"]
        results = [
            future.result(timeout=20)
            for future in [pool.submit(deliver, value) for value in ids]
        ]
    loser = "delivered" if same_id else api.InvalidStateError
    assert sorted(results, key=str) == sorted(["delivered", loser], key=str)
    session.expire_all()
    receipts = select(func.count()).select_from(MessageDeliveryReceiptModel)
    assert session.scalar(receipts) == 1


def test_payload_without_a_message_variable_is_dropped(session, actor):
    body = CATCH.replace(CHECK, '<userTask id="check"/>')
    instance = start(session, actor, model(body, variable=False))
    receipt = api.execute_command(session, request(actor, instance.id))
    assert receipt.outcome == "delivered"
    assert instance.status == "user_input_required"
    assert "C-889" not in instance.workflow_state_json


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("reference", ["", ' messageRef=""', ' messageRef=" "'])
def test_event_without_a_message_is_named(session, actor, variant, reference):
    body = VARIANTS[variant][0].replace(' messageRef="certificate"', reference)
    label = "Certificate" if variant == "catch" else "caught"
    with pytest.raises(
        api.ValidationError,
        match=f"^Message event '{label}' has no message; select one$",
    ):
        deploy(session, actor, model(body))


@pytest.mark.parametrize("name", ["", "  ", "x" * 256])
def test_message_needs_a_usable_name(session, actor, name):
    xml = model(CATCH).replace(f'name="{NAME}"', f'name="{name}"')
    with pytest.raises(api.ValidationError, match="named BPMN message"):
        deploy(session, actor, xml)


def test_unsupported_message_throw_is_named(session, actor):
    xml = model(CATCH.replace("intermediateCatchEvent", "intermediateThrowEvent"))
    with pytest.raises(api.ValidationError, match="'Certificate' is not supported"):
        deploy(session, actor, xml)


def test_partly_declared_key_is_still_rejected(session, actor):
    for broken in (
        KEYED.replace('correlationKeyRef="tns:payment_key"', 'correlationKeyRef="x"'),
        KEYED[: KEYED.index("    <correlationSubscription")]
        + KEYED[KEYED.index("  </process>") :],
    ):
        assert broken != KEYED
        with pytest.raises(api.ValidationError, match="correlation"):
            deploy(session, actor, broken)


def test_gateway_branch_is_still_rejected(session, actor):
    body = PARALLEL.replace(
        '<parallelGateway id="split"/>', '<eventBasedGateway id="split"/>'
    )
    with pytest.raises(api.ValidationError, match="Event-based gateways cannot target"):
        deploy(session, actor, model(body))


def test_caller_without_the_permission_is_denied(session, actor):
    instance = start(session, actor, model(CATCH))
    # A member of the tenant who holds no role there.
    member = seed_actor(session, "member-home")[1]
    command = replace(request(actor, instance.id), user_id=member)
    with verified_tenant_members_scope(actor[0], (member,)):
        refused(session, command, api.AuthorizationError, "message.correlate")
