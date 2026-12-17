# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0

"""External receive-task delivery and maintenance of persisted legacy waits."""

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest
from lxml import etree
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.message_upgrade import reindex_message_subscriptions
from m8flow_core.models import (
    MessageDeliveryReceiptModel,
    MessageSubscriptionModel,
    WorkItemModel,
)
from m8flow_core.services.message_model import read_message_catches
from m8flow_core.services.workflow_engine import _restore_workflow
from m8flow_core.services.workflow_state import _persist_workflow_recovery_state
from test_signal_publication import deploy, seed_actor

FIXTURES = Path(__file__).parent / "fixtures" / "receive_tasks"
PARENT = (FIXTURES.parent / "simple-call-activity.bpmn").read_text(encoding="utf-8")
SIMPLE = (FIXTURES / "row47b-receive-task-simple.bpmn").read_text(encoding="utf-8")
CORRELATED = (FIXTURES / "row47-receive-task-correlation.bpmn").read_text(
    encoding="utf-8"
)


@pytest.fixture
def actor(session):
    return seed_actor(session, "receives")


@pytest.fixture
def mixed_receive_xml():
    return (
        CORRELATED.replace(
            "<bpmn:correlationProperty ",
            '<bpmn:message id="Message_status" name="Status update" />\n'
            "  <bpmn:correlationProperty ",
            1,
        )
        .replace(
            '<bpmn:scriptTask id="Task_paid"',
            '<bpmn:receiveTask id="Task_status" messageRef="Message_status">'
            "<bpmn:extensionElements>"
            "<spiffworkflow:messageVariable>status_update</spiffworkflow:messageVariable>"
            "</bpmn:extensionElements></bpmn:receiveTask>\n"
            '    <bpmn:scriptTask id="Task_paid"',
            1,
        )
        .replace(
            'sourceRef="Task_receive" targetRef="Task_paid" />',
            'sourceRef="Task_receive" targetRef="Task_status" />\n'
            '    <bpmn:sequenceFlow id="Flow_status_paid" '
            'sourceRef="Task_status" targetRef="Task_paid" />',
            1,
        )
    )


def start(session, actor, definition, order=None, *, resolver=None):
    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=definition.id,
            process_initiator_id=actor[1],
            call_activity_resolver=resolver,
        ),
    )
    if order is not None:
        item = session.scalar(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instance.id
            )
        )
        assert item is not None
        api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
        api.execute_command(
            session,
            api.CompleteTaskCommand(
                actor[0], item.id, actor[1], task_payload={"order_id": str(order)}
            ),
        )
    assert instance.status == "waiting"
    return instance


def message(actor, delivery_id="payment", order=None, **selectors):
    return api.CorrelateMessageCommand(
        actor[0],
        "row47b Payment received" if order is None else "row47 Payment received",
        actor[1],
        delivery_id,
        {"payment": {"orderId": order, "amount": 300}},
        **selectors,
    )


def data(instance):
    return _restore_workflow(instance.workflow_state_json).data


def persist_legacy_receive(session, instance):
    workflow = _restore_workflow(instance.workflow_state_json)
    task = workflow.spec.task_specs["Task_receive"]
    event = task.event_definition
    task.event_definition = MessageEventDefinition(
        event.name, message_var=event.message_var
    )
    _persist_workflow_recovery_state(session, instance, workflow)
    session.execute(
        delete(MessageSubscriptionModel).where(
            MessageSubscriptionModel.m8f_tenant_id == instance.m8f_tenant_id,
            MessageSubscriptionModel.process_instance_id == instance.id,
        )
    )
    session.flush()
    return workflow


@pytest.mark.parametrize("correlated", [False, True], ids=["simple", "correlated"])
def test_original_samples_receive_after_commit_and_restart(
    engine, session, actor, correlated
):
    definition = deploy(session, actor, CORRELATED if correlated else SIMPLE)
    assert definition.collaboration_metadata is None
    first = start(session, actor, definition, 501 if correlated else None)
    second = start(session, actor, definition, 502) if correlated else None
    first_id, second_id = first.id, second.id if second else None
    session.commit()
    request = message(actor, order=502 if correlated else None)
    with Session(engine) as restarted:
        receipt = api.execute_command(restarted, request)
        assert receipt.process_instance_id == (second_id if correlated else first_id)
        instance = api.get_process_instance(
            restarted,
            tenant_id=actor[0],
            process_instance_id=receipt.process_instance_id,
        )
        assert instance.status == "complete"
        assert data(instance)["order_status"] == "Paid"
        assert data(instance)["payment_details"] == request.payload
        if correlated:
            assert data(instance)["paid_amount"] == 300
            assert (
                api.get_process_instance(
                    restarted, tenant_id=actor[0], process_instance_id=first_id
                ).status
                == "waiting"
            )
        restarted.commit()
    with Session(engine) as restarted:
        assert api.execute_command(restarted, request).process_instance_id == (
            second_id if correlated else first_id
        )
        with pytest.raises(api.MessageDeliveryConflictError):
            api.execute_command(restarted, replace(request, payload={"changed": True}))


def test_correlated_and_uncorrelated_receives_in_one_process(
    session, actor, mixed_receive_xml
):
    definition = deploy(session, actor, mixed_receive_xml)
    instance = start(session, actor, definition, order=501)

    payment = message(actor, order=501)
    update = api.CorrelateMessageCommand(
        tenant_id=actor[0],
        user_id=actor[1],
        message_name="Status update",
        delivery_id="update",
        payload={"status": "confirmed"},
    )
    assert api.execute_command(session, payment).outcome == "delivered"
    assert instance.status == "waiting"
    assert api.execute_command(session, update).outcome == "delivered"
    assert instance.status == "complete"
    assert data(instance)["payment_details"] == payment.payload
    assert data(instance)["status_update"] == update.payload


def test_receive_with_unbound_message_retrieval_is_rejected(mixed_receive_xml):
    xml = mixed_receive_xml.replace(
        "<bpmn:collaboration ",
        '<bpmn:correlationProperty id="Prop_status">'
        '<bpmn:correlationPropertyRetrievalExpression messageRef="Message_status">'
        "<bpmn:messagePath>status</bpmn:messagePath>"
        "</bpmn:correlationPropertyRetrievalExpression></bpmn:correlationProperty>\n"
        "  <bpmn:collaboration ",
        1,
    )
    with pytest.raises(api.ValidationError, match="Task_status"):
        api.validate_message_bpmn(xml)


@pytest.mark.parametrize("correlated", [False, True])
def test_missing_ambiguous_and_explicit_selectors(session, actor, correlated):
    definition = deploy(session, actor, CORRELATED if correlated else SIMPLE)
    order = 501 if correlated else None
    first, second = [start(session, actor, definition, order) for _ in range(2)]
    request = message(actor, order=order)
    with pytest.raises(api.AmbiguousMessageCorrelationError):
        api.execute_command(session, request)
    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session, replace(request, process_definition_id=definition.id + 1)
        )
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, replace(request, message_name="wrong"))
    if correlated:
        with pytest.raises(api.NotFoundError):
            api.execute_command(
                session, replace(request, payload={"payment": {"orderId": "501"}})
            )
        with pytest.raises(api.NotFoundError):
            api.execute_command(
                session, replace(request, payload={"payment": {"amount": 300}})
            )
    assert (
        session.get(MessageDeliveryReceiptModel, (actor[0], request.delivery_id))
        is None
    )
    receipt = api.execute_command(
        session,
        replace(
            request, process_instance_id=second.id, process_definition_id=definition.id
        ),
    )
    assert receipt.process_instance_id == second.id
    assert first.status == "waiting"


@pytest.mark.parametrize("no_match", [False, True], ids=["ambiguous", "not-found"])
def test_uncorrelated_delivery_retries_by_instance_only(session, actor, no_match):
    definition = deploy(session, actor, SIMPLE)
    first, second = [start(session, actor, definition) for _ in range(2)]
    other = seed_actor(session, "other-retry-tenant")
    foreign = start(session, other, deploy(session, other, SIMPLE))
    waits = [first, second, foreign]
    initial = [instance.workflow_state_json for instance in waits]
    request = message(actor)
    attempt = replace(request, message_name=request.message_name.upper())
    if no_match:
        with pytest.raises(api.NotFoundError):
            api.execute_command(session, attempt)
    else:
        with pytest.raises(api.AmbiguousMessageCorrelationError):
            api.execute_command(session, request)
    assert [instance.workflow_state_json for instance in waits] == initial
    assert all(instance.status == "waiting" for instance in waits)
    assert (
        session.get(MessageDeliveryReceiptModel, (actor[0], request.delivery_id))
        is None
    )

    retry = replace(request, process_instance_id=second.id)
    assert api.execute_command(session, retry).process_instance_id == second.id
    assert second.status == "complete"
    assert [first.workflow_state_json, foreign.workflow_state_json] == [
        initial[0],
        initial[2],
    ]


def test_uncorrelated_receive_can_be_selected_by_definition(session, actor):
    first_definition = deploy(session, actor, SIMPLE)
    second_xml = SIMPLE.replace("No Collaboration", "Second Model")
    second_definition = deploy(session, actor, second_xml, "second-model")
    first = start(session, actor, first_definition)
    second = start(session, actor, second_definition)
    request = message(actor)
    with pytest.raises(api.AmbiguousMessageCorrelationError):
        api.execute_command(session, request)

    receipt = api.execute_command(
        session, replace(request, process_definition_id=second_definition.id)
    )
    assert receipt.process_instance_id == second.id
    assert first.status == "waiting"


@pytest.mark.parametrize("correlated", [False, True])
def test_delivery_rollback_and_tenant_lifecycle(engine, session, actor, correlated):
    definition = deploy(session, actor, CORRELATED if correlated else SIMPLE)
    order = 501 if correlated else None
    instance = start(session, actor, definition, order)
    instance_id = instance.id
    other = seed_actor(session, "other-receives")
    other_instance = start(
        session,
        other,
        deploy(session, other, CORRELATED if correlated else SIMPLE),
        order,
    )
    ids = {
        "tenant_id": actor[0],
        "process_instance_id": instance_id,
        "user_id": actor[1],
    }
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, message(actor, order=order))
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    before_status = instance.status
    session.commit()
    with Session(engine) as worker:
        assert (
            api.execute_command(worker, message(actor, order=order)).process_instance_id
            == instance_id
        )
        worker.rollback()
    session.expire_all()
    assert instance.status == before_status
    assert session.get(MessageDeliveryReceiptModel, (actor[0], "payment")) is None
    assert (
        api.execute_command(session, message(actor, order=order)).process_instance_id
        == instance_id
    )
    assert other_instance.status == "waiting"
    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session,
            message(actor, "foreign", order, process_instance_id=other_instance.id),
        )
    assert (
        api.execute_command(session, message(other, order=order)).process_instance_id
        == other_instance.id
    )


@pytest.mark.parametrize("correlated", [False, True])
@pytest.mark.parametrize("same_id", [False, True])
def test_concurrent_delivery_consumes_one_activation(
    engine, session, actor, correlated, same_id
):
    instance_id = start(
        session,
        actor,
        deploy(session, actor, CORRELATED if correlated else SIMPLE),
        501 if correlated else None,
    ).id
    session.commit()
    barrier = Barrier(2)

    def deliver(delivery_id):
        with Session(engine) as worker, worker.begin():
            barrier.wait(timeout=10)
            try:
                return api.execute_command(
                    worker, message(actor, delivery_id, 501 if correlated else None)
                ).process_instance_id
            except api.NotFoundError:
                return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(deliver, "first")
        second = pool.submit(deliver, "first" if same_id else "second")
        accepted = [
            result
            for result in (first.result(timeout=20), second.result(timeout=20))
            if result is not None
        ]
    assert accepted == [instance_id] * (2 if same_id else 1)


@pytest.mark.parametrize("correlated", [False, True])
@pytest.mark.parametrize("lifecycle", ["waiting", "suspended", "terminated"])
def test_legacy_receive_recovery_preserves_snapshot_and_completed_work(
    session, actor, correlated, lifecycle
):
    instance = start(
        session,
        actor,
        deploy(session, actor, CORRELATED if correlated else SIMPLE),
        501 if correlated else None,
    )
    ids = {
        "tenant_id": actor[0],
        "process_instance_id": instance.id,
        "user_id": actor[1],
    }
    if lifecycle == "suspended":
        api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    elif lifecycle == "terminated":
        api.execute_command(session, api.TerminateProcessInstanceCommand(**ids))
    workflow = persist_legacy_receive(session, instance)
    states = {str(task.id): task.state for task in workflow.get_tasks()}
    work = [
        (item.id, item.completed)
        for item in session.scalars(select(WorkItemModel)).all()
    ]
    assert reindex_message_subscriptions(session, "another-tenant") == 0
    assert reindex_message_subscriptions(session, actor[0]) == (
        0 if lifecycle == "terminated" else 1
    )
    assert reindex_message_subscriptions(session, actor[0]) == 0
    assert instance.status == lifecycle
    restored = _restore_workflow(instance.workflow_state_json)
    assert {str(task.id): task.state for task in restored.get_tasks()} == states
    assert [
        (item.id, item.completed)
        for item in session.scalars(select(WorkItemModel)).all()
    ] == work
    subscriptions = session.scalars(select(MessageSubscriptionModel)).all()
    assert len(subscriptions) == (1 if lifecycle == "waiting" else 0)
    if lifecycle == "terminated":
        return
    if lifecycle == "suspended":
        api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    assert (
        api.execute_command(
            session, message(actor, order=501 if correlated else None)
        ).outcome
        == "delivered"
    )
    assert instance.status == "complete"


@pytest.mark.parametrize("remove_receive", [False, True], ids=["changed", "removed"])
def test_legacy_receive_recovery_uses_instance_bpmn_version(
    session, actor, remove_receive
):
    original = api.ImportBpmnProcessDefinitionCommand(
        tenant_id=actor[0],
        bpmn_identifier="payment-model",
        user_id=actor[1],
        source_bpmn_xml=CORRELATED,
        process_xml_digest="payment-model-deployment",
    )
    definition = api.execute_command(session, original)
    instance = start(session, actor, definition, order=501)
    version_id = instance.bpmn_version_id
    assert version_id is not None
    persist_legacy_receive(session, instance)

    if remove_receive:
        revised_xml = (
            (FIXTURES.parent / "call-activity-child.bpmn")
            .read_text(encoding="utf-8")
            .replace('id="child_process"', 'id="bpmn2_row47_receive_task"')
        )
    else:
        revised_xml = CORRELATED.replace("payment/orderId", "payment/externalOrderId")
    revised = api.execute_command(
        session, replace(original, source_bpmn_xml=revised_xml)
    )
    assert revised.id == instance.bpmn_process_definition_id
    assert revised.source_bpmn_xml == revised_xml

    assert reindex_message_subscriptions(session, actor[0]) == 1
    assert reindex_message_subscriptions(session, actor[0]) == 0
    assert instance.bpmn_version_id == version_id
    assert instance.status == "waiting"

    request = message(actor, order=501)
    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session,
            replace(
                request, payload={"payment": {"externalOrderId": 501, "amount": 300}}
            ),
        )
    assert api.execute_command(session, request).process_instance_id == instance.id
    assert instance.status == "complete"


@pytest.mark.parametrize("foreign_version", [False, True], ids=["missing", "foreign"])
def test_legacy_receive_recovery_requires_same_tenant_version(
    session, actor, caplog, foreign_version
):
    instance = start(session, actor, deploy(session, actor, CORRELATED), order=501)
    persist_legacy_receive(session, instance)
    before = instance.workflow_state_json
    assert before is not None

    if foreign_version:
        other = seed_actor(session, "other-recovery-version")
        foreign = start(session, other, deploy(session, other, CORRELATED), order=501)
        assert foreign.bpmn_version_id is not None
        instance.bpmn_version_id = foreign.bpmn_version_id
    else:
        instance.bpmn_version_id = None

    assert reindex_message_subscriptions(session, actor[0]) == 0
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == "m8flow_core.message_upgrade"
    ] == [
        f"Skipped legacy message waits for tenant {actor[0]!r} and instance "
        f"{instance.id} because historical BPMN is unavailable "
        f"(bpmn_version_id={instance.bpmn_version_id})"
    ]
    assert instance.workflow_state_json == before
    assert instance.status == "waiting"
    assert not session.scalars(
        select(MessageSubscriptionModel).where(
            MessageSubscriptionModel.process_instance_id == instance.id
        )
    ).all()
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, message(actor, order=501))


def test_message_upgrade_cli_reports_skipped_waits_and_recovers_others(
    engine, session, actor, monkeypatch
):
    definition = deploy(session, actor, SIMPLE)
    skipped = start(session, actor, definition)
    persist_legacy_receive(session, skipped)
    skipped.bpmn_version_id = None
    recoverable = start(session, actor, definition)
    persist_legacy_receive(session, recoverable)

    later_definition = deploy(session, actor, CORRELATED, "future-receive")
    later = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=later_definition.id,
            process_initiator_id=actor[1],
        ),
    )
    assert later.status == "user_input_required"
    persist_legacy_receive(session, later)
    later.bpmn_version_id = None
    session.commit()

    monkeypatch.setenv(
        "M8FLOW_DATABASE_URL", engine.url.render_as_string(hide_password=False)
    )
    monkeypatch.setenv("M8FLOW_DATABASE_ECHO", "false")
    completed = subprocess.run(
        [sys.executable, "-m", "m8flow_core.message_upgrade", actor[0]],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert (
        completed.stdout.strip()
        == "Upgraded message waits in 1 stored workflow snapshots"
    )
    warnings = [
        line
        for line in completed.stderr.splitlines()
        if "Skipped legacy message waits" in line
    ]
    assert len(warnings) == 1
    assert f"tenant {actor[0]!r} and instance {skipped.id} " in warnings[0]
    assert "bpmn_version_id=None" in warnings[0]
    assert session.scalars(
        select(MessageSubscriptionModel.process_instance_id).where(
            MessageSubscriptionModel.m8f_tenant_id == actor[0]
        )
    ).all() == [recoverable.id]


@pytest.mark.parametrize("nested", [False, True], ids=["called", "nested"])
def test_legacy_called_receive_recovery_uses_original_bpmn(
    session, actor, caplog, nested
):
    original = CORRELATED.replace("bpmn2_row47_receive_task", "child_process")
    bridge = PARENT.replace('calledElement="child_process"', 'calledElement="bridge"')
    bridge = bridge if nested else PARENT
    definitions = {"child_process": original}
    if nested:
        definitions["bridge"] = (
            PARENT.replace("parent_process", "bridge")
            .replace('id="parent_', 'id="bridge_')
            .replace('Ref="parent_', 'Ref="bridge_')
        )

    def resolver(context):
        return api.CallActivityDefinition(
            context.called_element, definitions[context.called_element]
        )

    instance = start(
        session, actor, deploy(session, actor, bridge), 502, resolver=resolver
    )
    workflow = _restore_workflow(instance.workflow_state_json)
    task = workflow.subprocess_specs["child_process"].task_specs["Task_receive"]
    task.event_definition = MessageEventDefinition(
        task.event_definition.name, message_var=task.event_definition.message_var
    )
    task_states = {entry.id: entry.state for entry in workflow.get_tasks()}
    _persist_workflow_recovery_state(session, instance, workflow)
    session.execute(
        delete(MessageSubscriptionModel).where(
            MessageSubscriptionModel.m8f_tenant_id == actor[0]
        )
    )
    session.flush()

    # A new published revision binds a different variable. Recovery must use
    # the original release supplied for this exact instance.
    deploy(
        session,
        actor,
        original.replace(">order_id<", ">replacement_order<"),
        "new-child",
    )
    assert reindex_message_subscriptions(session, actor[0]) == 0
    assert "No matching original BPMN" in caplog.text
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, message(actor, order=502))

    def archived(context):
        assert context == api.CallActivityContext(
            actor[0], "child_process", instance.id, instance.bpmn_process_definition_id
        )
        return api.CallActivityDefinition("child_process", original)

    assert (
        reindex_message_subscriptions(session, "other", call_activity_resolver=archived)
        == 0
    )
    assert (
        reindex_message_subscriptions(
            session, actor[0], call_activity_resolver=archived
        )
        == 1
    )
    assert (
        reindex_message_subscriptions(
            session, actor[0], call_activity_resolver=archived
        )
        == 0
    )
    restored = _restore_workflow(instance.workflow_state_json)
    assert {entry.id: entry.state for entry in restored.get_tasks()} == task_states
    assert (
        api.execute_command(session, message(actor, order=502)).process_instance_id
        == instance.id
    )
    assert instance.status == "complete"


@pytest.mark.parametrize(
    "source, old, new, error",
    [
        (
            SIMPLE,
            'messageRef="Message_row47b"',
            'messageRef="missing"',
            "Unknown BPMN message",
        ),
        (SIMPLE, 'messageRef="Message_row47b"', "", "reference is missing"),
        (
            SIMPLE,
            "<bpmn:receiveTask ",
            '<bpmn:receiveTask instantiate="true" ',
            "Instantiating",
        ),
        (
            SIMPLE,
            '<bpmn:startEvent id="Start_47b"',
            '<bpmn:eventBasedGateway id="Start_47b"',
            "gateways",
        ),
        (CORRELATED, "<bpmn:dataPath>order_id</bpmn:dataPath>", "", "dataPath"),
        (
            CORRELATED,
            'correlationKeyRef="CorrelationKey_row47"',
            'correlationKeyRef="missing"',
            "key",
        ),
        (
            CORRELATED,
            '<bpmn:correlationSubscription correlationKeyRef="CorrelationKey_row47">',
            '<bpmn:correlationSubscription correlationKeyRef="missing">',
            "key",
        ),
    ],
)
def test_invalid_receive_contracts_fail_validation(
    session, actor, source, old, new, error
):
    xml = source.replace(old, new, 1)
    with pytest.raises(api.ValidationError, match=error):
        api.validate_message_bpmn(xml)
    with pytest.raises(api.ValidationError, match=error):
        deploy(session, actor, xml)


def test_partial_correlation_is_not_treated_as_uncorrelated(session, actor):
    root = etree.fromstring(CORRELATED.encode())
    ns = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
    subscription = next(root.iter(ns + "correlationSubscription"))
    subscription.getparent().remove(subscription)
    with pytest.raises(api.ValidationError, match="complete correlation declarations"):
        read_message_catches(etree.tostring(root))
    with pytest.raises(
        api.ValidationError, match="correlation declarations.*subscription"
    ):
        deploy(session, actor, etree.tostring(root))


def test_black_box_receive_without_correlation(session, actor):
    root = etree.fromstring(CORRELATED.encode())
    ns = {"bpmn": "http://www.omg.org/spec/BPMN/20100524/MODEL"}
    for name in ("correlationProperty", "correlationKey", "correlationSubscription"):
        for declaration in root.findall(f".//bpmn:{name}", ns):
            declaration.getparent().remove(declaration)
    definition = deploy(session, actor, etree.tostring(root))
    assert definition.collaboration_metadata is None
    instance = start(session, actor, definition, 502)
    assert (
        api.execute_command(session, message(actor, order=502)).process_instance_id
        == instance.id
    )
    assert instance.status == "complete"


def test_receive_cannot_replace_the_process_start(session, actor):
    xml = SIMPLE.replace('<bpmn:startEvent id="Start_47b" name="Start" />', "").replace(
        '<bpmn:sequenceFlow id="Flow_Start_47b_Task_receive" '
        'sourceRef="Start_47b" targetRef="Task_receive" />',
        "",
    )
    with pytest.raises(api.ValidationError, match="requires a Start Event"):
        deploy(session, actor, xml)


@pytest.mark.parametrize("variant", ["ordinary", "instantiating", "gateway"])
def test_external_receives_are_rejected_in_executable_collaborations(
    session, actor, variant
):
    xml = CORRELATED.replace(
        'id="Participant_row47_sender" name="Payment system"',
        'id="Participant_row47_sender" processRef="sender_process"',
    ).replace(
        "  <bpmndi:BPMNDiagram",
        '  <bpmn:process id="sender_process" isExecutable="true">'
        '<bpmn:startEvent id="sender_start" /></bpmn:process>\n  <bpmndi:BPMNDiagram',
    )
    if variant == "instantiating":
        xml = xml.replace("<bpmn:receiveTask ", '<bpmn:receiveTask instantiate="true" ')
    elif variant == "gateway":
        xml = xml.replace("<bpmn:userTask ", "<bpmn:eventBasedGateway ", 1).replace(
            "</bpmn:userTask>", "</bpmn:eventBasedGateway>", 1
        )
    with pytest.raises(
        api.ValidationError, match="require a single-process definition"
    ):
        deploy(session, actor, xml)


def test_receive_task_retains_payload_when_downstream_script_retries(session, actor):
    xml = SIMPLE.replace(
        "order_status = &quot;Paid&quot;",
        "assert approved\norder_status = &quot;Paid&quot;",
    )
    instance = start(session, actor, deploy(session, actor, xml))
    request = message(actor)
    assert api.execute_command(session, request).outcome == "workflow_error"
    assert instance.status == "error"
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
    assert data(instance)["payment_details"] == request.payload
    assert api.execute_command(session, request).outcome == "workflow_error"


def test_receive_task_preserves_spiff_task_scripts(session, actor):
    xml = SIMPLE.replace(
        "<spiffworkflow:messageVariable>payment_details</spiffworkflow:messageVariable>",
        "<spiffworkflow:messageVariable>payment_details</spiffworkflow:messageVariable>"
        "<spiffworkflow:postScript>"
        'received_amount = payment_details["payment"]["amount"]'
        "</spiffworkflow:postScript>",
    )
    instance = start(session, actor, deploy(session, actor, xml))
    assert api.execute_command(session, message(actor)).outcome == "delivered"
    assert data(instance)["received_amount"] == 300


def test_orphan_correlation_binding_is_not_an_uncorrelated_receive():
    xml = SIMPLE.replace(
        "</bpmn:definitions>",
        '<bpmn:correlationPropertyBinding correlationPropertyRef="missing">'
        "<bpmn:dataPath>order_id</bpmn:dataPath></bpmn:correlationPropertyBinding>"
        "</bpmn:definitions>",
    )
    with pytest.raises(
        api.ValidationError, match="binding requires a correlation subscription"
    ):
        api.validate_message_bpmn(xml)
