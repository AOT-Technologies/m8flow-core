#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import ProcessInstanceModel
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.services.message_model import read_message_catches
from m8flow_core.services.message_registry import _key_digest
from m8flow_core.services.workflow_engine import _restore_workflow
from test_signal_publication import deploy, seed_actor

SOURCE = (Path(__file__).parent / "fixtures/correlated-collaboration.bpmn").read_text()
NOW = datetime(2031, 1, 1, tzinfo=UTC)


def start(
    db, actor, definition, process="Receiver", *, key="group", order=17, region="west"
):
    return api.execute_command(
        db,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=definition.id,
            process_initiator_id=actor[1],
            bpmn_process_id=process,
            collaboration_correlation_key=key,
            submission_metadata={"order_id": str(order), "region": region},
            started_at=NOW,
        ),
    )


def request(actor, *, key="group", order=17, delivery_id="payment", **kwargs):
    return api.CorrelateMessageCommand(
        actor[0],
        "Order received",
        actor[1],
        delivery_id,
        {"order": {"id": order, "region": "west"}},
        collaboration_correlation_key=key,
        **kwargs,
    )


@pytest.mark.parametrize("via_gateway", [False, True], ids=["catch", "gateway"])
def test_internal_selects_property_and_group_after_restart(
    engine, session, via_gateway
):
    actor = seed_actor(session, "correlated")
    source = SOURCE
    if via_gateway:
        source = source.replace(
            '<message id="OrderMessage"',
            '<signal id="FallbackSignal" name="Fallback"/>\n'
            '  <message id="OrderMessage"',
        ).replace(
            '<sequenceFlow id="R1" sourceRef="ReceiverStart" targetRef="Receive"/>',
            '<eventBasedGateway id="WaitForOrder"/>\n'
            '<intermediateCatchEvent id="Fallback"><signalEventDefinition '
            'signalRef="FallbackSignal"/></intermediateCatchEvent>\n'
            '<sequenceFlow id="R1" sourceRef="ReceiverStart" '
            'targetRef="WaitForOrder"/>\n'
            '<sequenceFlow id="R3" sourceRef="WaitForOrder" targetRef="Receive"/>\n'
            '<sequenceFlow id="R4" sourceRef="WaitForOrder" targetRef="Fallback"/>\n'
            '<sequenceFlow id="R5" sourceRef="Fallback" targetRef="ReceiverEnd"/>',
        )
    definition = deploy(session, actor, source)
    one = start(session, actor, definition)
    two = start(session, actor, definition, order=18)
    other_group = start(session, actor, definition, key="other")
    other_version = deploy(session, actor, source + "\n")
    wrong_version = start(session, actor, other_version)
    sender = start(session, actor, definition, "Sender")
    ids = [one.id, two.id, other_group.id, wrong_version.id]
    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.process_instance_id == sender.id
        )
    )
    assert job.payload_json["message_payload"] == {
        "order": {"id": 17, "region": "west"}
    }
    assert job.payload_json["correlation_digest"]
    if via_gateway:
        assert set(job.payload_json["gateway_activations"]) == {
            str(one.id),
            str(two.id),
        }
    session.commit()
    with Session(engine) as restarted:
        if via_gateway:
            with pytest.raises(api.NotFoundError):
                api.execute_command(restarted, request(actor))
        assert api.run_due_scheduler_jobs(restarted, tenant_id=actor[0], now=NOW) == 1
        instances = [restarted.get(ProcessInstanceModel, id_) for id_ in ids]
        assert [instance.status for instance in instances] == [
            "complete",
            "waiting",
            "waiting",
            "waiting",
        ]
        restored = _restore_workflow(instances[0].workflow_state_json)
        assert restored.data["received"] == {"order": {"id": 17, "region": "west"}}
        assert api.run_due_scheduler_jobs(restarted, tenant_id=actor[0], now=NOW) == 0


@pytest.fixture
def mixed_correlation_source():
    return (
        SOURCE.replace(
            '<correlationProperty id="OrderId">',
            '<message id="ConfirmationMessage" name="Order confirmed"/>\n'
            '<correlationProperty id="OrderId">',
        )
        .replace(
            '<correlationKey id="OrderKey">',
            '<messageFlow id="ConfirmationFlow" sourceRef="SendConfirmation" '
            'targetRef="ReceiveConfirmation" messageRef="tns:ConfirmationMessage"/>\n'
            '<correlationKey id="OrderKey">',
        )
        .replace(
            '<sequenceFlow id="S2" sourceRef="Send" targetRef="SenderEnd"/>',
            '<intermediateThrowEvent id="SendConfirmation">'
            '<messageEventDefinition messageRef="tns:ConfirmationMessage"/>'
            "</intermediateThrowEvent>\n"
            '<sequenceFlow id="S2" sourceRef="Send" targetRef="SendConfirmation"/>\n'
            '<sequenceFlow id="S3" sourceRef="SendConfirmation" '
            'targetRef="SenderEnd"/>',
        )
        .replace(
            '<sequenceFlow id="R2" sourceRef="Receive" targetRef="ReceiverEnd"/>',
            '<intermediateCatchEvent id="ReceiveConfirmation">'
            '<messageEventDefinition messageRef="tns:ConfirmationMessage"/>'
            "</intermediateCatchEvent>\n"
            '<sequenceFlow id="R2" sourceRef="Receive" '
            'targetRef="ReceiveConfirmation"/>\n'
            '<sequenceFlow id="R3" sourceRef="ReceiveConfirmation" '
            'targetRef="ReceiverEnd"/>',
        )
    )


def test_internal_delivery_mixes_keyed_and_unkeyed_catches(
    session, mixed_correlation_source
):
    actor = seed_actor(session, "mixed-correlation")
    definition = deploy(session, actor, mixed_correlation_source)
    matching = start(session, actor, definition)
    different_order = start(session, actor, definition, order=18)
    different_group = start(session, actor, definition, key="other")
    start(session, actor, definition, "Sender")

    assert api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=NOW) == 2
    assert matching.status == "complete"
    assert different_order.status == different_group.status == "waiting"


def test_import_rejects_partially_applicable_correlation_key(
    session, mixed_correlation_source
):
    actor = seed_actor(session, "partial-correlation")
    source = mixed_correlation_source.replace(
        "</correlationProperty>",
        '<correlationPropertyRetrievalExpression messageRef="tns:ConfirmationMessage">'
        "<messagePath>order/id</messagePath>"
        "</correlationPropertyRetrievalExpression></correlationProperty>",
        1,
    )

    with pytest.raises(api.ValidationError, match="ReceiveConfirmation"):
        deploy(session, actor, source)


def test_external_selectors_idempotency_ambiguity_and_rollback(session):
    actor = seed_actor(session, "external-collaboration")
    definition = deploy(session, actor, SOURCE)
    one = start(session, actor, definition)
    two = start(session, actor, definition, key="other")
    different_order = start(session, actor, definition, order=18)
    no_group = replace(request(actor), collaboration_correlation_key=None)
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, no_group)
    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session, replace(request(actor), process_instance_id=two.id)
        )
    with pytest.raises(api.NotFoundError):
        api.execute_command(session, request(actor, key="GROUP"))
    with pytest.raises(api.NotFoundError):
        api.execute_command(
            session, replace(no_group, process_instance_id=different_order.id)
        )
    with session.begin_nested() as transaction:
        assert (
            api.execute_command(session, request(actor)).process_instance_id == one.id
        )
        transaction.rollback()
    session.expire_all()
    assert session.get(ProcessInstanceModel, one.id).status == "waiting"
    result = api.execute_command(session, request(actor))
    assert result.process_instance_id == one.id
    assert session.get(ProcessInstanceModel, different_order.id).status == "waiting"
    assert api.execute_command(session, request(actor)).process_instance_id == one.id
    with pytest.raises(api.MessageDeliveryConflictError):
        api.execute_command(session, request(actor, key="other"))
    target = replace(no_group, delivery_id="target", process_instance_id=two.id)
    assert api.execute_command(session, target).process_instance_id == two.id
    three = start(session, actor, definition)
    four = start(session, actor, definition)
    ambiguous = request(actor, delivery_id="ambiguous")
    with pytest.raises(api.AmbiguousMessageCorrelationError):
        api.execute_command(session, ambiguous)
    assert three.status == four.status == "waiting"
    api.execute_command(
        session, request(actor, delivery_id="resolve", process_instance_id=three.id)
    )
    assert api.execute_command(session, ambiguous).process_instance_id == four.id


def test_internal_retries_reuse_payload_and_digest(session, monkeypatch):
    actor = seed_actor(session, "retry-collaboration")
    definition = deploy(session, actor, SOURCE)
    start(session, actor, definition, "Sender")
    job = session.scalar(select(SchedulerJobModel))
    original = dict(job.payload_json)
    assert api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=NOW) == 0
    assert job.payload_json["delivery_status"] == "waiting_for_recipient"
    assert all(job.payload_json[k] == value for k, value in original.items())
    one = start(session, actor, definition)
    import m8flow_core.services.correlation_expressions as expressions

    original_evaluate = expressions.TaskDataEnvironment.evaluate

    def evaluate(env, body, *args, **kwargs):
        assert body not in {
            "order['id']",
            "{'order': {'id': order_id, 'region': region}}",
        }, "payload/retrieval must not be evaluated again on retry"
        return original_evaluate(env, body, *args, **kwargs)

    monkeypatch.setattr(expressions.TaskDataEnvironment, "evaluate", evaluate)
    assert (
        api.run_due_scheduler_jobs(
            session, tenant_id=actor[0], now=NOW + timedelta(seconds=6)
        )
        == 1
    )
    assert one.status == "complete"


@pytest.mark.parametrize(
    "old,new",
    [
        ("tns:OrderKey", "foreign:OrderKey"),
        (
            "tns:OrderId</correlationPropertyRef>",
            "tns:Missing</correlationPropertyRef>",
        ),
        ("language=\"python\">order['id']", "language=\"javascript\">order['id']"),
        ("order['id']", "order["),
        (
            "<messagePath>order/region</messagePath>",
            "<messagePath>order/region</messagePath><messagePath>other</messagePath>",
        ),
        ("<dataPath>region</dataPath>", ""),
    ],
)
def test_invalid_collaboration_declarations_fail_before_deploy(old, new):
    with pytest.raises(api.ValidationError):
        api.validate_message_bpmn(SOURCE.replace(old, new))


def test_inherited_python_and_message_specific_retrievals():
    source = SOURCE.replace(
        'targetNamespace="urn:correlated-orders"',
        'targetNamespace="urn:correlated-orders" expressionLanguage="python"',
    )
    source = source.replace('language="python"', "")
    source = source.replace(">order/region<", ">order['region']<")
    source = source.replace(
        '<message id="OrderMessage"',
        '<message id="OtherMessage" name="Other"/><message id="OrderMessage"',
    )
    source = source.replace(
        "</correlationProperty>",
        '<correlationPropertyRetrievalExpression messageRef="OtherMessage">'
        "<messagePath>different</messagePath>"
        "</correlationPropertyRetrievalExpression></correlationProperty>",
    )
    catches = read_message_catches(source)
    event = catches[("Receiver", "Receive")]
    assert _key_digest(
        {"order": {"id": 17, "region": "west"}}, event.property_paths
    ) == _key_digest({"order_id": 17, "region": "west"}, event.binding_paths)
    assert _key_digest(
        {"order": {"id": "17", "region": "west"}}, event.property_paths
    ) != _key_digest({"order_id": 17, "region": "west"}, event.binding_paths)
    assert _key_digest({"order": {}}, event.property_paths) is None
    assert (
        _key_digest({"order": {"id": {}, "region": "west"}}, event.property_paths)
        is None
    )


def destination_source(kind, interrupting=True):
    from lxml import etree

    from m8flow_core.services.message_model import BPMN

    root = etree.fromstring(SOURCE.encode())
    process = root.find(BPMN + "process[@id='Receiver']")
    receive = process.find(BPMN + "intermediateCatchEvent")
    first = process.find(BPMN + "sequenceFlow[@id='R1']")
    second = process.find(BPMN + "sequenceFlow[@id='R2']")
    if kind == "start":
        receive.tag = BPMN + "startEvent"
        process.remove(process.find(BPMN + "startEvent[@id='ReceiverStart']"))
        process.remove(first)
    else:
        first.set("targetRef", "Work")
        etree.SubElement(process, BPMN + "userTask", id="Work")
        etree.SubElement(
            process,
            BPMN + "sequenceFlow",
            id="WorkEnd",
            sourceRef="Work",
            targetRef="ReceiverEnd",
        )
        if kind == "boundary":
            receive.tag = BPMN + "boundaryEvent"
            receive.set("attachedToRef", "Work")
            receive.set("cancelActivity", str(interrupting).lower())
        else:
            handler = etree.SubElement(
                process, BPMN + "subProcess", id="Handler", triggeredByEvent="true"
            )
            receive.tag = BPMN + "startEvent"
            receive.set("isInterrupting", str(interrupting).lower())
            handler.append(receive)
            handler.append(second)
            second.set("targetRef", "Handled")
            etree.SubElement(handler, BPMN + "endEvent", id="Handled")
    return etree.tostring(root).decode()


@pytest.mark.parametrize("kind", ["boundary", "event_subprocess"])
@pytest.mark.parametrize("interrupting", [True, False])
@pytest.mark.parametrize("delivery", ["internal", "external"])
def test_correlated_boundary_and_event_subprocess(
    session, kind, interrupting, delivery
):
    actor = seed_actor(session, "destinations")
    definition = deploy(session, actor, destination_source(kind, interrupting))
    one = start(session, actor, definition)
    two = start(session, actor, definition, order=18)
    if delivery == "internal":
        start(session, actor, definition, "Sender")
        assert api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=NOW) == 1
    else:
        assert (
            api.execute_command(session, request(actor)).process_instance_id == one.id
        )
    assert one.status == ("complete" if interrupting else "user_input_required")
    assert two.status == "user_input_required"
    workflow = _restore_workflow(one.workflow_state_json)
    assert any(
        task.data.get("received") == {"order": {"id": 17, "region": "west"}}
        for task in workflow.get_tasks()
    )


def test_message_start_inherits_group_and_receives_payload(session):
    actor = seed_actor(session, "message-start")
    definition = deploy(session, actor, destination_source("start"))
    sender = start(session, actor, definition, "Sender")
    assert api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=NOW) == 1
    receiver = session.scalar(
        select(ProcessInstanceModel).where(ProcessInstanceModel.id != sender.id)
    )
    assert (
        receiver.collaboration_correlation_key == sender.collaboration_correlation_key
    )
    assert receiver.status == "complete"
    assert _restore_workflow(receiver.workflow_state_json).data["received"] == {
        "order": {"id": 17, "region": "west"}
    }


@pytest.mark.parametrize("key", ["", " ", "x" * 256, "x\\0", 17])
def test_invalid_external_group_selector(session, key):
    actor = seed_actor(session, "invalid-group")
    if key == "x\\0":
        key = "x" + chr(0)
    with pytest.raises(api.ValidationError):
        api.execute_command(session, request(actor, key=key))


def test_old_request_digest_is_unchanged_without_group_selector():
    from m8flow_core.services.message_registry import _digest
    from m8flow_core.services.messages import _request_digest

    command = request(("tenant", 5), key=None)
    assert _request_digest(command) == _digest(
        [
            command.message_name,
            command.user_id,
            command.payload,
            command.process_definition_id,
            command.process_instance_id,
        ]
    )


def test_legacy_collaboration_snapshot_and_job_still_deliver(session):
    import json

    from test_collaboration import _complete, _deploy, _start, _tenant

    actor = _tenant(session)
    definition = _deploy(session, actor)
    receiver = _start(session, definition, actor, "Fulfilment")
    _complete(session, receiver, actor)
    snapshot = json.loads(receiver.workflow_state_json)
    removed = []

    def legacy(node):
        if isinstance(node, dict):
            if "property_paths" in node:
                removed.append(node.pop("property_paths"))
                node.pop("binding_paths")
            for value in node.values():
                legacy(value)
        elif isinstance(node, list):
            for value in node:
                legacy(value)

    legacy(snapshot)
    assert removed
    from m8flow_core.models.json_data import JsonDataModel
    from m8flow_core.models.process_instance import WORKFLOW_STATE_JSON_DATA_KEY

    process = receiver.bpmn_process
    original = JsonDataModel.get_for_tenant(session, "orders", process.json_data_hash)
    process.json_data_hash = JsonDataModel.create_or_update_from_payload(
        session,
        "orders",
        {**original.data, WORKFLOW_STATE_JSON_DATA_KEY: json.dumps(snapshot)},
    )
    sender = _start(session, definition, actor, "Order")
    _complete(session, sender, actor)
    job = session.scalar(select(SchedulerJobModel))
    payload = dict(job.payload_json)
    payload.pop("message_payload")
    payload.pop("correlation_digest")
    job.payload_json = payload
    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 1
    assert receiver.status == "complete"


@pytest.mark.parametrize("inherited", [False, True])
def test_python_expressions_also_route_plain_model_messages(session, inherited):
    from test_message_correlation import BPMN, message
    from test_message_correlation import start as start_ordinary

    source = BPMN.replace("payment/caseNumber", "str(payment['caseNumber'])")
    source = source.replace("<messagePath>str(", '<messagePath language="python">str(')
    source = source.replace(
        "<dataPath>case_number</dataPath>",
        '<dataPath language="python">str(case_number)</dataPath>',
    )
    if inherited:
        source = source.replace(
            'targetNamespace="urn:payment"',
            'targetNamespace="urn:payment" expressionLanguage="python"',
        )
        source = source.replace(' language="python"', "")
        source = source.replace(">payment/region<", ">payment['region']<")
    actor = seed_actor(session, "plain-python")
    definition = deploy(session, actor, source)
    one = start_ordinary(session, actor, definition, 17)
    two = start_ordinary(session, actor, definition, 18)
    assert (
        api.execute_command(session, message(actor, "plain", 17)).process_instance_id
        == one.id
    )
    assert one.status == "complete"
    assert two.status == "waiting"


def test_external_delivery_does_not_subscribe_participant_starts(session):
    from m8flow_core.models import MessageSubscriptionModel
    from test_collaboration import _deploy, _start, _tenant

    actor = _tenant(session)
    definition = _deploy(session, actor)
    _start(session, definition, actor, "Fulfilment")
    assert session.scalars(select(MessageSubscriptionModel)).all() == []


def test_keyed_internal_ambiguity_leaves_both_waits_and_job_pending(session):
    actor = seed_actor(session, "keyed-ambiguity")
    definition = deploy(session, actor, SOURCE)
    one = start(session, actor, definition)
    two = start(session, actor, definition)
    start(session, actor, definition, "Sender")
    assert api.run_due_scheduler_jobs(session, tenant_id=actor[0], now=NOW) == 0
    assert one.status == two.status == "waiting"
    job = session.scalar(select(SchedulerJobModel))
    assert job.payload_json["delivery_status"] == "ambiguous_recipient"
