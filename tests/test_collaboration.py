#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from threading import Event

import pytest
from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.errors import StartKeyConflictError
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.process_model_bpmn_version import (
    ProcessModelBpmnVersionModel,
)
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services import collaboration_delivery, cron_timers, tasks
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.collaborations import read_collaboration
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _build_workflow,
    _restore_workflow,
)

SOURCE = (
    Path(__file__).parent / "fixtures/order-fulfilment-collaboration.bpmn"
).read_text(encoding="utf-8")
GATEWAY_SAMPLE = (
    Path(__file__).resolve().parents[1]
    / "examples/template_packages/signal_collaboration_gateway"
    / "signal-collaboration-race.bpmn"
)
NOW = datetime(2031, 1, 1, tzinfo=UTC)


def _tenant(session: Session, tenant_id: str = "orders") -> int:
    user = UserModel(
        username=tenant_id,
        email=f"{tenant_id}@example.test",
        service=f"https://example.test/realms/{tenant_id}",
        service_id=tenant_id,
        realm_identifier=tenant_id,
    )
    session.add_all(
        [M8flowTenantModel(id=tenant_id, slug=tenant_id, name=tenant_id), user]
    )
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant_id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    return user.id


def _deploy(
    session: Session,
    user_id: int,
    *,
    tenant_id: str = "orders",
    source: str = SOURCE,
    model_id: str = "order-model",
    process_xml_digest: str | None = None,
    source_dmn_xml: str | None = None,
) -> BpmnProcessDefinitionModel:
    return api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_identifier=model_id,
            user_id=user_id,
            source_bpmn_xml=source,
            process_xml_digest=process_xml_digest,
            source_dmn_xml=source_dmn_xml,
        ),
    )


def _start(
    db,
    definition,
    user_id,
    process_id,
    *,
    key="order-123",
    message_start=False,
    tenant_id="orders",
) -> ProcessInstanceModel:
    return api.execute_command(
        db,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user_id,
            bpmn_process_id=process_id,
            collaboration_correlation_key=key,
            submission_metadata={"start_fulfilment": str(message_start)},
            started_at=NOW,
        ),
    )


def _complete(db, instance, user_id, *, tenant_id="orders") -> None:
    items = api.execute_query(
        db, api.GetPendingTasksQuery(tenant_id=tenant_id, user_id=user_id)
    )
    item = next(item for item in items if item.process_instance_id == instance.id)
    api.execute_command(db, api.ClaimTaskCommand(tenant_id, item.id, user_id))
    api.execute_command(
        db, api.CompleteTaskCommand(tenant_id, item.id, user_id, completed_at=NOW)
    )


def _jobs(session):
    return list(
        session.scalars(select(SchedulerJobModel).order_by(SchedulerJobModel.id))
    )


def _signal_gateway_source():
    source = SOURCE.replace(
        '<bpmn:message id="NewOrder"',
        '<bpmn:signal id="notice" name="Notice"/><bpmn:message id="NewOrder"',
        1,
    ).replace(
        'sourceRef="PrepareFulfilment" targetRef="FulfilmentCatch"',
        'sourceRef="PrepareFulfilment" targetRef="wait_race"',
    )
    source = source.replace(
        '<bpmn:intermediateCatchEvent id="FulfilmentCatch">',
        '<bpmn:eventBasedGateway id="wait_race"/>'
        '<bpmn:sequenceFlow id="race_message" sourceRef="wait_race" '
        'targetRef="FulfilmentCatch"/>'
        '<bpmn:sequenceFlow id="race_signal" sourceRef="wait_race" '
        'targetRef="signal_catch"/>'
        '<bpmn:intermediateCatchEvent id="signal_catch">'
        '<bpmn:signalEventDefinition signalRef="notice"/>'
        "</bpmn:intermediateCatchEvent>"
        '<bpmn:sequenceFlow id="signal_outcome" sourceRef="signal_catch" '
        'targetRef="signal_won"/><bpmn:userTask id="signal_won"/>'
        '<bpmn:sequenceFlow id="signal_end_flow" sourceRef="signal_won" '
        'targetRef="signal_end"/><bpmn:endEvent id="signal_end"/>'
        '<bpmn:userTask id="message_won"/>'
        '<bpmn:sequenceFlow id="message_end" sourceRef="message_won" '
        'targetRef="FulfilmentComplete"/>'
        '<bpmn:intermediateCatchEvent id="FulfilmentCatch">',
    )
    return source.replace(
        'sourceRef="FulfilmentCatch" targetRef="FulfilmentComplete"',
        'sourceRef="FulfilmentCatch" targetRef="message_won"',
    )


@pytest.mark.parametrize("winner", ["signal", "message"])
def test_signal_gateway_races_modeled_message_across_sessions(session, winner):
    from m8flow_core.models import SignalSubscriptionModel
    from m8flow_core.services.workflow_runtime import _restore_workflow

    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=_signal_gateway_source())
    receiver = _start(session, definition, user_id, "Fulfilment")
    sender = _start(session, definition, user_id, "Order")
    _complete(session, receiver, user_id)
    _complete(session, sender, user_id)
    receiver_id = receiver.id
    api.publish_signal(
        session,
        tenant_id="orders",
        signal_name="Notice",
        user_id=user_id,
        occurrence_id="race",
        published_at=NOW,
    )
    session.commit()
    with Session(session.get_bind()) as fresh:
        if winner == "message":
            assert api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW) == 1
        else:
            assert [
                r.status
                for r in api.run_signal_deliveries(fresh, tenant_id="orders", now=NOW)
            ] == ["delivered"]
        fresh.commit()
    with Session(session.get_bind()) as fresh:
        instance = fresh.get(ProcessInstanceModel, receiver_id)
        expected = f"{winner}_won"
        pending = api.get_pending_tasks(fresh, tenant_id="orders", user_id=user_id)
        assert {item.task_name for item in pending} == {expected}
        assert (
            fresh.scalar(
                select(SignalSubscriptionModel).where(
                    SignalSubscriptionModel.process_instance_id == receiver_id,
                    SignalSubscriptionModel.active.is_(True),
                )
            )
            is None
        )
        if winner == "message":
            assert [
                r.status
                for r in api.run_signal_deliveries(fresh, tenant_id="orders", now=NOW)
            ] == ["skipped"]
        else:
            assert api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW) == 1
            assert _jobs(fresh) == []
        fresh.refresh(instance)
        workflow = _restore_workflow(instance.workflow_state_json)
        from SpiffWorkflow.util.task import TaskState

        assert [
            t.task_spec.name for t in workflow.get_tasks(state=TaskState.READY)
        ] == [expected]
        fresh.commit()


def test_gateway_routes_same_named_messages_to_exact_catch(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=GATEWAY_SAMPLE.read_text("utf-8"))
    receiver = _start(session, definition, user_id, "receiver")
    sender = _start(session, definition, user_id, "sender")
    receiver_id = receiver.id
    sender_id = sender.id

    def complete_send(db, process_id, task_name):
        task = next(
            task
            for task in api.get_pending_tasks(db, tenant_id="orders", user_id=user_id)
            if task.task_name == task_name and task.process_instance_id == process_id
        )
        api.execute_command(db, api.ClaimTaskCommand("orders", task.id, user_id))
        api.execute_command(
            db, api.CompleteTaskCommand("orders", task.id, user_id, completed_at=NOW)
        )

    complete_send(session, sender_id, "send_b")
    complete_send(session, sender_id, "send_a")
    session.commit()

    with Session(session.get_bind()) as fresh:
        assert (
            api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW, limit=1) == 1
        )
        fresh.commit()

    with Session(session.get_bind()) as fresh:
        complete_send(fresh, receiver_id, "send_signal")
        fresh.commit()

    with Session(session.get_bind()) as fresh:
        assert api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW) == 1
        pending = api.get_pending_tasks(fresh, tenant_id="orders", user_id=user_id)
        assert [
            task.task_name
            for task in pending
            if task.process_instance_id == receiver_id
        ] == ["won_b"]
        assert _jobs(fresh) == []


@pytest.mark.parametrize(
    "enqueue", ["before_wait", "while_waiting", "after_win", "legacy"]
)
def test_queued_message_cannot_win_a_later_gateway_activation(session, enqueue):
    user_id = _tenant(session)
    source = _signal_gateway_source().replace(
        'sourceRef="signal_won" targetRef="signal_end"',
        'sourceRef="signal_won" targetRef="wait_race"',
    )
    definition = _deploy(session, user_id, source=source)
    receiver = _start(session, definition, user_id, "Fulfilment")
    sender = _start(session, definition, user_id, "Order")
    receiver_id, definition_id = receiver.id, definition.id
    if enqueue == "before_wait":
        _complete(session, sender, user_id)
    _complete(session, receiver, user_id)
    if enqueue in {"while_waiting", "legacy"}:
        _complete(session, sender, user_id)
    if enqueue == "legacy":
        (job,) = _jobs(session)
        job.payload_json = {
            name: value
            for name, value in job.payload_json.items()
            if name != "gateway_activations"
        }
    api.publish_signal(
        session,
        tenant_id="orders",
        signal_name="Notice",
        user_id=user_id,
        occurrence_id="first-activation",
        published_at=NOW,
    )
    deliveries = api.run_signal_deliveries(session, tenant_id="orders", now=NOW)
    assert [delivery.status for delivery in deliveries] == ["delivered"]
    if enqueue == "after_win":
        _complete(session, sender, user_id)
    session.commit()

    with Session(session.get_bind()) as fresh:
        receiver = fresh.get(ProcessInstanceModel, receiver_id)
        _complete(fresh, receiver, user_id)
        assert receiver.status == "waiting"
        fresh.commit()

    with Session(session.get_bind()) as fresh:
        assert api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW) == 1
        assert _jobs(fresh) == []
        assert fresh.get(ProcessInstanceModel, receiver_id).status == "waiting"
        assert api.get_pending_tasks(fresh, tenant_id="orders", user_id=user_id) == []
        definition = fresh.get(BpmnProcessDefinitionModel, definition_id)
        new_sender = _start(fresh, definition, user_id, "Order")
        _complete(fresh, new_sender, user_id)
        fresh.commit()

    with Session(session.get_bind()) as fresh:
        assert api.run_due_scheduler_jobs(fresh, tenant_id="orders", now=NOW) == 1
        assert _jobs(fresh) == []
        pending = api.get_pending_tasks(fresh, tenant_id="orders", user_id=user_id)
        assert [
            task.task_name
            for task in pending
            if task.process_instance_id == receiver_id
        ] == ["message_won"]


def test_early_gateway_message_waits_for_first_activation(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=_signal_gateway_source())
    receiver = _start(session, definition, user_id, "Fulfilment")
    sender = _start(session, definition, user_id, "Order")
    _complete(session, sender, user_id)
    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 0
    assert _jobs(session)[0].payload_json["delivery_status"] == "waiting_for_recipient"
    _complete(session, receiver, user_id)
    assert (
        api.run_due_scheduler_jobs(
            session, tenant_id="orders", now=NOW + timedelta(seconds=5)
        )
        == 1
    )
    assert _jobs(session) == []
    assert [
        task.task_name
        for task in api.get_pending_tasks(session, tenant_id="orders", user_id=user_id)
    ] == ["message_won"]


def test_message_delivery_reaches_collaborator_with_another_version_snapshot(
    session: Session,
) -> None:
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    receiver = _start(session, definition, user_id, "Fulfilment")
    sender = _start(session, definition, user_id, "Order")
    _complete(session, receiver, user_id)
    original = session.get(ProcessModelBpmnVersionModel, receiver.bpmn_version_id)
    assert original is not None
    other_snapshot = ProcessModelBpmnVersionModel(
        m8f_tenant_id="orders",
        process_model_identifier=original.process_model_identifier,
        bpmn_xml_hash=original.bpmn_xml_hash,
        bpmn_xml_file_contents=original.bpmn_xml_file_contents,
        dmn_xml_hash=sha256(b"<definitions />").hexdigest(),
        dmn_xml_file_contents="<definitions />",
        created_at=NOW,
    )
    session.add(other_snapshot)
    session.flush()
    receiver.bpmn_version_id = other_snapshot.id
    session.flush()

    _complete(session, sender, user_id)

    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 1
    assert receiver.status == "complete"


@pytest.mark.parametrize("ambiguous", [False, True])
def test_gateway_message_retries_while_its_activation_is_suspended_or_ambiguous(
    session, ambiguous
):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=_signal_gateway_source())
    recipient = _start(session, definition, user_id, "Fulfilment")
    _complete(session, recipient, user_id)
    if ambiguous:
        other = _start(session, definition, user_id, "Fulfilment")
        _complete(session, other, user_id)
    sender = _start(session, definition, user_id, "Order")
    _complete(session, sender, user_id)

    if ambiguous:
        assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 0
        assert (
            _jobs(session)[0].payload_json["delivery_status"] == "ambiguous_recipient"
        )
        api.execute_command(
            session, api.SuspendProcessInstanceCommand("orders", other.id, user_id)
        )
    else:
        api.execute_command(
            session, api.SuspendProcessInstanceCommand("orders", recipient.id, user_id)
        )
        assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 0
        assert (
            _jobs(session)[0].payload_json["delivery_status"] == "waiting_for_recipient"
        )
        api.execute_command(
            session, api.ResumeProcessInstanceCommand("orders", recipient.id, user_id)
        )

    assert (
        api.run_due_scheduler_jobs(
            session, tenant_id="orders", now=NOW + timedelta(seconds=5)
        )
        == 1
    )
    assert _jobs(session) == []
    pending = api.get_pending_tasks(session, tenant_id="orders", user_id=user_id)
    assert [(task.process_instance_id, task.task_name) for task in pending] == [
        (recipient.id, "message_won")
    ]


def test_gateway_restores_exact_message_output_after_selection():
    source = GATEWAY_SAMPLE.read_bytes()
    workflow = _build_workflow(
        bpmn_xml=source,
        dmn_xml=None,
        bpmn_process_id="receiver",
        collaboration=read_collaboration(source),
    )
    workflow.do_engine_steps()
    (gateway,) = workflow.get_tasks(state=TaskState.WAITING, spec_name="wait")
    definitions = gateway.task_spec.event_definition.event_definitions
    outputs = [output.name for output in gateway.task_spec.outputs]
    first = definitions[outputs.index("catch_a")]
    second = definitions[outputs.index("catch_b")]
    assert first == second and first is not second
    gateway.task_spec.catch(gateway, BpmnEvent(second, payload={}))
    gateway.task_spec._update(gateway)

    restored = _restore_workflow(_WORKFLOW_SERIALIZER.serialize_json(workflow))
    restored.do_engine_steps()
    assert {
        task.task_spec.name for task in restored.get_tasks(state=TaskState.READY)
    } == {"send_signal", "won_b"}


def _instances(session):
    return list(
        session.scalars(select(ProcessInstanceModel).order_by(ProcessInstanceModel.id))
    )


class FailingCollaborationTimerConnector:
    connector_key = "timer-test"

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (api.ServiceTaskCommandDefinition("timer-test", "Fail"),)

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        raise RuntimeError("timer-started collaboration task failed")


def test_deploy_preserves_pools_and_flows_and_validates_references(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    metadata = definition.collaboration_metadata
    assert definition.bpmn_identifier == metadata["id"] == "OrderCollaboration"
    assert definition.source_bpmn_xml == SOURCE
    assert definition.process_xml_digest == sha256(SOURCE.encode()).hexdigest()
    assert metadata["executable_process_ids"] == ["Order", "Fulfilment"]
    assert metadata["participants"][2]["process_ref"] is None
    assert metadata["message_flows"][0]["message_ref"] == "NewOrder"
    assert metadata["message_flows"][1]["routed_message_ref"] == "ConfirmOrder"
    assert metadata["message_flows"][2]["target_kind"] is None
    assert _deploy(session, user_id).id == definition.id
    with pytest.raises(api.ValidationError, match="unknown endpoint"):
        _deploy(
            session,
            user_id,
            source=SOURCE.replace('targetRef="ExternalPool"', 'targetRef="Missing"'),
        )
    with pytest.raises(api.ValidationError, match="matching message references"):
        _deploy(
            session,
            user_id,
            source=SOURCE.replace(
                'messageRef="orders:NewOrder"/>', 'messageRef="ConfirmOrder"/>', 1
            ),
        )
    with pytest.raises(api.ValidationError, match="process id is required"):
        _start(session, definition, user_id, None)
    assert _instances(session) == []
    assert len(list(session.scalars(select(BpmnProcessDefinitionModel)))) == 1


@pytest.mark.parametrize(
    "digest", ["host-release", sha256(b"model-generation:1:orders.bpmn").hexdigest()]
)
def test_explicit_deployment_digest_preserves_source_and_is_idempotent(session, digest):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, process_xml_digest=digest)
    assert definition.process_xml_digest == digest
    assert definition.source_bpmn_xml == SOURCE
    assert definition.collaboration_metadata["executable_process_ids"] == [
        "Order",
        "Fulfilment",
    ]
    assert _deploy(session, user_id, process_xml_digest=digest).id == definition.id
    default = _deploy(session, user_id)
    assert default.id != definition.id
    assert default.process_xml_digest == sha256(SOURCE.encode()).hexdigest()
    assert len(list(session.scalars(select(BpmnProcessDefinitionModel)))) == 2


def test_dmn_only_release_preserves_each_collaboration_definition(session):
    user_id = _tenant(session)
    original_dmn = (Path(__file__).parent / "fixtures/check_eligibility.dmn").read_text(
        encoding="utf-8"
    )
    updated_dmn = original_dmn.replace("500", "750")
    assert updated_dmn != original_dmn
    original = _deploy(
        session,
        user_id,
        process_xml_digest="release-one",
        source_dmn_xml=original_dmn,
    )
    original_id = original.id
    updated = _deploy(
        session,
        user_id,
        process_xml_digest="release-two",
        source_dmn_xml=updated_dmn,
    )
    updated_id = updated.id
    assert original_id != updated_id

    for definition_id, digest, dmn in (
        (original_id, "release-one", original_dmn),
        (updated_id, "release-two", updated_dmn),
    ):
        session.expire_all()
        stored = session.get(BpmnProcessDefinitionModel, definition_id)
        assert stored is not None
        assert stored.source_bpmn_xml == SOURCE
        assert stored.source_dmn_xml == dmn
        assert stored.process_xml_digest == digest
        assert stored.process_model_identifier == "order-model"
        assert stored.collaboration_metadata["id"] == "OrderCollaboration"
        assert (
            _deploy(session, user_id, process_xml_digest=digest, source_dmn_xml=dmn).id
            == definition_id
        )

    session.expire_all()
    definitions = session.scalars(
        select(BpmnProcessDefinitionModel).order_by(BpmnProcessDefinitionModel.id)
    ).all()
    assert [
        (definition.id, definition.source_dmn_xml) for definition in definitions
    ] == [
        (original_id, original_dmn),
        (updated_id, updated_dmn),
    ]


@pytest.mark.parametrize("conflict", ["bpmn", "model", "dmn", "single-process"])
def test_explicit_collaboration_digest_rejects_conflicting_imports(session, conflict):
    user_id = _tenant(session)
    dmn = (Path(__file__).parent / "fixtures/check_eligibility.dmn").read_text(
        encoding="utf-8"
    )
    definition = _deploy(
        session, user_id, process_xml_digest="release-one", source_dmn_xml=dmn
    )
    definition_id = definition.id
    kwargs = {
        "source": SOURCE,
        "model_id": "order-model",
        "source_dmn_xml": dmn,
    }
    if conflict == "bpmn":
        kwargs["source"] = SOURCE.replace('name="Order"', 'name="Changed Order"')
    elif conflict == "model":
        kwargs["model_id"] = "another-model"
    elif conflict == "dmn":
        kwargs["source_dmn_xml"] = dmn + "\n"
    else:
        kwargs["source"] = (
            Path(__file__).parent / "fixtures/invoice_approval_poc.bpmn"
        ).read_text(encoding="utf-8")
    with pytest.raises(
        api.ValidationError, match="conflicts with an existing collaboration version"
    ):
        _deploy(session, user_id, process_xml_digest="release-one", **kwargs)
    session.expire_all()
    stored = session.get(BpmnProcessDefinitionModel, definition_id)
    assert stored.source_bpmn_xml == SOURCE
    assert stored.source_dmn_xml == dmn
    assert stored.process_model_identifier == "order-model"
    assert len(list(session.scalars(select(BpmnProcessDefinitionModel)))) == 1
    assert (
        _deploy(session, user_id, process_xml_digest="release-one").source_dmn_xml
        == dmn
    )


def _pools(*executable: bool | None) -> str:
    """A collaboration with one pool per flag; ``None`` is a black-box pool."""
    participants = processes = ""
    for index, flag in enumerate(executable):
        reference = "" if flag is None else f' processRef="Process_{index}"'
        participants += f'<bpmn:participant id="Pool_{index}"{reference}/>'
        if flag is not None:
            processes += (
                f'<bpmn:process id="Process_{index}" '
                f'isExecutable="{str(flag).lower()}">'
                f'<bpmn:startEvent id="Begin_{index}"/>'
                f'<bpmn:userTask id="Task_{index}"/>'
                f'<bpmn:sequenceFlow id="Flow_{index}" sourceRef="Begin_{index}" '
                f'targetRef="Task_{index}"/></bpmn:process>'
            )
    return (
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'id="Definitions" targetNamespace="urn:test:pools">'
        f'<bpmn:collaboration id="Pools">{participants}</bpmn:collaboration>'
        f"{processes}</bpmn:definitions>"
    )


@pytest.mark.parametrize(
    "pools",
    [(True, None), (True, False), (False, True)],
    ids=["black-box-pool", "non-executable-pool", "non-executable-pool-first"],
)
def test_one_executable_pool_deploys_and_starts_as_a_single_process(session, pools):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=_pools(*pools))
    assert definition.collaboration_metadata is None
    assert definition.bpmn_identifier == f"Process_{pools.index(True)}"

    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id="orders",
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user_id,
            started_at=NOW,
        ),
    )
    assert instance.status == "user_input_required"


@pytest.mark.parametrize(
    "pools",
    [(False, None), (False, False), (None, None)],
    ids=["black-box-pool", "non-executable-pools", "black-box-pools"],
)
def test_deploy_rejects_collaboration_without_an_executable_pool(session, pools):
    user_id = _tenant(session)
    with pytest.raises(
        api.ValidationError, match="two executable participant processes"
    ):
        _deploy(session, user_id, source=_pools(*pools))
    assert session.scalars(select(BpmnProcessDefinitionModel)).all() == []


def test_two_executable_pools_deploy_as_a_collaboration(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=_pools(True, True, False))
    assert definition.bpmn_identifier == "Pools"
    assert definition.collaboration_metadata["executable_process_ids"] == [
        "Process_0",
        "Process_1",
    ]
    instance = _start(session, definition, user_id, "Process_1")
    assert instance.status == "user_input_required"


def test_collaboration_message_then_signal_advances_the_same_participant(session):
    user_id = _tenant(session)
    source = (
        SOURCE.replace(
            '<bpmn:collaboration id="OrderCollaboration">',
            '<bpmn:signal id="Release" name="Release fulfilment"/>'
            '<bpmn:collaboration id="OrderCollaboration">',
        )
        .replace(
            '<bpmn:endEvent id="FulfilmentComplete"/>',
            '<bpmn:intermediateCatchEvent id="ReleaseCatch">'
            '<bpmn:signalEventDefinition signalRef="orders:Release"/>'
            "</bpmn:intermediateCatchEvent>"
            '<bpmn:endEvent id="FulfilmentComplete"/>'
            '<bpmn:sequenceFlow id="Released" sourceRef="ReleaseCatch"'
            ' targetRef="FulfilmentComplete"/>',
        )
        .replace(
            'sourceRef="FulfilmentCatch" targetRef="FulfilmentComplete"',
            'sourceRef="FulfilmentCatch" targetRef="ReleaseCatch"',
        )
    )
    definition = _deploy(session, user_id, source=source)
    fulfilment = _start(session, definition, user_id, "Fulfilment")
    _complete(session, fulfilment, user_id)
    order = _start(session, definition, user_id, "Order")
    _complete(session, order, user_id)
    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 1
    assert fulfilment.status == "waiting"
    api.execute_command(
        session,
        api.PublishSignalCommand(
            tenant_id="orders",
            signal_name="Release fulfilment",
            user_id=user_id,
            occurrence_id="release-order-123",
            published_at=NOW,
        ),
    )
    deliveries = api.execute_command(
        session, api.RunSignalDeliveriesCommand(tenant_id="orders", now=NOW)
    )
    assert [
        (delivery.process_instance_id, delivery.status) for delivery in deliveries
    ] == [(fulfilment.id, "delivered")]
    assert fulfilment.status == "complete"


def test_message_starts_exact_event_and_is_delivered_once(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    sender = _start(session, definition, user_id, "Order", key=None, message_start=True)
    _complete(session, sender, user_id)
    assert sender.status == "complete"
    assert len(_jobs(session)) == 1
    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 1
    order, fulfilment = _instances(session)
    assert order.id == sender.id
    assert fulfilment.status == "complete"
    assert fulfilment.process_initiator_id == user_id
    assert (
        fulfilment.collaboration_correlation_key == order.collaboration_correlation_key
    )
    assert fulfilment.bpmn_version_id == order.bpmn_version_id
    states = {
        task.task_definition.properties_json["__m8f_task_identifier"]: task.state
        for task in fulfilment.tasks
    }
    assert states["FulfilmentMessageStart"] == "COMPLETED"
    assert states.get("UnrelatedMessageStart") != "COMPLETED"
    assert states.get("FulfilmentStart") != "COMPLETED"
    assert api.run_due_scheduler_jobs(session, now=NOW) == 0


def test_keyed_collaboration_start_conflicts_on_correlation_key(
    session: Session,
) -> None:
    user_id = _tenant(session, "collaboration-idempotency")
    definition = _deploy(
        session,
        user_id,
        tenant_id="collaboration-idempotency",
        model_id="collaboration-idempotency-model",
    )
    common = {
        "tenant_id": "collaboration-idempotency",
        "bpmn_process_definition_id": definition.id,
        "process_initiator_id": user_id,
        "bpmn_process_id": "Order",
        "start_key": "same-collaboration-start-key",
        "start_caller_id": "collaboration-host",
        "started_at": NOW,
    }
    first = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **common,
            collaboration_correlation_key="order-correlation-a",
        ),
    )
    repeated = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **common,
            collaboration_correlation_key="order-correlation-a",
        ),
    )

    assert first.created is True
    assert repeated.created is False
    assert repeated.instance.id == first.instance.id
    assert repeated.instance.collaboration_correlation_key == "order-correlation-a"
    with pytest.raises(StartKeyConflictError, match="different request inputs"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                **common,
                collaboration_correlation_key="order-correlation-b",
            ),
        )


def test_message_waits_until_exact_correlated_catch_is_ready(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    sender = _start(session, definition, user_id, "Order")
    recipient = _start(session, definition, user_id, "Fulfilment")
    wrong_key = _start(session, definition, user_id, "Fulfilment", key="ORDER-123")
    _complete(session, wrong_key, user_id)
    _complete(session, sender, user_id)
    assert api.run_due_scheduler_jobs(session, tenant_id="orders", now=NOW) == 0
    assert _jobs(session)[0].payload_json["delivery_status"] == "waiting_for_recipient"
    _complete(session, recipient, user_id)
    assert recipient.status == "waiting"
    assert (
        api.run_due_scheduler_jobs(
            session, tenant_id="orders", now=NOW + timedelta(seconds=5)
        )
        == 1
    )
    assert recipient.status == "complete"
    assert wrong_key.status == "waiting"
    assert definition.bpmn_identifier == "OrderCollaboration"
    identifiers = set(session.scalars(select(TaskDefinitionModel.bpmn_identifier)))
    assert {"Order::Start", "Fulfilment::Start"} <= identifiers


def test_ambiguous_catch_defers_and_ignores_suspended_instance(session):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    first = _start(session, definition, user_id, "Fulfilment")
    second = _start(session, definition, user_id, "Fulfilment")
    sender = _start(session, definition, user_id, "Order")
    for instance in (first, second, sender):
        _complete(session, instance, user_id)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 0
    assert _jobs(session)[0].payload_json["delivery_status"] == "ambiguous_recipient"
    api.execute_command(
        session,
        api.SuspendProcessInstanceCommand(
            tenant_id="orders", process_instance_id=second.id, user_id=user_id
        ),
    )
    assert api.run_due_scheduler_jobs(session, now=NOW + timedelta(seconds=5)) == 1
    assert first.status == "complete"
    assert second.status == "suspended"


@pytest.mark.parametrize(
    "deployment", ["changed-source", "same-source-release", "copied-model"]
)
def test_correlation_is_scoped_to_tenant_and_deployment_version(session, deployment):
    user_id = _tenant(session)
    other_user = _tenant(session, "other")
    definition = _deploy(session, user_id)
    next_version = _deploy(
        session,
        user_id,
        source=(
            SOURCE.replace('name="Order"', 'name="Order 2"')
            if deployment == "changed-source"
            else SOURCE
        ),
        model_id="copied-order-model"
        if deployment == "copied-model"
        else "order-model",
        process_xml_digest="independent-deployment",
    )
    other_tenant = _deploy(session, other_user, tenant_id="other")
    sender = _start(session, definition, user_id, "Order")
    wrong_version = _start(session, next_version, user_id, "Fulfilment")
    wrong_tenant = _start(
        session, other_tenant, other_user, "Fulfilment", tenant_id="other"
    )
    _complete(session, wrong_version, user_id)
    _complete(session, wrong_tenant, other_user, tenant_id="other")
    _complete(session, sender, user_id)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 0
    target = _start(session, definition, user_id, "Fulfilment")
    _complete(session, target, user_id)
    assert api.run_due_scheduler_jobs(session, now=NOW + timedelta(seconds=5)) == 1
    assert target.status == "complete"
    assert wrong_version.status == wrong_tenant.status == "waiting"


def test_sender_and_delivery_rollback_with_caller_transactions(session, engine):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    sender = _start(session, definition, user_id, "Order", message_start=True)
    session.commit()
    with engine.connect() as connection:
        transaction = connection.begin()
        _complete(connection, sender, user_id)
        assert connection.execute(select(SchedulerJobModel.id)).scalar_one()
        transaction.rollback()
    session.expire_all()
    assert _jobs(session) == []
    assert sender.status == "user_input_required"

    _complete(session, sender, user_id)
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert len(_instances(session)) == 2
    session.rollback()
    assert len(_instances(session)) == 1
    assert len(_jobs(session)) == 1
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert len(_instances(session)) == 2


def test_failed_message_start_can_retry_without_duplicate_instances(
    session, monkeypatch
):
    user_id = _tenant(session)
    definition = _deploy(session, user_id)
    sender = _start(session, definition, user_id, "Order", message_start=True)
    _complete(session, sender, user_id)
    start = collaboration_delivery._start_collaboration_participant

    def fail_after_start(*args, **kwargs):
        start(*args, **kwargs)
        raise api.ValidationError("simulated failure before delivery is acknowledged")

    with monkeypatch.context() as patch:
        patch.setattr(
            collaboration_delivery, "_start_collaboration_participant", fail_after_start
        )
        with pytest.raises(api.ValidationError, match="simulated failure"):
            api.run_due_scheduler_jobs(session, now=NOW)
    assert len(_instances(session)) == 1
    assert not _jobs(session)[0].is_locked
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert len(_instances(session)) == 2
    assert _jobs(session) == []


@pytest.mark.parametrize("digest", [None, "timer-release"])
def test_collaboration_timers_target_participants_and_are_not_rearmed_on_reimport(
    session,
    digest,
):
    user_id = _tenant(session)
    timer = """
    <bpmn:startEvent id="{prefix}Timer">
      <bpmn:timerEventDefinition><bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="{prefix}TimerFlow" sourceRef="{prefix}Timer"
                       targetRef="{target}"/>
    """
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        '<bpmn:startEvent id="OrderStart"/>'
        + timer.format(prefix="Order", target="ApproveOrder"),
    ).replace(
        '<bpmn:startEvent id="FulfilmentStart"/>',
        '<bpmn:startEvent id="FulfilmentStart"/>'
        + timer.format(prefix="Fulfilment", target="FulfilmentComplete"),
    )
    definition = _deploy(session, user_id, source=source, process_xml_digest=digest)
    assert {
        job.payload_json["timer_task"]["bpmn_process_id"] for job in _jobs(session)
    } == {
        "Order",
        "Fulfilment",
    }
    assert api.run_due_scheduler_jobs(session, now=NOW) == 2
    assert _instances(session) == []
    assert api.run_due_scheduler_jobs(session, now=NOW) == 2
    assert {instance.status for instance in _instances(session)} == {
        "user_input_required",
        "complete",
    }
    assert (
        _deploy(session, user_id, source=source, process_xml_digest=digest).id
        == definition.id
    )
    assert _jobs(session) == []


def test_collaboration_timer_start_does_not_activate_plain_start_path(session):
    user_id = _tenant(session)
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        '<bpmn:startEvent id="OrderStart"/>'
        """<bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="TimerReview"/>
        <bpmn:userTask id="TimerReview" name="Timer review"/>
        <bpmn:sequenceFlow id="TimerReviewEndFlow" sourceRef="TimerReview"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert _instances(session) == []
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert _jobs(session) == []
    assert api.run_due_scheduler_jobs(session, now=NOW) == 0

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id
            )
        )
    )
    assert {item.task_name for item in work_items} == {"TimerReview"}
    workflow = _restore_workflow(instances[0].workflow_state_json)
    plain_start_tasks = [
        task
        for task in workflow.get_tasks()
        if task.workflow is workflow and task.task_spec.name == "OrderStart"
    ]
    assert len(plain_start_tasks) == 1
    assert plain_start_tasks[0].state == TaskState.CANCELLED


def test_final_cron_occurrence_starts_collaboration_participant(session, monkeypatch):
    user_id = _tenant(session)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: NOW - timedelta(days=1))
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeCycle>0 0 0 1 1 ? 2031</bpmn:timeCycle>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="TimerReview"/>
        <bpmn:userTask id="TimerReview" name="Timer review"/>
        <bpmn:sequenceFlow id="TimerReviewEndFlow" sourceRef="TimerReview"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert _instances(session) == []

    monkeypatch.setattr(cron_timers, "utc_now", lambda: NOW + timedelta(seconds=1))
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert _jobs(session) == []
    assert api.run_due_scheduler_jobs(session, now=NOW) == 0

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id
            )
        )
    )
    assert {item.task_name for item in work_items} == {"TimerReview"}


def test_recurring_cron_timer_start_starts_collaboration_participant_once(
    session, monkeypatch
):
    user_id = _tenant(session)
    clock = [NOW]
    monkeypatch.setattr(cron_timers, "utc_now", lambda: clock[0])
    next_cron_datetime = cron_timers.next_cron_datetime

    def reject_epoch_catch_up(expression: str, after: datetime) -> datetime | None:
        assert after >= NOW - timedelta(days=1), "cron timer replayed from the epoch"
        return next_cron_datetime(expression, after)

    monkeypatch.setattr(cron_timers, "next_cron_datetime", reject_epoch_catch_up)
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeCycle>0 0/1 * * * ?</bpmn:timeCycle>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="TimerReview"/>
        <bpmn:userTask id="TimerReview" name="Timer review"/>
        <bpmn:sequenceFlow id="TimerReviewEndFlow" sourceRef="TimerReview"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    first_fire = NOW + timedelta(minutes=1)
    clock[0] = first_fire
    assert api.run_due_scheduler_jobs(session, now=first_fire) == 1
    clock[0] = first_fire + timedelta(seconds=1)
    assert api.run_due_scheduler_jobs(session, now=clock[0]) == 1

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert {item.task_name for item in work_items} == {"TimerReview"}

    second_fire = first_fire + timedelta(minutes=1)
    clock[0] = second_fire
    assert api.run_due_scheduler_jobs(session, now=second_fire) == 1
    clock[0] = second_fire + timedelta(seconds=1)
    assert api.run_due_scheduler_jobs(session, now=clock[0]) == 1

    instances = _instances(session)
    assert len(instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in instances
    )
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id.in_(
                    [instance.id for instance in instances]
                ),
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(work_items) == 2
    assert {item.task_name for item in work_items} == {"TimerReview"}
    cadence_job = next(job for job in _jobs(session) if job.job_type == "timer_start")
    assert cadence_job.run_at == second_fire + timedelta(minutes=1)


def test_failed_collaboration_timer_start_preserves_errored_instance(session):
    user_id = _tenant(session)
    source = SOURCE.replace(
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
    ).replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="OrderTimerFailure"/>
        <bpmn:serviceTask id="OrderTimerFailure" name="Fail timer startup">
          <bpmn:extensionElements>
            <spiffworkflow:serviceTaskOperator id="timer-test/Fail"/>
          </bpmn:extensionElements>
        </bpmn:serviceTask>
        <bpmn:sequenceFlow id="OrderTimerEndFlow" sourceRef="OrderTimerFailure"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()
    assert _instances(session) == []

    registry = api.ServiceTaskRegistry(
        connectors=(FailingCollaborationTimerConnector(),)
    )
    with api.service_task_registry_scope(registry):
        assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.error
    assert _jobs(session) == []


def test_script_failure_during_collaboration_timer_start_preserves_instance(session):
    user_id = _tenant(session)
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="OrderTimerFailure"/>
        <bpmn:scriptTask id="OrderTimerFailure" name="Fail timer startup">
          <bpmn:script>raise RuntimeError("timer-started script failed")</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="OrderTimerEndFlow" sourceRef="OrderTimerFailure"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()
    assert _instances(session) == []

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.error
    assert _jobs(session) == []


def test_collaboration_timer_script_failure_rolls_back_with_caller(
    session, monkeypatch
):
    user_id = _tenant(session)
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="OrderTimerFailure"/>
        <bpmn:scriptTask id="OrderTimerFailure" name="Fail once">
          <bpmn:script>timer_script_succeeded = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="OrderTimerEndFlow" sourceRef="OrderTimerFailure"
                           targetRef="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()
    assert _instances(session) == []

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_once(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("timer-started script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_once)
    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    assert len(_instances(session)) == 1
    assert _instances(session)[0].status == api.ProcessInstanceStatus.error
    session.rollback()
    session.expunge_all()

    assert _instances(session) == []
    assert _jobs(session)
    assert api.run_due_scheduler_jobs(session, now=NOW + timedelta(seconds=1)) == 1
    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.complete
    assert calls == 2


def test_compensation_failure_during_collaboration_timer_start_preserves_instance(
    session,
):
    user_id = _tenant(session)
    source = SOURCE.replace(
        '<bpmn:startEvent id="OrderStart"/>',
        """<bpmn:startEvent id="OrderStart"/>
        <bpmn:startEvent id="OrderTimer">
          <bpmn:timerEventDefinition>
            <bpmn:timeDate>2031-01-01T00:00:00Z</bpmn:timeDate>
          </bpmn:timerEventDefinition>
        </bpmn:startEvent>
        <bpmn:sequenceFlow id="OrderTimerFlow" sourceRef="OrderTimer"
                           targetRef="OrderCompensableWork"/>""",
    ).replace(
        '<bpmn:endEvent id="OrderEnd"/>',
        """<bpmn:scriptTask id="OrderCompensableWork">
          <bpmn:script>receipt = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:boundaryEvent id="OrderCompensationBinding"
                            attachedToRef="OrderCompensableWork"
                            cancelActivity="false">
          <bpmn:compensateEventDefinition/>
        </bpmn:boundaryEvent>
        <bpmn:association id="OrderCompensationAssociation"
                          sourceRef="OrderCompensationBinding"
                          targetRef="OrderCompensationFailure"/>
        <bpmn:scriptTask id="OrderCompensationFailure"
                         isForCompensation="true">
          <bpmn:script>raise RuntimeError("compensation failed")</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:intermediateThrowEvent id="OrderCompensate">
          <bpmn:compensateEventDefinition/>
        </bpmn:intermediateThrowEvent>
        <bpmn:sequenceFlow id="OrderWorkToCompensate"
                           sourceRef="OrderCompensableWork"
                           targetRef="OrderCompensate"/>
        <bpmn:sequenceFlow id="OrderCompensateToEnd"
                           sourceRef="OrderCompensate" targetRef="OrderEnd"/>
        <bpmn:endEvent id="OrderEnd"/>""",
    )
    _deploy(session, user_id, source=source)

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()
    assert _instances(session) == []

    assert api.run_due_scheduler_jobs(session, now=NOW) == 1
    session.commit()

    instances = _instances(session)
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.error
    assert _jobs(session) == []


def test_concurrent_task_completion_and_delivery_keep_both_branches(
    session, engine, monkeypatch
):
    source = (
        SOURCE.replace(
            '<bpmn:userTask id="PrepareFulfilment"',
            '<bpmn:parallelGateway id="FulfilmentSplit"/>'
            '<bpmn:parallelGateway id="FulfilmentJoin"/>'
            '<bpmn:userTask id="PrepareFulfilment"',
        )
        .replace(
            'sourceRef="FulfilmentStart" targetRef="PrepareFulfilment"/>',
            'sourceRef="FulfilmentStart" targetRef="FulfilmentSplit"/>'
            '<bpmn:sequenceFlow id="SplitPreparation" sourceRef="FulfilmentSplit"'
            ' targetRef="PrepareFulfilment"/>'
            '<bpmn:sequenceFlow id="SplitCatch" sourceRef="FulfilmentSplit"'
            ' targetRef="FulfilmentCatch"/>'
            '<bpmn:sequenceFlow id="Joined" sourceRef="FulfilmentJoin"'
            ' targetRef="FulfilmentComplete"/>',
        )
        .replace(
            'sourceRef="PrepareFulfilment" targetRef="FulfilmentCatch"',
            'sourceRef="PrepareFulfilment" targetRef="FulfilmentJoin"',
        )
        .replace(
            'sourceRef="FulfilmentCatch" targetRef="FulfilmentComplete"',
            'sourceRef="FulfilmentCatch" targetRef="FulfilmentJoin"',
        )
    )
    user_id = _tenant(session)
    definition = _deploy(session, user_id, source=source)
    sender = _start(session, definition, user_id, "Order")
    recipient = _start(session, definition, user_id, "Fulfilment")
    _complete(session, sender, user_id)
    item_id = recipient.work_items[0].id
    api.execute_command(session, api.ClaimTaskCommand("orders", item_id, user_id))
    session.commit()

    delivering = Event()
    completing = Event()
    advance = collaboration_delivery._advance_waiting_workflow
    lock = tasks.lock_collaboration_instance

    def pause_delivery(*args, **kwargs):
        delivering.set()
        assert completing.wait(5)
        return advance(*args, **kwargs)

    def signal_completion(*args, **kwargs):
        completing.set()
        return lock(*args, **kwargs)

    def deliver():
        with Session(engine) as worker, worker.begin():
            return api.run_due_scheduler_jobs(worker, now=NOW)

    def complete():
        assert delivering.wait(5)
        with Session(engine) as worker, worker.begin():
            api.execute_command(
                worker,
                api.CompleteTaskCommand("orders", item_id, user_id, completed_at=NOW),
            )

    monkeypatch.setattr(
        collaboration_delivery, "_advance_waiting_workflow", pause_delivery
    )
    monkeypatch.setattr(tasks, "lock_collaboration_instance", signal_completion)
    with ThreadPoolExecutor(max_workers=2) as executor:
        delivery = executor.submit(deliver)
        completion = executor.submit(complete)
        assert delivery.result(timeout=15) == 1
        completion.result(timeout=15)
    session.expire_all()
    assert recipient.status == "complete"
    assert _jobs(session) == []
