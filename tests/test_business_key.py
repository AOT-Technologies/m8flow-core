#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import event, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_session_factory
from m8flow_core.models import (
    BpmnProcessModel,
    M8flowTenantModel,
    ProcessInstanceModel,
)
from m8flow_core.models.process_instance import ProcessInstanceStatus
from m8flow_core.services import process_instance_reactivation, process_instances
from m8flow_core.services.workflow_engine import (
    _restore_workflow,
    _RuntimeServiceTaskScriptEngine,
)
from test_event_subprocess_start_variants import conditional
from test_event_subprocess_start_variants import model as event_subprocess
from test_signal_publication import (
    data,
    deploy,
    flow,
    model,
    script,
    seed_actor,
    thrower,
)

HELD = [
    "not_started",
    "running",
    "user_input_required",
    "waiting",
    "suspended",
    "error",
    "cancelling",
]
RELEASED = ["complete", "terminated", "cancelled"]
COLLABORATION = (
    Path(__file__).parent / "fixtures/order-fulfilment-collaboration.bpmn"
).read_text(encoding="utf-8")


@pytest.fixture()
def actor(session: Session) -> tuple[str, int]:
    return seed_actor(session, "orders")


def row(
    session: Session,
    actor: tuple[str, int],
    *,
    key: str | None,
    status: str = "running",
    model: str = "orders/create",
) -> ProcessInstanceModel:
    """Insert an instance directly, so only the database can refuse it."""
    instance = ProcessInstanceModel(
        m8f_tenant_id=actor[0],
        process_model_identifier=model,
        process_model_display_name=model,
        process_initiator_id=actor[1],
        status=status,
        business_key=key,
    )
    with session.begin_nested():
        session.add(instance)
    return instance


def test_every_status_either_holds_or_releases_the_key() -> None:
    assert {*HELD, *RELEASED} == {status.value for status in ProcessInstanceStatus}


@pytest.mark.parametrize("status", HELD)
def test_unfinished_instance_holds_its_key(session, actor, status) -> None:
    row(session, actor, key="ORD-1001", status=status)

    with pytest.raises(IntegrityError):
        row(session, actor, key="ORD-1001")

    assert row(session, actor, key="ORD-1001", model="orders/refund").id
    assert row(session, seed_actor(session, "other"), key="ORD-1001").id


@pytest.mark.parametrize("status", RELEASED)
def test_finished_instance_releases_its_key(session, actor, status) -> None:
    finished = row(session, actor, key="ORD-1001", status=status)

    assert row(session, actor, key="ORD-1001").id != finished.id
    assert finished.business_key == "ORD-1001"


def test_keys_are_case_sensitive(session, actor) -> None:
    row(session, actor, key="ORD-1001")

    assert row(session, actor, key="ord-1001").id


def test_instances_without_a_key_are_not_limited(session, actor) -> None:
    first, second = (row(session, actor, key=None) for _ in range(2))

    assert first.id != second.id


@pytest.mark.parametrize("before, after", [("ORD-1", "ORD-2"), ("ORD-1", None)])
def test_key_cannot_change_after_creation(session, actor, before, after) -> None:
    instance = row(session, actor, key=before)

    with pytest.raises(api.InvalidStateError, match="cannot be changed"):
        instance.business_key = after

    assert instance.business_key == before
    instance.business_key = before


def test_key_cannot_be_added_later(session, actor) -> None:
    instance = row(session, actor, key=None)

    with pytest.raises(api.InvalidStateError, match="cannot be changed"):
        instance.business_key = "ORD-1"


@pytest.mark.parametrize(
    "before, after", [("ORD-1", "ORD-2"), ("ORD-1", None), (None, "ORD-1")]
)
def test_database_refuses_a_changed_key(session, actor, before, after) -> None:
    instance = row(session, actor, key=before)
    changed = update(ProcessInstanceModel).where(ProcessInstanceModel.id == instance.id)

    with (
        pytest.raises(IntegrityError, match="cannot be changed"),
        session.begin_nested(),
    ):
        session.execute(changed.values(business_key=after))

    session.execute(changed.values(business_key=before, status="complete"))
    session.refresh(instance)
    assert (instance.business_key, instance.status) == (before, "complete")


def order(code: str = "pass") -> str:
    """A process that runs ``code`` and then waits for a person."""
    return model(
        '<startEvent id="start"/>'
        + flow("start", "prepare")
        + script("prepare", code)
        + flow("prepare", "approve")
        + '<userTask id="approve"/>'
        + flow("approve", "end")
        + '<endEvent id="end"/>'
    )


def start(
    session: Session,
    actor: tuple[str, int],
    definition,
    key: object = None,
    **options: object,
) -> ProcessInstanceModel:
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=definition.id,
            process_initiator_id=actor[1],
            business_key=key,
            **options,
        ),
    )


def terminate(
    session: Session, actor: tuple[str, int], instance: ProcessInstanceModel
) -> None:
    api.execute_command(
        session, api.TerminateProcessInstanceCommand(actor[0], instance.id, actor[1])
    )


def finish_task(session: Session, actor: tuple[str, int]) -> None:
    [item] = api.execute_query(
        session, api.GetPendingTasksQuery(tenant_id=actor[0], user_id=actor[1])
    )
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(session, api.CompleteTaskCommand(actor[0], item.id, actor[1]))


def count(session: Session, entity: type) -> int:
    return session.scalar(select(func.count()).select_from(entity)) or 0


# Core creates an instance in a session of its own, except when the process
# publishes or waits for events: then it uses the caller's transaction.
@pytest.fixture(params=["own-session", "callers-session"])
def definition(request, session: Session, actor: tuple[str, int]):
    xml = order() if request.param == "own-session" else thrower(gated=True)
    deployed = deploy(session, actor, xml)
    session.commit()
    return deployed


def test_second_start_reports_the_unfinished_instance(
    session, actor, definition
) -> None:
    first = start(session, actor, definition, "  ORD-1001 ")
    session.commit()
    assert first.business_key == "ORD-1001"

    with pytest.raises(api.DuplicateBusinessKeyError) as caught:
        start(session, actor, definition, "ORD-1001")
    session.commit()

    assert isinstance(caught.value, api.InvalidStateError)
    assert caught.value.process_instance_id == first.id
    assert caught.value.status == "user_input_required"
    assert caught.value.business_key == "ORD-1001"
    assert caught.value.process_model_identifier == first.process_model_identifier
    assert "ORD-1001" in str(caught.value)
    assert count(session, ProcessInstanceModel) == 1
    assert count(session, BpmnProcessModel) == 1


def test_other_keys_and_keyless_starts_are_independent(
    session, actor, definition
) -> None:
    started = []
    for key in ("ORD-1", "ORD-2", None, None):
        started.append(start(session, actor, definition, key))
        session.commit()

    assert [item.business_key for item in started] == ["ORD-1", "ORD-2", None, None]
    assert len({item.id for item in started}) == 4


def test_every_version_of_a_model_shares_its_keys(session, actor, definition) -> None:
    first = start(session, actor, definition, "ORD-1001")
    session.commit()
    newer = deploy(session, actor, order("version = 2"))
    session.commit()
    assert newer.id != definition.id

    with pytest.raises(api.DuplicateBusinessKeyError) as caught:
        start(session, actor, newer, "ORD-1001")

    assert caught.value.process_instance_id == first.id


@pytest.mark.parametrize(
    "key", ["", "   ", "x" * 256, "a\x00b", "\ud800", 42, ["ORD-1"]]
)
def test_invalid_key_creates_nothing(session, actor, definition, key) -> None:
    with pytest.raises(api.ValidationError, match="business key") as caught:
        start(session, actor, definition, key)

    assert not isinstance(caught.value, api.InvalidStateError)
    assert count(session, ProcessInstanceModel) == 0
    assert count(session, BpmnProcessModel) == 0


def test_normalize_business_key_trims_and_treats_none_as_not_given() -> None:
    assert api.normalize_business_key(" ORD-1001\n") == "ORD-1001"
    assert api.normalize_business_key(None) is None


def test_longest_key_is_stored_whole(session, actor, definition) -> None:
    assert start(session, actor, definition, "é" * 255).business_key == "é" * 255


def test_terminated_key_works_again_in_the_same_transaction(
    session, actor, definition
) -> None:
    first = start(session, actor, definition, "ORD-1001")
    session.commit()

    terminate(session, actor, first)
    second = start(session, actor, definition, "ORD-1001")
    session.commit()

    assert second.id != first.id
    assert (first.status, first.business_key) == ("terminated", "ORD-1001")


def test_completed_key_works_again(session, actor, definition) -> None:
    first = start(session, actor, definition, "ORD-1001")
    with pytest.raises(api.DuplicateBusinessKeyError):
        start(session, actor, definition, "ORD-1001")
    finish_task(session, actor)
    session.commit()
    assert first.status == "complete"

    assert start(session, actor, definition, "ORD-1001").id != first.id


def test_failed_instance_holds_its_key_until_terminated(session, actor) -> None:
    broken = deploy(session, actor, automatic(script("work", "missing_name")))
    repaired = deploy(session, actor, order())
    session.commit()
    with pytest.raises(WorkflowTaskException):
        start(session, actor, broken, "ORD-1001")
    session.commit()
    [failed] = api.list_process_instances(session, tenant_id=actor[0])
    assert failed.status == "error"

    with pytest.raises(api.DuplicateBusinessKeyError) as caught:
        start(session, actor, repaired, "ORD-1001")
    assert caught.value.process_instance_id == failed.id
    assert caught.value.status == "error"

    terminate(session, actor, failed)
    session.commit()
    assert start(session, actor, repaired, "ORD-1001").id != failed.id


@pytest.fixture()
def postgres(engine):
    if engine.dialect.name != "postgresql":
        pytest.skip("SQLite allows one writer, so it refuses these at once")

    def limit_waits(connection) -> None:
        # Not lock_timeout: core sets that itself, and would handle this one too.
        connection.exec_driver_sql("SET LOCAL statement_timeout = '5s'")

    event.listen(engine, "begin", limit_waits)
    yield
    event.remove(engine, "begin", limit_waits)


def held_by_an_older_version(session, actor):
    """An instance of version 1 holds ORD-1; version 2 has never been started."""
    holder = start(session, actor, deploy(session, actor, order()), "ORD-1")
    newer = deploy(session, actor, order("version = 2"))
    session.commit()
    return holder, newer


def test_refused_start_does_not_block_the_next_one(session, actor, postgres) -> None:
    _, newer = held_by_an_older_version(session, actor)

    with pytest.raises(api.DuplicateBusinessKeyError):
        start(session, actor, newer, "ORD-1")

    assert start(session, actor, newer, "ORD-2").status == "user_input_required"
    assert start(session, actor, newer).status == "user_input_required"


def test_reused_key_does_not_block_the_next_start(session, actor, postgres) -> None:
    holder, newer = held_by_an_older_version(session, actor)
    terminate(session, actor, holder)

    assert start(session, actor, newer, "ORD-1").business_key == "ORD-1"

    assert start(session, actor, newer).status == "user_input_required"


def test_key_used_and_freed_in_one_transaction_works_again(
    session, actor, postgres
) -> None:
    definition = deploy(session, actor, order())
    session.commit()
    terminate(session, actor, created(session, actor, definition, "ORD-1"))

    assert start(session, actor, definition, "ORD-1").status == "user_input_required"
    assert start(session, actor, definition).status == "user_input_required"


def created(session, actor, definition, key: object) -> ProcessInstanceModel:
    """Create an instance without starting it, as a crash would leave it."""
    process = BpmnProcessModel(
        m8f_tenant_id=actor[0],
        bpmn_process_definition_id=definition.id,
        properties_json={"root": "p"},
        json_data_hash="",
    )
    session.add(process)
    session.flush()
    return api.execute_command(
        session,
        api.CreateProcessInstanceCommand(
            tenant_id=actor[0],
            process_model_identifier=definition.process_model_identifier,
            process_model_display_name="Order",
            process_initiator_id=actor[1],
            bpmn_process_definition_id=definition.id,
            bpmn_process_id=process.id,
            business_key=key,
        ),
    )


def test_instance_that_never_ran_holds_its_key_until_terminated(
    session, actor, definition
) -> None:
    first = created(session, actor, definition, " ORD-1001 ")
    assert (first.status, first.business_key) == ("not_started", "ORD-1001")

    # Not committed yet, so only this session can see who holds the key.
    with pytest.raises(api.DuplicateBusinessKeyError) as caught:
        start(session, actor, definition, "ORD-1001")
    assert caught.value.process_instance_id == first.id
    with pytest.raises(api.DuplicateBusinessKeyError):
        created(session, actor, definition, "ORD-1001")

    terminate(session, actor, first)
    session.commit()
    assert start(session, actor, definition, "ORD-1001").id != first.id


def test_key_freed_between_insert_and_lookup_is_taken(
    session, actor, definition, monkeypatch
) -> None:
    first = created(session, actor, definition, "ORD-1001")

    def first_ends_now(*_: object, **__: object) -> None:
        first.status = "terminated"
        session.flush()

    monkeypatch.setattr(process_instances, "find_business_key_holder", first_ends_now)
    second = created(session, actor, definition, "ORD-1001")

    assert second.id != first.id
    assert second.business_key == "ORD-1001"


def test_refused_start_keeps_the_callers_earlier_writes(session, actor) -> None:
    definition = deploy(session, actor, thrower(gated=True))
    start(session, actor, definition, "ORD-1001")
    session.commit()
    session.add(M8flowTenantModel(id="kept", name="kept", slug="kept"))
    session.flush()

    with pytest.raises(api.DuplicateBusinessKeyError):
        start(session, actor, definition, "ORD-1001")

    session.commit()
    assert session.get(M8flowTenantModel, "kept") is not None


def test_refused_key_without_a_visible_holder_is_an_error(
    session, actor, definition, monkeypatch
) -> None:
    created(session, actor, definition, "ORD-1001")
    lookups = []

    def nobody(*_: object, **__: object) -> None:
        lookups.append(1)
        assert len(lookups) < 10, "the start must not retry forever"

    monkeypatch.setattr(process_instances, "find_business_key_holder", nobody)

    with pytest.raises(api.InvalidStateError, match="ORD-1001"):
        created(session, actor, definition, "ORD-1001")


def test_callers_rollback_undoes_a_start_in_its_transaction(session, actor) -> None:
    definition = deploy(session, actor, thrower(gated=True))
    session.commit()

    start(session, actor, definition, "ORD-1001")
    session.rollback()

    assert count(session, ProcessInstanceModel) == 0
    assert start(session, actor, definition, "ORD-1001").business_key == "ORD-1001"


def test_participants_of_one_collaboration_share_the_models_keys(
    session, actor
) -> None:
    definition = deploy(session, actor, COLLABORATION, "order-model")
    first = start(session, actor, definition, "ORD-1001", bpmn_process_id="Order")

    with pytest.raises(api.DuplicateBusinessKeyError) as caught:
        start(session, actor, definition, "ORD-1001", bpmn_process_id="Fulfilment")

    assert caught.value.process_instance_id == first.id
    assert count(session, ProcessInstanceModel) == 1


def test_participant_started_by_a_message_has_no_key(session, actor) -> None:
    definition = deploy(session, actor, COLLABORATION, "order-model")
    sender = start(
        session,
        actor,
        definition,
        "ORD-1001",
        bpmn_process_id="Order",
        submission_metadata={"start_fulfilment": "True"},
    )
    finish_task(session, actor)
    assert api.run_due_scheduler_jobs(session, tenant_id=actor[0]) == 1

    keys = {
        item.id: item.business_key
        for item in api.list_process_instances(session, tenant_id=actor[0])
    }
    assert keys.pop(sender.id) == "ORD-1001"
    assert list(keys.values()) == [None]


def automatic(*steps: str, head: str = "") -> str:
    """A process that runs the given elements in a row without stopping."""
    ids = [step.split('id="', 1)[1].split('"', 1)[0] for step in steps]
    chain = ["start", *ids, "end"]
    return model(
        '<startEvent id="start"/>'
        + "".join(steps)
        + "".join(flow(a, b) for a, b in zip(chain, chain[1:], strict=False))
        + '<endEvent id="end"/>'
    ).replace("<process id=", f"{head}<process id=", 1)


def seen(instance: ProcessInstanceModel) -> dict[str, object]:
    return {k: v for k, v in data(instance).items() if k in {"business_key", "seen"}}


@pytest.mark.parametrize(
    "key, submitted, code, expected",
    [
        ("ORD-1", {}, "seen = business_key", {"seen": "ORD-1"}),
        ("ORD-1", {}, "business_key = 'changed'", {}),
        ("ORD-1", {}, "del business_key", {}),
        # A process may already have a variable of its own with this name.
        (
            "ORD-1",
            {"business_key": "form"},
            "seen = business_key",
            {"business_key": "form", "seen": "ORD-1"},
        ),
        (None, {}, "seen = business_key is None", {"seen": True}),
        (None, {}, "business_key = 'own'", {"business_key": "own"}),
        (None, {}, "business_key = None", {"business_key": None}),
        (None, {"business_key": "form"}, "business_key = None", {"business_key": None}),
        (
            None,
            {"business_key": "form"},
            "seen = business_key",
            {"business_key": "form", "seen": "form"},
        ),
        (
            None,
            {"business_key": "form"},
            "business_key = business_key + '!'",
            {"business_key": "form!"},
        ),
    ],
)
def test_script_reads_the_key_but_cannot_change_it(
    session, actor, key, submitted, code, expected
) -> None:
    definition = deploy(session, actor, automatic(script("work", code)))

    instance = start(session, actor, definition, key, submission_metadata=submitted)

    assert instance.status == "complete"
    assert seen(instance) == expected
    assert instance.business_key == key


@pytest.mark.parametrize("key, value", [("ORD-1", "ORD-1"), (None, "form")])
def test_expression_finds_a_variable_kept_on_the_workflow(key, value) -> None:
    engine = _RuntimeServiceTaskScriptEngine(
        tenant_id="orders",
        process_instance_id=1,
        process_definition_id=1,
        business_key=key,
    )
    task = SimpleNamespace(
        data={}, workflow=SimpleNamespace(data={"business_key": "form"})
    )

    assert engine.evaluate(task, "business_key") == value
    assert task.data == {}


def test_key_is_still_readable_after_a_human_task(session, actor) -> None:
    definition = deploy(
        session,
        actor,
        automatic('<userTask id="approve"/>', script("work", "seen = business_key")),
    )
    instance = start(session, actor, definition, "ORD-1")

    finish_task(session, actor)

    assert seen(instance) == {"seen": "ORD-1"}


def test_failed_script_restores_the_processes_own_variable(session, actor) -> None:
    definition = deploy(
        session, actor, automatic(script("work", "missing_name + business_key"))
    )
    session.commit()

    with pytest.raises(WorkflowTaskException) as caught:
        start(
            session,
            actor,
            definition,
            "ORD-1",
            submission_metadata={"business_key": "form"},
        )

    assert caught.value.task.data["business_key"] == "form"


@pytest.mark.parametrize("key, path", [("ORD-1", "matched"), ("ORD-2", "other")])
def test_gateway_condition_can_use_the_key(session, actor, key, path) -> None:
    xml = model(
        '<startEvent id="start"/><exclusiveGateway id="gate" default="gate_other"/>'
        + script("matched", "seen = 'matched'")
        + script("other", "seen = 'other'")
        + flow("start", "gate")
        + flow("gate", "matched").replace(
            "/>",
            "><conditionExpression>business_key == 'ORD-1'</conditionExpression>"
            "</sequenceFlow>",
        )
        + flow("gate", "other")
        + flow("matched", "end")
        + flow("other", "end")
        + '<endEvent id="end"/>'
    )

    instance = start(session, actor, deploy(session, actor, xml), key)

    assert seen(instance) == {"seen": path}


class RecordingConnector:
    connector_key = "payments"

    def __init__(self, failures: int = 0) -> None:
        self.parameters: list[dict[str, object]] = []
        self.failures = failures

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (
            api.ServiceTaskCommandDefinition(
                connector_key=self.connector_key, command_name="Charge"
            ),
        )

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        self.parameters.append(dict(request.parameters))
        if len(self.parameters) <= self.failures:
            raise api.ServiceTaskExecutionError("gateway timeout")
        return api.ServiceTaskResult(payload={})


def charge_card() -> str:
    return (
        '<serviceTask id="ChargeCard"><extensionElements>'
        '<spiffworkflow:serviceTaskOperator id="payments/Charge">'
        "<spiffworkflow:parameters><spiffworkflow:parameter "
        'id="idempotency_key" type="str" '
        """value="business_key + '-ChargeCard'"/>"""
        "</spiffworkflow:parameters></spiffworkflow:serviceTaskOperator>"
        "</extensionElements></serviceTask>"
    )


def test_retried_service_task_sends_the_same_key_again(session, actor) -> None:
    definition = deploy(session, actor, automatic(charge_card()))
    session.commit()
    connector = RecordingConnector(failures=1)

    with api.service_task_registry_scope(api.ServiceTaskRegistry([connector])):
        with pytest.raises(api.ServiceTaskExecutionError):
            start(session, actor, definition, "ORD-1")
        session.commit()
        session.expire_all()
        [failed] = api.list_process_instances(session, tenant_id=actor[0])
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], failed.id, actor[1])
        )

    assert failed.status == "complete"
    assert connector.parameters == [{"idempotency_key": "ORD-1-ChargeCard"}] * 2


class TerminatingConnector(RecordingConnector):
    """Another user terminates the instance while its payment is running."""

    def __init__(self, engine, actor, *, on_call: int, reuse=None, fails: bool) -> None:
        super().__init__()
        self.engine, self.actor, self.on_call = engine, actor, on_call
        self.reuse, self.fails = reuse, fails

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        self.parameters.append(dict(request.parameters))
        if len(self.parameters) < self.on_call:
            raise api.ServiceTaskExecutionError("gateway timeout")
        with Session(self.engine) as other:
            running = other.scalar(select(ProcessInstanceModel))
            terminate(other, self.actor, running)
            other.commit()
            if self.reuse is not None:
                start(other, self.actor, other.merge(self.reuse, load=False), "ORD-1")
                other.commit()
        if self.fails:
            raise api.ServiceTaskExecutionError("card declined")
        return api.ServiceTaskResult(payload={})


@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.parametrize("reused", [False, True])
@pytest.mark.parametrize("command", ["start", "retry"])
def test_instance_terminated_while_it_runs_stays_terminated(
    engine, session, actor, postgres, command, reused, fails
) -> None:
    definition = deploy(
        session, actor, automatic(charge_card(), '<userTask id="approve"/>')
    )
    other = deploy(session, actor, order())
    session.commit()
    connector = TerminatingConnector(
        engine,
        actor,
        on_call=1 if command == "start" else 2,
        reuse=other if reused else None,
        fails=fails,
    )
    error = api.ServiceTaskExecutionError if fails else api.InvalidStateError

    with api.service_task_registry_scope(api.ServiceTaskRegistry([connector])):
        if command == "retry":
            with pytest.raises(api.ServiceTaskExecutionError):
                start(session, actor, definition, "ORD-1")
            session.rollback()
        with build_session_factory(engine)() as running, pytest.raises(error):
            if command == "start":
                start(running, actor, running.get_one(type(definition), 1), "ORD-1")
            else:
                api.execute_command(
                    running, api.RetryProcessInstanceCommand(actor[0], 1, actor[1])
                )

    with Session(engine) as check:
        instances = check.scalars(
            select(ProcessInstanceModel).order_by(ProcessInstanceModel.id)
        ).all()
        assert [instance.status for instance in instances] == [
            "terminated",
            *(["user_input_required"] if reused else []),
        ]
        assert all(item.completed for item in instances[0].work_items)


def test_retry_with_nothing_to_run_respects_a_termination(
    engine, session, actor, postgres, monkeypatch
) -> None:
    instance = start(session, actor, deploy(session, actor, order()), "ORD-1")
    api.execute_command(
        session, api.ErrorProcessInstanceCommand(actor[0], instance.id, actor[1])
    )
    session.commit()

    def terminate_meanwhile(_instance) -> None:
        with Session(engine) as other:
            terminate(other, actor, instance)
            other.commit()

    monkeypatch.setattr(
        process_instance_reactivation,
        "reject_unhandled_script_task_retry",
        terminate_meanwhile,
    )
    with pytest.raises(api.InvalidStateError, match="was ended while it was running"):
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
        )
    session.rollback()

    with Session(engine) as check:
        assert check.get_one(ProcessInstanceModel, instance.id).status == "terminated"


def conditional_start(expression: str) -> str:
    condition = conditional(expression).replace(' xsi:type="tFormalExpression"', "")
    return automatic(script("work", "seen = business_key")).replace(
        '<startEvent id="start"/>', f'<startEvent id="start">{condition}</startEvent>'
    )


@pytest.mark.parametrize("key, value", [("ORD-1", "ORD-1"), (None, "form")])
def test_start_condition_reads_the_key(session, actor, key, value) -> None:
    submitted = {"business_key": "form"}
    met = deploy(session, actor, conditional_start(f"business_key == '{value}'"), "a")
    unmet = deploy(session, actor, conditional_start("business_key == 'else'"), "b")

    instance = start(session, actor, met, key, submission_metadata=submitted)

    assert instance.status == "complete"
    assert seen(instance) == {"business_key": "form", "seen": value}
    with pytest.raises(api.StartConditionNotMetError):
        start(session, actor, unmet, key, submission_metadata=submitted)
    assert count(session, ProcessInstanceModel) == 1


def test_start_condition_reads_the_key_of_an_existing_instance(session, actor) -> None:
    xml = conditional_start("business_key == 'ORD-1'")
    definition = deploy(session, actor, xml)
    instance = created(session, actor, definition, "ORD-1")

    api.execute_command(
        session,
        api.InitializeProcessInstanceWorkflowCommand(
            tenant_id=actor[0], process_instance_id=instance.id, bpmn_xml=xml
        ),
    )

    assert instance.status == "complete"


def test_called_process_reads_the_key_of_its_instance(session, actor) -> None:
    child = automatic(script("work", "seen = business_key")).replace(
        'id="p"', 'id="child"'
    )
    parent = automatic('<callActivity id="call" calledElement="child"/>')
    definition = deploy(session, actor, parent)

    instance = start(
        session,
        actor,
        definition,
        "ORD-1",
        call_activity_resolver=lambda _: api.CallActivityDefinition("child", child),
    )

    assert instance.status == "complete"
    assert seen(instance) == {"seen": "ORD-1"}


@pytest.mark.parametrize("key, handled", [("ORD-1", True), ("X", False), (None, False)])
def test_event_subprocess_condition_can_use_the_key(
    session, actor, key, handled
) -> None:
    # Without a key the name is unset here, which means "not yet", not an error.
    xml = event_subprocess(
        conditional("business_key.startswith('ORD')"), interrupting=False
    )

    instance = start(session, actor, deploy(session, actor, xml, "esp"), key)

    assert instance.status == "user_input_required"
    assert handler_ran(instance) is handled


def handler_ran(instance: ProcessInstanceModel) -> bool:
    workflow = _restore_workflow(instance.workflow_state_json)
    return any(
        task.task_spec.name == "HandlerWork" and task.state == TaskState.COMPLETED
        for task in workflow.get_tasks()
    )
