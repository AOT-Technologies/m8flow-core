#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Submitted values enter process data once, unchanged.

Metadata keeps a text copy for lookup. A stored value reaches each branch at
most once, so it never overwrites what a later step wrote.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.services.compensation_runtime import runtime_tasks
from m8flow_core.services.workflow_runtime import (
    APPLIED_METADATA_PREFIX,
    _persist_workflow_recovery_state,
    _restore_workflow,
)
from test_compensation import saga
from test_receive_tasks import SIMPLE, message
from test_signal_publication import deploy, flow, model, script, seed_actor

BIG = list(range(200))
TYPED = {"text": "123", "flag": "True", "blank": None, "nested": {"n": ["1"]}}


@pytest.fixture
def actor(session: Session) -> tuple[str, int]:
    return seed_actor(session, "submissions")


def user_task(name: str) -> str:
    return f'<userTask id="{name}" name="{name}"/>'


def chain(*nodes: tuple[str, str]) -> str:
    """A process that runs the (id, xml) nodes one after another."""
    ids = ["start", *(name for name, _xml in nodes), "end"]
    return model(
        '<startEvent id="start"/>'
        + "".join(xml for _name, xml in nodes)
        + '<endEvent id="end"/>'
        + "".join(flow(a, b) for a, b in zip(ids, ids[1:], strict=False))
    )


def tasks(*names: str, **scripts: str) -> list[tuple[str, str]]:
    return [
        (name, script(name, scripts[name]) if name in scripts else user_task(name))
        for name in names
    ]


def start(
    session: Session, actor: tuple[str, int], xml: str, **fields: Any
) -> ProcessInstanceModel:
    instance: ProcessInstanceModel = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=actor[0],
            bpmn_process_definition_id=deploy(session, actor, xml).id,
            process_initiator_id=actor[1],
            **fields,
        ),
    )
    return instance


def finish(session: Session, actor: tuple[str, int], name: str, **fields: Any) -> None:
    [item] = [
        item
        for item in api.execute_query(session, api.GetPendingTasksQuery(*actor))
        if item.task_title == name
    ]
    api.execute_command(session, api.ClaimTaskCommand(actor[0], item.id, actor[1]))
    api.execute_command(
        session, api.CompleteTaskCommand(actor[0], item.id, actor[1], **fields)
    )


def data(instance: ProcessInstanceModel) -> dict[str, Any]:
    values = _restore_workflow(instance.workflow_state_json).data
    return {key: value for key, value in values.items() if key[:5] != "__m8f"}


def metadata(
    session: Session, actor: tuple[str, int], instance: ProcessInstanceModel
) -> dict[str, str]:
    rows = api.execute_query(
        session, api.GetProcessInstanceMetadataQuery(actor[0], instance.id)
    )
    return {row.key: row.value for row in rows}


def without_markers(state: Any) -> Any:
    if isinstance(state, dict):
        return {
            key: without_markers(value)
            for key, value in state.items()
            if not key.startswith(APPLIED_METADATA_PREFIX)
        }
    return [without_markers(v) for v in state] if isinstance(state, list) else state


def upsert(
    session: Session,
    actor: tuple[str, int],
    instance: ProcessInstanceModel,
    key: str,
    value: str,
) -> None:
    api.execute_command(
        session,
        api.UpsertProcessInstanceMetadataCommand(
            actor[0], instance.id, key, value, datetime.now(UTC) + timedelta(seconds=1)
        ),
    )


@pytest.mark.parametrize(
    "submission",
    [{"task_data": {"amount": 100}}, {"task_payload": {"amount": "100"}}],
    ids=["typed", "text"],
)
def test_script_change_survives_later_completion(session, actor, submission) -> None:
    xml = chain(
        *tasks(
            "ask",
            "discount",
            "review",
            "check",
            discount="amount = 80",
            check="seen = amount",
        )
    )
    instance = start(session, actor, xml)

    finish(session, actor, "ask", **submission)
    finish(session, actor, "review", task_payload={"note": "ok"})

    assert data(instance) == {"amount": 80, "note": "ok", "seen": 80}


def test_start_data_change_survives_completion(session, actor) -> None:
    xml = chain(
        *tasks(
            "discount", "review", "check", discount="amount = 80", check="seen = amount"
        )
    )
    instance = start(session, actor, xml, submission_metadata={"amount": "100"})

    finish(session, actor, "review")

    assert data(instance)["seen"] == 80


def test_task_data_keeps_types_and_length(session, actor) -> None:
    instance = start(session, actor, chain(*tasks("ask", "review")))

    finish(session, actor, "ask", task_data={**TYPED, "big": BIG})
    assert data(instance) == {**TYPED, "big": BIG}
    finish(session, actor, "review")

    assert data(instance) == {**TYPED, "big": BIG}
    stored = metadata(session, actor, instance)
    assert stored["text"] == "123"
    assert stored["big"] == repr(BIG)[:255]


def test_typed_values_win_over_text_values(session, actor) -> None:
    instance = start(
        session,
        actor,
        chain(*tasks("ask")),
        submission_metadata={"a": "1", "b": "2"},
        start_data={"b": "2"},
    )
    assert data(instance) == {"a": 1, "b": "2"}

    finish(
        session,
        actor,
        "ask",
        task_payload={"c": "3", "d": "4"},
        task_data={"d": "4"},
    )
    assert data(instance) == {"a": 1, "b": "2", "c": 3, "d": "4"}


def test_text_fields_store_other_types_as_before(session, actor) -> None:
    due = datetime(2030, 1, 2, tzinfo=UTC)
    instance = start(
        session, actor, chain(*tasks("ask")), submission_metadata={"flag": True}
    )
    finish(session, actor, "ask", task_payload={"due": due, "ok": False})

    assert metadata(session, actor, instance) == {
        "flag": "True",
        "due": str(due),
        "ok": "False",
    }
    assert data(instance) == {"flag": True, "due": str(due), "ok": False}


def test_start_data_keeps_types_and_length(session, actor) -> None:
    instance = start(
        session, actor, chain(*tasks("ask")), start_data={**TYPED, "big": BIG}
    )
    assert data(instance) == {**TYPED, "big": BIG}

    finish(session, actor, "ask")

    assert data(instance) == {**TYPED, "big": BIG}
    assert len(metadata(session, actor, instance)["big"]) == 255


def test_start_condition_sees_typed_start_data(session, actor) -> None:
    xml = chain(*tasks("ask")).replace(
        '<startEvent id="start"/>',
        '<startEvent id="start"><conditionalEventDefinition><condition>'
        "reference == &quot;123&quot;</condition></conditionalEventDefinition>"
        "</startEvent>",
    )
    instance = start(session, actor, xml, start_data={"reference": "123"})

    assert data(instance)["reference"] == "123"


def parallel(*nodes: tuple[str, str], flows: list[tuple[str, str]]) -> str:
    return model(
        '<startEvent id="start"/><parallelGateway id="split"/>'
        + "".join(xml for _name, xml in nodes)
        + '<parallelGateway id="join"/><endEvent id="end"/>'
        + "".join(flow(a, b) for a, b in flows)
    )


@pytest.mark.parametrize("order", [("A", "B"), ("B", "A")], ids=["AB", "BA"])
def test_parallel_join_sees_the_latest_submission(session, actor, order) -> None:
    xml = parallel(
        *tasks("ask", "A", "B", "check", check="seen = amount; size = len(big)"),
        flows=[
            ("start", "ask"),
            ("ask", "split"),
            ("split", "A"),
            ("split", "B"),
            ("A", "join"),
            ("B", "join"),
            ("join", "check"),
            ("check", "end"),
        ],
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"amount": 100, "big": []})

    submissions = {"A": {"amount": 200, "big": BIG}, "B": {"note": "ok"}}
    for name in order:
        finish(session, actor, name, task_data=submissions[name])

    assert (data(instance)["seen"], data(instance)["size"]) == (200, 200)


def test_script_change_after_a_join_survives(session, actor) -> None:
    xml = parallel(
        *tasks("A", "B", "fix", "review", "check", fix="a = 0", check="seen = a"),
        flows=[
            ("start", "split"),
            ("split", "A"),
            ("split", "B"),
            ("A", "join"),
            ("B", "join"),
            ("join", "fix"),
            ("fix", "review"),
            ("review", "check"),
            ("check", "end"),
        ],
    )
    instance = start(session, actor, xml)
    finish(session, actor, "A", task_data={"a": 1})
    finish(session, actor, "B", task_data={"b": 2})
    finish(session, actor, "review")

    assert data(instance)["seen"] == 0


def test_other_branch_sees_a_submission(session, actor) -> None:
    xml = parallel(
        *tasks("A", "B", "check", check="seen = (from_a, len(big))"),
        flows=[
            ("start", "split"),
            ("split", "A"),
            ("split", "B"),
            ("A", "join"),
            ("B", "check"),
            ("check", "join"),
            ("join", "end"),
        ],
    )
    instance = start(session, actor, xml)
    finish(session, actor, "A", task_data={"from_a": "1", "big": BIG})
    finish(session, actor, "B")

    assert list(data(instance)["seen"]) == ["1", 200]


def test_upserted_value_applies_once(session, actor) -> None:
    xml = chain(
        *tasks(
            "ask",
            "discount",
            "review",
            "change",
            "approve",
            "check",
            discount="amount = 80",
            change="first = amount; amount = 70",
            check="second = amount",
        )
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"amount": 100})
    # Same text as the submission: the later write still counts.
    upsert(session, actor, instance, "amount", "100")
    finish(session, actor, "review")
    finish(session, actor, "approve")

    assert (data(instance)["first"], data(instance)["second"]) == (100, 70)


def test_retry_applies_the_repair_and_keeps_script_changes(session, actor) -> None:
    xml = SIMPLE.replace("order_status = &quot;Paid&quot;", "amount = 80").replace(
        'sourceRef="Task_paid" targetRef="End_47b" />',
        'sourceRef="Task_paid" targetRef="Task_check" />'
        '<bpmn:scriptTask id="Task_check"><bpmn:script>assert approved\n'
        "seen = amount</bpmn:script></bpmn:scriptTask>"
        '<bpmn:sequenceFlow id="Flow_check" sourceRef="Task_check" '
        'targetRef="End_47b" />',
    )
    instance = start(session, actor, xml, submission_metadata={"amount": "100"})
    assert api.execute_command(session, message(actor)).outcome == "workflow_error"

    upsert(session, actor, instance, "approved", "true")
    api.execute_command(
        session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
    )

    assert instance.status == "complete"
    assert data(instance)["seen"] == 80


@pytest.mark.parametrize("retry", ["process", "task"])
def test_compensation_retry_keeps_script_changes(session, actor, retry) -> None:
    xml = (
        saga(handler_type="scriptTask", end=True)
        .replace('receipt = "payment"', "amount = 80")
        .replace('undone = "payment"', 'assert repair == "yes" and amount == 80')
    )
    with pytest.raises(api.CompensationExecutionError):
        start(session, actor, xml, submission_metadata={"amount": "100"})
    [instance] = api.execute_query(
        session, api.ListErrorProcessInstancesQuery(actor[0])
    )

    upsert(session, actor, instance, "repair", "yes")
    command = api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
    if retry == "task":
        [failed] = runtime_tasks(
            _restore_workflow(instance.workflow_state_json), state=TaskState.ERROR
        )
        command = api.RetryFailedTaskCommand(
            actor[0], instance.id, str(failed.id), actor[1]
        )
    api.execute_command(session, command)

    assert instance.status == "complete"


def test_instance_saved_without_markers_settles_after_one_completion(
    session, actor
) -> None:
    xml = chain(
        *tasks(
            "ask",
            "discount",
            "review",
            "change",
            "approve",
            "check",
            discount="amount = 80",
            change="first = amount; amount = 70",
            check="second = amount",
        )
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_payload={"amount": "100"})
    state = json.loads(instance.workflow_state_json)
    _persist_workflow_recovery_state(
        session, instance, _restore_workflow(json.dumps(without_markers(state)))
    )
    session.flush()
    assert APPLIED_METADATA_PREFIX not in instance.workflow_state_json

    finish(session, actor, "review")
    finish(session, actor, "approve")

    assert (data(instance)["first"], data(instance)["second"]) == (100, 70)


@pytest.mark.parametrize("value", [object(), float("nan")])
def test_values_that_are_not_json_are_rejected(session, actor, value) -> None:
    xml = chain(*tasks("ask"))
    with pytest.raises(api.ValidationError, match="start_data must be JSON"):
        start(session, actor, xml, start_data={"x": value})
    instance = start(session, actor, xml)
    with pytest.raises(api.ValidationError, match="task_data must be JSON"):
        finish(session, actor, "ask", task_data={"x": value})

    assert metadata(session, actor, instance) == {}
    [item] = api.execute_query(session, api.GetPendingTasksQuery(*actor))
    assert not item.completed


def test_iteration_task_data_keeps_types(session, actor) -> None:
    loop = (
        '<userTask id="ask" name="ask"><multiInstanceLoopCharacteristics '
        'isSequential="true"><loopCardinality>1</loopCardinality>'
        "<loopDataOutputRef>out</loopDataOutputRef>"
        '<outputDataItem id="res" name="res"/>'
        "</multiInstanceLoopCharacteristics></userTask>"
    )
    instance = start(session, actor, chain(("ask", loop)))
    finish(session, actor, "ask", task_data={"res": "123"})

    assert data(instance)["out"] == ["123"]
    assert metadata(session, actor, instance) == {}
