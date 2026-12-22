#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Submitted values across joins, loops, call activities, retries, and handlers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select

from m8flow_core import api
from m8flow_core.api import task_variable_search as search
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.compensation_runtime import runtime_tasks
from m8flow_core.services.workflow_runtime import _restore_workflow
from test_compensation import binding
from test_signal_publication import flow, model, script, seed_actor
from test_submitted_values import (
    chain,
    data,
    finish,
    metadata,
    parallel,
    start,
    tasks,
    upsert,
    user_task,
)

SPIFF = "http://spiffworkflow.org/bpmn/schema/1.0/core"
SEARCH = "https://m8flow.io/schema/bpmn/1.0"
SERVICE = (
    f'<serviceTask id="call" name="call"><extensionElements><serviceTaskOperator '
    f'xmlns="{SPIFF}" id="demo/Price" resultVariable="price"><parameters/>'
    "</serviceTaskOperator></extensionElements></serviceTask>"
)
UNDO = (
    '<scriptTask id="undo" isForCompensation="true"><script>undone = 1</script>'
    "</scriptTask>"
)


@pytest.fixture
def actor(session) -> tuple[str, int]:
    return seed_actor(session, "submissions")


class Connector:
    connector_key = "demo"

    def __init__(self, *, fail: bool) -> None:
        self.fail = fail
        self.task_data: dict[str, Any] = {}

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (
            api.ServiceTaskCommandDefinition(
                connector_key="demo", command_name="Price"
            ),
        )

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        self.task_data = dict(request.task_data or {})
        if self.fail:
            raise api.ServiceTaskExecutionError("down")
        return api.ServiceTaskResult(payload=1)


def connected(connector: Connector) -> Any:
    return api.service_task_registry_scope(
        api.ServiceTaskRegistry(connectors=(connector,))
    )


def step_data(instance: Any, bpmn_id: str) -> dict[str, Any]:
    """The data of one finished step, wherever its branch or scope is."""
    return next(
        task.data
        for task in runtime_tasks(_restore_workflow(instance.workflow_state_json))
        if getattr(task.task_spec, "bpmn_id", None) == bpmn_id
        and task.state == TaskState.COMPLETED
    )


def test_long_start_text_reaches_process_data_whole(session, actor) -> None:
    instance = start(
        session,
        actor,
        chain(*tasks("ask")),
        submission_metadata={"note": "x" * 400, "items": repr(list(range(100)))},
    )

    assert data(instance) == {"note": "x" * 400, "items": list(range(100))}
    assert len(metadata(session, actor, instance)["note"]) == 255


@pytest.mark.parametrize("order", [("A", "B"), ("B", "A")], ids=["AB", "BA"])
@pytest.mark.parametrize(
    ("before", "after"),
    [
        ({"a": 1, "b": 2}, {"b": 3}),
        ([1, 2, 3], [9]),
        ([{"a": 1, "b": 2}], [{"b": 3}]),
    ],
    ids=["object", "list", "rows"],
)
def test_join_does_not_keep_a_mix_of_two_submissions(
    session, actor, order, before, after
) -> None:
    xml = parallel(
        *tasks("ask", "A", "B", "review", "check", check="seen = value"),
        flows=[
            ("start", "ask"),
            ("ask", "split"),
            ("split", "A"),
            ("split", "B"),
            ("A", "join"),
            ("B", "join"),
            ("join", "review"),
            ("review", "check"),
            ("check", "end"),
        ],
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": before})
    submissions = {"A": {"value": after}, "B": {"note": "ok"}}
    for name in order:
        finish(session, actor, name, task_data=submissions[name])
    finish(session, actor, "review")

    assert data(instance)["seen"] == after


def test_loop_does_not_keep_a_mix_of_two_submissions(session, actor) -> None:
    loop = (
        '<userTask id="ask" name="ask"><standardLoopCharacteristics loopMaximum="2"/>'
        "</userTask>"
    )
    xml = chain(("ask", loop), *tasks("review", "check", check="seen = value"))
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": {"a": 1}})
    finish(session, actor, "ask", task_data={"value": {"b": 2}})
    finish(session, actor, "review")

    assert data(instance)["seen"] == {"b": 2}


def test_script_change_inside_an_object_survives(session, actor) -> None:
    xml = chain(
        *tasks(
            "ask", "fix", "review", "check", fix="value['a'] = 80", check="seen = value"
        )
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": {"a": 100, "b": 1}})
    finish(session, actor, "review")

    assert data(instance)["seen"] == {"a": 80, "b": 1}


def test_a_branch_does_not_share_objects_with_another(session, actor) -> None:
    first = (
        f'<userTask id="A" name="A"><extensionElements><s:postScript xmlns:s="{SPIFF}">'
        "value.append(99)</s:postScript></extensionElements></userTask>"
    )
    xml = parallel(
        ("A", first),
        *tasks("B", "check", check="seen = list(value)"),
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
    finish(session, actor, "A", task_data={"value": [1]})
    finish(session, actor, "B")

    assert data(instance)["seen"] == [1]


def io(prefix: str, given: str, result: str) -> str:
    return (
        f'<ioSpecification><dataInput id="{given}" name="{given}"/>'
        f'<dataOutput id="{result}" name="{result}"/>'
        f'<inputSet id="{prefix}_in"><dataInputRefs>{given}</dataInputRefs></inputSet>'
        f'<outputSet id="{prefix}_out"><dataOutputRefs>{result}</dataOutputRefs>'
        "</outputSet></ioSpecification>"
    )


@pytest.mark.parametrize("mapped", [True, False], ids=["mapped", "by-name"])
@pytest.mark.parametrize("submitted_in", ["parent", "child"])
def test_call_activity_keeps_script_changes(
    session, actor, submitted_in, mapped
) -> None:
    child = model(
        io("child", "amount", "amount_out" if mapped else "amount")
        + '<startEvent id="cs"/>'
        + user_task("inner")
        + script("lower", "amount = amount - 20; amount_out = amount")
        + '<endEvent id="ce"/>'
        + flow("cs", "inner")
        + flow("inner", "lower")
        + flow("lower", "ce"),
        "child",
    )
    associations = (
        io("call", "call_in", "call_out")
        + "<dataInputAssociation><sourceRef>amount</sourceRef>"
        "<targetRef>call_in</targetRef></dataInputAssociation>"
        "<dataOutputAssociation><sourceRef>call_out</sourceRef>"
        "<targetRef>amount</targetRef></dataOutputAssociation>"
        if mapped
        else ""
    )
    if mapped:
        associations = associations.replace('name="call_in"', 'name="amount"').replace(
            'name="call_out"', 'name="amount_out"'
        )
    call = (
        f'<callActivity id="call" calledElement="child">{associations}</callActivity>'
    )
    xml = chain(
        *tasks("ask", "discount", discount="amount = 80"),
        ("call", call),
        *tasks("review", "check", check="seen = amount"),
    )
    if mapped:
        xml = xml.replace(
            '<startEvent id="start"/>',
            '<property id="amount" name="amount"/><startEvent id="start"/>',
        )
    instance = start(
        session,
        actor,
        xml,
        call_activity_resolver=lambda _: api.CallActivityDefinition("child", child),
    )
    finish(session, actor, "ask", task_data={"amount": 100})
    inner = {"amount": 50} if submitted_in == "child" else {"note": "ok"}
    finish(session, actor, "inner", task_data=inner)
    finish(session, actor, "review")

    assert data(instance)["seen"] == (30 if submitted_in == "child" else 60)


def retry_branch(*, compensation: bool) -> str:
    """Branch B fails on a service after a signal; branch A is a user task."""
    signal = (
        '<intermediateCatchEvent id="wait"><signalEventDefinition signalRef="sig"/>'
        "</intermediateCatchEvent>"
    )
    xml = parallel(
        *tasks("ask", "A", "work", "check", work="done = 1", check="seen = amount"),
        ("wait", signal),
        ("call", SERVICE),
        flows=[
            ("start", "ask"),
            ("ask", "split"),
            ("split", "A"),
            ("split", "work"),
            ("work", "wait"),
            ("wait", "call"),
            ("call", "check"),
            ("A", "join"),
            ("check", "join"),
            ("join", "end"),
        ],
    )
    if compensation:
        xml = xml.replace("</process>", binding("work", "undo") + UNDO + "</process>")
    return xml


@pytest.mark.parametrize("compensation", [False, True], ids=["plain", "compensation"])
@pytest.mark.parametrize("source", ["upsert", "other-branch"])
def test_retried_branch_gets_a_value_another_branch_has(
    session, actor, source, compensation
) -> None:
    connector = Connector(fail=True)
    with connected(connector):
        instance = start(session, actor, retry_branch(compensation=compensation))
        if source == "upsert":
            finish(session, actor, "ask", task_data={"amount": 100})
            upsert(session, actor, instance, "amount", "200")
            finish(session, actor, "A")
        else:
            finish(session, actor, "ask")
            finish(session, actor, "A", task_data={"amount": 200})
        now = datetime.now(UTC)
        api.execute_command(
            session,
            api.PublishSignalCommand(
                actor[0], "Notice", actor[1], "one", published_at=now
            ),
        )
        api.execute_command(
            session,
            api.RunSignalDeliveriesCommand(actor[0], now=now + timedelta(seconds=1)),
        )
        session.refresh(instance)
        assert instance.status == "error"
        connector.fail = False
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
        )

    assert step_data(instance, "check")["seen"] == 200


def test_process_retry_after_a_failed_task_retry_gets_the_repair(
    session, actor
) -> None:
    connector = Connector(fail=True)
    service = SERVICE.replace(
        "<extensionElements>",
        '<extensionElements><m:manualRetries xmlns:m="urn:m8flow:bpmn:extensions">3'
        "</m:manualRetries>",
    )
    xml = chain(
        *tasks("ask", "work", work="done = 1"),
        ("call", service),
        *tasks("check", check="seen = approved"),
    ).replace("</process>", binding("work", "undo") + UNDO + "</process>")
    with connected(connector):
        instance = start(session, actor, xml)
        with pytest.raises(api.ServiceTaskExecutionError):
            finish(session, actor, "ask", task_data={"amount": 100})
        upsert(session, actor, instance, "approved", "true")
        [failed] = runtime_tasks(
            _restore_workflow(instance.workflow_state_json), state=TaskState.ERROR
        )
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(actor[0], instance.id, str(failed.id), actor[1]),
        )
        assert instance.status == "error"
        connector.fail = False
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
        )

    assert (instance.status, data(instance)["seen"]) == ("complete", True)


def test_connector_request_has_no_markers(session, actor) -> None:
    connector = Connector(fail=False)
    with connected(connector):
        start(session, actor, chain(*tasks("ask"), ("call", SERVICE)))
        finish(session, actor, "ask", task_data={"amount": 100})

    assert connector.task_data == {"amount": 100}


def test_saved_state_does_not_repeat_submitted_text(session, actor) -> None:
    instance = start(
        session, actor, chain(*tasks("ask", "clear", "review", clear="del note"))
    )
    finish(session, actor, "ask", task_data={"note": "private text"})
    workflow = _restore_workflow(instance.workflow_state_json)
    [review] = runtime_tasks(workflow, state=TaskState.READY, manual=True)

    assert "private text" not in str(review.data)


def test_upsert_with_an_unchanged_timestamp_applies(session, actor) -> None:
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
    submitted_at = datetime.now(UTC)
    finish(session, actor, "ask", task_data={"amount": 100}, completed_at=submitted_at)
    api.execute_command(
        session,
        api.UpsertProcessInstanceMetadataCommand(
            actor[0], instance.id, "amount", "100", submitted_at
        ),
    )
    finish(session, actor, "review")

    assert data(instance)["seen"] == 100


@pytest.mark.parametrize(
    "submission",
    [{"task_data": {"amount": 100}}, {"task_payload": {"amount": "100"}}],
    ids=["typed", "text"],
)
def test_submitted_values_are_searchable_on_their_task(
    session, actor, submission
) -> None:
    ask = (
        '<userTask id="ask" name="ask"><extensionElements>'
        f'<searchVariable xmlns="{SEARCH}" name="amount" type="number"/>'
        "</extensionElements></userTask>"
    )
    start(session, actor, chain(("ask", ask), *tasks("review")))
    finish(session, actor, "ask", **submission)
    [item] = [i for i in session.scalars(select(WorkItemModel)) if i.completed]

    assert search.load_columns(
        session,
        tenant_id=actor[0],
        tasks=[item],
        columns=[{"scope": "task", "name": "amount"}],
    ) == {item.id: {"task": {"amount": 100}}}


@pytest.mark.parametrize("interrupting", ["true", "false"])
def test_event_handler_sees_the_script_change(session, actor, interrupting) -> None:
    handler = (
        '<subProcess id="handler" triggeredByEvent="true">'
        f'<startEvent id="hs" isInterrupting="{interrupting}">'
        "<conditionalEventDefinition><condition>go == 1</condition>"
        "</conditionalEventDefinition></startEvent>"
        + script("check", "seen = amount")
        + '<endEvent id="he"/>'
        + flow("hs", "check")
        + flow("check", "he")
        + "</subProcess>"
    )
    xml = chain(
        *tasks(
            "ask", "discount", "wait", "go", "last", discount="amount = 80", go="go = 1"
        )
    ).replace("</process>", handler + "</process>")
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"amount": 100})
    finish(session, actor, "wait")

    assert step_data(instance, "check")["seen"] == 80
