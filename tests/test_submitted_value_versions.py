#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Submitted values across database round trips and merges of two versions."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import event

from m8flow_core import api
from m8flow_core.models.process_instance_metadata import ProcessInstanceMetadataModel
from m8flow_core.services.workflow_runtime import initialize_process_instance_workflow
from test_signal_publication import flow, seed_actor
from test_submitted_values import (
    BIG,
    chain,
    data,
    finish,
    metadata,
    parallel,
    start,
    tasks,
    user_task,
)
from test_submitted_values_flow import SERVICE, Connector, connected, step_data

OLD, NEW = {"a": 1, "b": 2}, {"b": 3}
# Each check records what the step saw, changes it, and reads it back later.
CHANGE = {"fix": "first = value; value = {'s': 'approved'}", "check": "seen = value"}


@pytest.fixture
def actor(session) -> tuple[str, int]:
    return seed_actor(session, "submissions")


@pytest.fixture(params=[True, False], ids=["row-held", "row-dropped"])
def whole_seconds(request):
    """Store metadata times as MySQL ``DATETIME`` does: rounded to a second.

    While a caller holds a row, the session keeps the time it was given.
    """
    rows = []

    def store(_mapper: Any, connection: Any, row: Any) -> None:
        if request.param:
            rows.append(row)
        table = ProcessInstanceMetadataModel.__table__
        rounded = (row.updated_at + timedelta(seconds=0.5)).replace(microsecond=0)
        connection.execute(
            table.update().where(table.c.id == row.id).values(updated_at=rounded)
        )

    for name in ("after_insert", "after_update"):
        event.listen(ProcessInstanceMetadataModel, name, store)
    yield
    for name in ("after_insert", "after_update"):
        event.remove(ProcessInstanceMetadataModel, name, store)


def reload(session: Any) -> None:
    """Read every row again, as the next transaction does."""
    session.flush()
    session.expire_all()


DISCOUNT = tasks(
    "ask",
    "discount",
    "review",
    "check",
    discount="amount = 80",
    check="seen = amount",
)


@pytest.mark.parametrize(
    "completed_at",
    [
        datetime(2030, 1, 2, 3, 4, 5, 700_000, tzinfo=UTC),
        datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=5.5))),
    ],
    ids=["fraction", "offset"],
)
def test_script_change_survives_a_reload(
    session, actor, whole_seconds, completed_at
) -> None:
    instance = start(session, actor, chain(*DISCOUNT))
    finish(
        session,
        actor,
        "ask",
        task_data={"amount": 100, "big": BIG},
        completed_at=completed_at,
    )
    reload(session)
    finish(session, actor, "review")

    assert (data(instance)["seen"], data(instance)["big"]) == (80, BIG)


@pytest.mark.parametrize(
    "later",
    [[0], [0.2], [0, 0], [0.1, 0.2, 0.3]],
    ids=["same-time", "same-second", "twice", "three-times"],
)
def test_a_repeated_upsert_applies_after_a_reload(
    session, actor, whole_seconds, later
) -> None:
    submitted_at = datetime(2030, 1, 2, 3, 4, 5, 100_000, tzinfo=UTC)
    instance = start(session, actor, chain(*DISCOUNT))
    finish(session, actor, "ask", task_data={"amount": 100}, completed_at=submitted_at)
    reload(session)
    for seconds in later:
        api.execute_command(
            session,
            api.UpsertProcessInstanceMetadataCommand(
                actor[0],
                instance.id,
                "amount",
                "100",
                submitted_at + timedelta(seconds=seconds),
            ),
        )
        reload(session)
    finish(session, actor, "review")

    assert data(instance)["seen"] == 100


@pytest.mark.parametrize(
    "value", [datetime(2030, 1, 2, tzinfo=UTC), {"nested": object()}]
)
def test_runtime_functions_reject_values_that_are_not_json(
    session, actor, value
) -> None:
    instance = start(session, actor, chain(*tasks("ask")))
    [item] = instance.work_items
    with pytest.raises(api.ValidationError, match="task_data must be JSON"):
        api.advance_process_instance_workflow(
            session,
            tenant_id=actor[0],
            process_instance_id=instance.id,
            completed_task_guid=item.task_guid,
            task_data={"x": value},
        )
    with pytest.raises(api.ValidationError, match="start_data must be JSON"):
        initialize_process_instance_workflow(
            session,
            tenant_id=actor[0],
            process_instance_id=instance.id,
            bpmn_xml=chain(*tasks("ask")),
            start_data={"x": value},
        )

    assert metadata(session, actor, instance) == {}


def test_a_retry_does_not_change_the_value_other_branches_receive(
    session, actor
) -> None:
    xml = parallel(
        *tasks(
            "A",
            "B",
            "C",
            "add",
            "check",
            add="value.append(5)",
            check="seen = list(value)",
        ),
        ("call", SERVICE),
        flows=[
            ("start", "split"),
            ("split", "A"),
            ("split", "B"),
            ("split", "C"),
            ("B", "add"),
            ("add", "call"),
            ("C", "check"),
            ("A", "join"),
            ("call", "join"),
            ("check", "join"),
            ("join", "end"),
        ],
    )
    connector = Connector(fail=True)
    with connected(connector):
        instance = start(session, actor, xml)
        finish(session, actor, "A", task_data={"value": [1]})
        with pytest.raises(api.ServiceTaskExecutionError):
            finish(session, actor, "B")
        connector.fail = False
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
        )
        finish(session, actor, "C")

    assert step_data(instance, "check")["seen"] == [1]


def test_a_retry_leaves_the_process_row_unsaved_until_the_service_call(
    session, actor
) -> None:
    """A second failure is saved on another connection, which needs that row.

    If the retry saves the row first, PostgreSQL makes that connection wait for
    the retry's own lock forever.
    """
    unsaved = []

    class Recorder(Connector):
        def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
            unsaved.append(instance in session.dirty)
            return super().execute(request)

    connector = Connector(fail=True)
    xml = chain(*tasks("ask"), ("call", SERVICE))
    instance = start(session, actor, xml)
    with connected(connector), pytest.raises(api.ServiceTaskExecutionError):
        finish(session, actor, "ask", task_data={"value": 100})
    session.commit()
    with connected(Recorder(fail=False)):
        api.execute_command(
            session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
        )

    assert unsaved == [True]


def test_script_change_after_a_loop_survives(session, actor) -> None:
    loop = (
        '<userTask id="ask" name="ask"><standardLoopCharacteristics loopMaximum="2"/>'
        "</userTask>"
    )
    xml = chain(("ask", loop), *tasks("fix", "review", "check", **CHANGE))
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": OLD})
    finish(session, actor, "ask", task_data={"value": NEW})
    finish(session, actor, "review")

    values = data(instance)
    assert (values["first"], values["seen"]) == (NEW, {"s": "approved"})


def joined(gateway: str, *branch: tuple[str, str], **scripts: str) -> str:
    """``ask``, branches A and B, then ``fix``, ``review`` and ``check``."""
    middle = [name for name, _xml in branch]
    xml = parallel(
        *tasks("ask", "A", "fix", "review", "check", **{**CHANGE, **scripts}),
        *branch,
        flows=[
            ("start", "ask"),
            ("ask", "split"),
            ("split", "A"),
            ("split", middle[0]),
            *zip(middle, middle[1:], strict=False),
            ("A", "join"),
            (middle[-1], "join"),
            ("join", "fix"),
            ("fix", "review"),
            ("review", "check"),
            ("check", "end"),
        ],
    )
    return xml.replace('<parallelGateway id="join"', f'<{gateway} id="join"')


@pytest.mark.parametrize("gateway", ["parallelGateway", "inclusiveGateway"])
@pytest.mark.parametrize("order", ["AB", "BA"])
def test_script_change_after_two_versions_join_survives(
    session, actor, order, gateway
) -> None:
    instance = start(session, actor, joined(gateway, ("B", user_task("B"))))
    finish(session, actor, "ask", task_data={"value": OLD})
    for name in order:
        finish(session, actor, name, task_data={"value": NEW} if name == "A" else {})
    finish(session, actor, "review")

    values = data(instance)
    assert (values["first"], values["seen"]) == (NEW, {"s": "approved"})


@pytest.mark.parametrize(
    ("old", "new"), [(OLD, NEW), (100, 200)], ids=["object", "number"]
)
def test_a_join_keeps_the_newer_version_when_the_older_branch_is_last(
    session, actor, old, new
) -> None:
    signal = (
        '<intermediateCatchEvent id="wait"><signalEventDefinition signalRef="sig"/>'
        "</intermediateCatchEvent>"
    )
    xml = joined("parallelGateway", ("wait", signal))
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": old})
    finish(session, actor, "A", task_data={"value": new})
    now = datetime.now(UTC)
    api.execute_command(
        session,
        api.PublishSignalCommand(actor[0], "Notice", actor[1], "one", published_at=now),
    )
    api.execute_command(
        session,
        api.RunSignalDeliveriesCommand(actor[0], now=now + timedelta(seconds=1)),
    )
    session.refresh(instance)
    finish(session, actor, "review")

    values = data(instance)
    assert (values["first"], values["seen"]) == (new, {"s": "approved"})


def test_a_join_keeps_a_script_change_to_the_newer_version(session, actor) -> None:
    post_script = (
        '<userTask id="A" name="A"><extensionElements><s:postScript '
        'xmlns:s="http://spiffworkflow.org/bpmn/schema/1.0/core">value["b"] = 4'
        "</s:postScript></extensionElements></userTask>"
    )
    xml = joined("parallelGateway", ("B", user_task("B")), fix="first = value").replace(
        user_task("A"), post_script
    )
    instance = start(session, actor, xml)
    finish(session, actor, "ask", task_data={"value": OLD})
    finish(session, actor, "B")
    finish(session, actor, "A", task_data={"value": NEW})
    finish(session, actor, "review")

    values = data(instance)
    assert (values["first"], values["seen"]) == ({"b": 4}, {"b": 4})


HANDLER = (
    '<subProcess id="handler" triggeredByEvent="true"><startEvent id="hs">EVENT'
    "</startEvent>"
    + "".join(
        xml
        for _name, xml in tasks(
            "fix",
            "review",
            "check",
            fix="first = dict(value); value['b'] = 80",
            check="seen = value",
        )
    )
    + '<endEvent id="he"/>'
    + "".join(
        flow(a, b)
        for a, b in [
            ("hs", "fix"),
            ("fix", "review"),
            ("review", "check"),
            ("check", "he"),
        ]
    )
    + "</subProcess>"
)


@pytest.mark.parametrize("caught", ["condition", "error"])
def test_script_change_in_an_event_handler_survives(session, actor, caught) -> None:
    if caught == "condition":
        handler = HANDLER.replace(
            "EVENT",
            "<conditionalEventDefinition><condition>go == 1</condition>"
            "</conditionalEventDefinition>",
        )
        xml = parallel(
            *tasks("ask", "A", "B", "go", "last", go="go = 1"),
            flows=[
                ("start", "ask"),
                ("ask", "split"),
                ("split", "A"),
                ("split", "B"),
                ("A", "go"),
                ("go", "last"),
                ("last", "join"),
                ("B", "join"),
                ("join", "end"),
            ],
        )
        first: dict[str, Any] = {}
    else:
        handler = HANDLER.replace("EVENT", '<errorEventDefinition errorRef="err"/>')
        xml = (
            chain(*tasks("A"))
            .replace(
                '<endEvent id="end"/>',
                '<endEvent id="end"><errorEventDefinition errorRef="err"/></endEvent>',
            )
            .replace("<process ", '<error id="err" errorCode="E1"/><process ', 1)
        )
        first = {"start_data": {"value": OLD}}
    instance = start(
        session, actor, xml.replace("</process>", handler + "</process>"), **first
    )
    if caught == "condition":
        finish(session, actor, "ask", task_data={"value": OLD})
    finish(session, actor, "A", task_data={"value": NEW})
    finish(session, actor, "review")

    values = step_data(instance, "check")
    assert (values["first"], values["seen"]) == (NEW, {"b": 80})
