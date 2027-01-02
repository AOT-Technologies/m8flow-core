#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Complex gateways: continue once an activation condition over the branches holds."""

from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from itertools import permutations
from pathlib import Path
from threading import Barrier

import pytest
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import ProcessInstanceModel
from m8flow_core.services.workflow_engine import _restore_workflow
from test_signal_publication import (
    deploy,
    flow,
    model,
    publish,
    run,
    script,
    seed_actor,
)
from test_submitted_values import data, finish, metadata, start, upsert, user_task
from test_submitted_values_flow import SERVICE, Connector, connected

SAMPLE = (
    Path(__file__).parent
    / "fixtures"
    / "complex_gateway"
    / "row66-complex-gateway.bpmn"
).read_text(encoding="utf-8")
REVIEWS = {
    "Legal review": "legal_decision",
    "Finance review": "finance_decision",
    "Technical review": "technical_decision",
}
TWO = "activationCount &gt;= 2"


@pytest.fixture
def actor(session) -> tuple[str, int]:
    return seed_actor(session, "complex")


def gateway(condition: str | None = TWO, attributes: str = "") -> str:
    inner = (
        ""
        if condition is None
        else f"<activationCondition>{condition}</activationCondition>"
    )
    return f'<complexGateway id="join" {attributes}>{inner}</complexGateway>'


def conditional(source: str, target: str, condition: str) -> str:
    return flow(source, target).replace(
        "/>", f"><conditionExpression>{condition}</conditionExpression></sequenceFlow>"
    )


def reviews(
    condition: str | None = TWO,
    *,
    names: str = "abc",
    before: str = "",
    after: str | None = None,
) -> str:
    """Parallel user tasks that join at a complex gateway, then count its runs."""
    first = "prepare" if before else "split"
    return model(
        '<startEvent id="start"/>'
        + flow("start", first)
        + (script("prepare", before) + flow("prepare", "split") if before else "")
        + '<parallelGateway id="split"/>'
        + "".join(
            user_task(name) + flow("split", name) + flow(name, "join") for name in names
        )
        + gateway(condition)
        + (
            after
            or flow("join", "next")
            + script("next", "runs = globals().get('runs', 0) + 1")
            + flow("next", "end")
        )
        + '<endEvent id="end"/>'
    )


def pending(session, actor) -> set[str]:
    return {
        item.task_title
        for item in api.execute_query(session, api.GetPendingTasksQuery(*actor))
    }


def completed(instance, name: str) -> int:
    workflow = _restore_workflow(instance.workflow_state_json)
    # Spiff's own state filter skips the children of a running multi-instance task.
    tasks = workflow.get_tasks(spec_name=name)
    return sum(task.state == TaskState.COMPLETED for task in tasks)


def reload(session) -> None:
    session.commit()
    session.expire_all()


@pytest.mark.parametrize("order", list(permutations(REVIEWS)))
def test_two_of_three_reviews_continue_and_the_third_stays_open(session, actor, order):
    instance = start(session, actor, SAMPLE)
    first, second, third = order

    finish(session, actor, first, task_data={REVIEWS[first]: "Approve"})
    reload(session)
    assert completed(instance, "Task_proceed") == 0
    assert pending(session, actor) == {second, third}

    finish(session, actor, second, task_data={REVIEWS[second]: "Reject"})
    reload(session)
    assert completed(instance, "Task_proceed") == 1
    assert pending(session, actor) == {third}
    assert instance.status == "user_input_required"

    finish(session, actor, third, task_data={REVIEWS[third]: "Late"})
    reload(session)
    assert instance.status == "complete"
    assert completed(instance, "Task_proceed") == 1
    assert data(instance) == {
        "proceeded": True,
        REVIEWS[first]: "Approve",
        REVIEWS[second]: "Reject",
        REVIEWS[third]: "Late",
    }
    assert metadata(session, actor, instance)[REVIEWS[third]] == "Late"


def test_condition_can_count_finished_branches(session, actor):
    instance = start(session, actor, reviews(names="abcd"))
    finish(session, actor, "a")
    assert completed(instance, "next") == 0
    finish(session, actor, "d")
    assert completed(instance, "next") == 1
    finish(session, actor, "b")
    assert instance.status == "user_input_required"
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert data(instance)["runs"] == 1


def test_a_process_value_named_like_the_count_does_not_replace_it(session, actor):
    instance = start(session, actor, reviews(before="activationCount = 99"))
    finish(session, actor, "a")
    assert completed(instance, "next") == 0
    finish(session, actor, "b")
    assert completed(instance, "next") == 1
    assert data(instance).get("activationCount", 99) == 99


def test_the_count_is_not_left_in_process_data(session, actor):
    instance = start(session, actor, reviews())
    for name in "abc":
        finish(session, actor, name)
    assert data(instance) == {"runs": 1}


def test_the_newest_answer_to_the_same_question_wins(session, actor):
    after = flow("join", "next") + script("next", "seen = answer") + flow("next", "end")
    instance = start(session, actor, reviews(after=after))
    finish(session, actor, "a", task_data={"answer": {"x": 1, "y": 2}})
    finish(session, actor, "b", task_data={"answer": {"x": 3}})
    assert data(instance)["answer"] == {"x": 3}
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert data(instance)["seen"] == {"x": 3}


def test_downstream_keeps_its_own_change_over_a_late_answer(session, actor):
    after = (
        flow("join", "next")
        + script("next", "answer = 'final'; other = 1")
        + flow("next", "later")
        + user_task("later")
        + flow("later", "check")
        + script("check", "seen = [answer, late]")
        + flow("check", "end")
    )
    xml = reviews(before="answer = None; late = None", after=after)
    instance = start(session, actor, xml)
    finish(session, actor, "a")
    finish(session, actor, "b")
    finish(session, actor, "c", task_data={"answer": "c", "late": "c"})
    finish(session, actor, "later")

    assert instance.status == "complete"
    assert data(instance)["seen"] == ["final", "c"]


def test_a_script_result_on_the_late_branch_is_kept(session, actor):
    xml = reviews(before="late = None").replace(
        flow("c", "join"),
        flow("c", "work") + script("work", "late = 'done'") + flow("work", "join"),
    )
    instance = start(session, actor, xml)
    for name in "abc":
        finish(session, actor, name)
    assert instance.status == "complete"
    assert data(instance) == {"late": "done", "runs": 1}


@pytest.mark.parametrize("late_first", [True, False])
def test_looping_back_starts_a_new_activation(session, actor, late_first):
    after = (
        flow("join", "count")
        + script("count", "rounds = globals().get('rounds', 0) + 1")
        + flow("count", "again")
        + '<exclusiveGateway id="again" default="again_end"/>'
        + conditional("again", "prepare", "rounds &lt; 2")
        + flow("again", "end")
    )
    instance = start(session, actor, reviews(before="pass", after=after))
    finish(session, actor, "a")
    finish(session, actor, "b")
    assert completed(instance, "count") == 1

    items = {
        name: sorted(
            item.id
            for item in api.execute_query(session, api.GetPendingTasksQuery(*actor))
            if item.task_title == name
        )
        for name in "abc"
    }
    assert [len(ids) for ids in items.values()] == [1, 1, 2]

    def close(work_item_id: int) -> None:
        api.execute_command(
            session, api.ClaimTaskCommand(actor[0], work_item_id, actor[1])
        )
        api.execute_command(
            session, api.CompleteTaskCommand(actor[0], work_item_id, actor[1])
        )
        reload(session)

    old, new = items["c"]
    if late_first:
        close(old)
        assert completed(instance, "count") == 1
        close(items["a"][0])
        assert completed(instance, "count") == 1
        close(items["b"][0])
    else:
        # BPMN 2.0: the gateway resets only after the first round's last branch.
        close(items["a"][0])
        close(items["b"][0])
        assert completed(instance, "count") == 1
        close(old)
    assert completed(instance, "count") == 2
    assert instance.status == "user_input_required"
    close(new)
    assert instance.status == "complete"
    assert completed(instance, "count") == 2


def test_a_branch_that_was_never_taken_does_not_block_a_new_round(session, actor):
    after = (
        flow("join", "count")
        + script("count", "rounds = globals().get('rounds', 0) + 1")
        + flow("count", "again")
        + '<exclusiveGateway id="again" default="again_end"/>'
        + conditional("again", "split", "rounds &lt; 2")
        + flow("again", "end")
    )
    xml = (
        reviews(after=after)
        .replace('<parallelGateway id="split"/>', '<inclusiveGateway id="split"/>')
        .replace(flow("split", "a"), conditional("split", "a", "True"))
        .replace(flow("split", "b"), conditional("split", "b", "True"))
        .replace(flow("split", "c"), conditional("split", "c", "False"))
    )
    instance = start(session, actor, xml)
    for name in "abab":
        finish(session, actor, name)
    assert instance.status == "complete"
    assert data(instance)["rounds"] == 2


def test_conditions_select_the_outgoing_flows(session, actor):
    after = (
        conditional("join", "small", "amount &lt; 10")
        + conditional("join", "large", "amount &gt;= 10")
        + flow("join", "always")
        + "".join(
            script(name, f"{name} = True") + flow(name, "end")
            for name in ("small", "large", "always")
        )
    )
    instance = start(session, actor, reviews(after=after))
    finish(session, actor, "a", task_data={"amount": 50})
    finish(session, actor, "b")
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert data(instance) == {"amount": 50, "large": True, "always": True}


def test_gateway_in_an_embedded_subprocess(session, actor):
    inner = reviews(before="answer = None")
    body = inner[inner.index(">", inner.index("<process")) + 1 : inner.index("</proc")]
    xml = model(
        '<startEvent id="outer_start"/>'
        + flow("outer_start", "sub")
        + f'<subProcess id="sub">{body}</subProcess>'
        + flow("sub", "outer_end")
        + '<endEvent id="outer_end"/>'
    )
    instance = start(session, actor, xml)
    finish(session, actor, "a")
    finish(session, actor, "b")
    assert completed(instance, "next") == 1
    assert pending(session, actor) == {"c"}
    finish(session, actor, "c", task_data={"answer": "late"})
    assert instance.status == "complete"
    assert data(instance)["answer"] == "late"


@pytest.mark.parametrize("called", [False, True], ids=["embedded", "called"])
def test_parallel_instances_activate_separately(session, actor, called):
    inner = re.sub('<process id="[^"]+"', '<process id="called"', reviews())
    body = inner[inner.index(">", inner.index("<process")) + 1 : inner.index("</proc")]
    loop = (
        "<multiInstanceLoopCharacteristics><loopCardinality>2</loopCardinality>"
        "</multiInstanceLoopCharacteristics>"
    )
    xml = model(
        '<startEvent id="outer_start"/>'
        + flow("outer_start", "sub")
        + (
            f'<callActivity id="sub" calledElement="called">{loop}</callActivity>'
            if called
            else f'<subProcess id="sub">{loop}{body}</subProcess>'
        )
        + flow("sub", "outer_end")
        + '<endEvent id="outer_end"/>',
        "outer",
    )

    def resolver(_context):
        return api.CallActivityDefinition("called", inner)

    def close(name: str, position: int) -> None:
        items = sorted(
            item.id
            for item in api.execute_query(session, api.GetPendingTasksQuery(*actor))
            if item.task_title == name
        )
        api.execute_command(
            session, api.ClaimTaskCommand(actor[0], items[position], actor[1])
        )
        api.execute_command(
            session, api.CompleteTaskCommand(actor[0], items[position], actor[1])
        )
        reload(session)

    instance = start(session, actor, xml, call_activity_resolver=resolver)
    close("a", 0)
    close("b", 1)
    assert completed(instance, "next") == 0
    close("b", 0)
    assert completed(instance, "next") == 1
    close("a", 0)
    assert completed(instance, "next") == 2
    assert instance.status == "user_input_required"
    close("c", 0)
    close("c", 0)
    assert instance.status == "complete"
    assert completed(instance, "next") == 2


def test_late_answer_reaches_work_open_in_a_subprocess(session, actor):
    after = (
        flow("join", "sub")
        + '<subProcess id="sub"><startEvent id="in_start"/>'
        + flow("in_start", "inside")
        + user_task("inside")
        + flow("inside", "check")
        + script("check", "seen = answer")
        + flow("check", "in_end")
        + '<endEvent id="in_end"/></subProcess>'
        + flow("sub", "end")
    )
    instance = start(session, actor, reviews(before="answer = None", after=after))
    finish(session, actor, "a")
    finish(session, actor, "b")
    finish(session, actor, "c", task_data={"answer": "late"})
    finish(session, actor, "inside")
    assert instance.status == "complete"
    assert data(instance) == {"answer": "late", "seen": "late"}


def test_condition_that_can_no_longer_hold_puts_the_instance_in_error(session, actor):
    condition = "[a, b, c].count('yes') &gt;= 2"
    xml = reviews(condition, before="a = b = c = None")
    instance = start(session, actor, xml)
    finish(session, actor, "a", task_data={"a": "yes"})
    finish(session, actor, "b", task_data={"b": "no"})
    session.commit()
    with pytest.raises(WorkflowTaskException, match="'join'.*no branch is left"):
        finish(session, actor, "c", task_data={"c": "no"})
    session.commit()
    assert instance.status == "error"


def test_condition_that_fails_to_evaluate_is_reported(session, actor):
    instance = start(session, actor, reviews("missing &gt; 1"))
    session.commit()
    with pytest.raises(WorkflowTaskException, match="missing"):
        finish(session, actor, "a")
    session.commit()
    assert instance.status == "error"


@pytest.mark.parametrize("condition", [None, "", "  \n "])
def test_joining_gateway_needs_a_condition(session, actor, condition):
    with pytest.raises(api.ValidationError, match="'join'.*activationCondition"):
        deploy(session, actor, reviews(condition))


def test_condition_with_invalid_syntax_is_rejected_on_import(session, actor):
    with pytest.raises(api.ValidationError, match="'join'.*activationCondition"):
        deploy(session, actor, reviews("a &gt;&gt;= "))


def test_splitting_gateway_needs_no_condition(session, actor):
    xml = model(
        '<startEvent id="start"/>'
        + flow("start", "join")
        + gateway(None)
        + "".join(
            flow("join", name) + script(name, f"{name} = 1") + flow(name, "end")
            for name in ("left", "right")
        )
        + '<endEvent id="end"/>'
    )
    instance = start(session, actor, xml)
    assert instance.status == "complete"
    assert data(instance) == {"left": 1, "right": 1}


def test_instance_survives_a_new_session_between_branches(engine, session, actor):
    instance_id = start(session, actor, reviews()).id
    session.commit()
    for name in "abc":
        with Session(engine) as other:
            finish(other, actor, name)
            other.commit()
    with Session(engine) as other:
        instance = other.get(ProcessInstanceModel, instance_id)
        assert instance.status == "complete"
        assert data(instance) == {"runs": 1}


def retry(session, actor, instance) -> None:
    api.execute_command(
        session, api.RetryProcessInstanceCommand(actor[0], instance.id, actor[1])
    )


def fail(session, actor, instance, name: str, match: str, **values) -> None:
    session.commit()
    with pytest.raises(WorkflowTaskException, match=match):
        finish(session, actor, name, task_data=values)
    session.commit()
    assert instance.status == "error"


def in_subprocess(xml: str) -> str:
    start_tag, end_tag = '<startEvent id="start"/>', '<endEvent id="end"/>'
    head, rest = xml.split(start_tag)
    body, tail = rest.split(end_tag)
    return (
        f'{head}<startEvent id="outer"/>{flow("outer", "sub")}<subProcess id="sub">'
        f"{start_tag}{body}{end_tag}</subProcess>"
        f'{flow("sub", "outer_end")}<endEvent id="outer_end"/>{tail}'
    )


def with_compensation(xml: str) -> str:
    return xml.replace(
        '<endEvent id="end"/>',
        '<endEvent id="end"/>'
        '<boundaryEvent id="undo" attachedToRef="next"><compensateEventDefinition/>'
        '</boundaryEvent><scriptTask id="undone" isForCompensation="true">'
        "<script>undone = True</script></scriptTask>"
        '<association id="undo_link" associationDirection="One" sourceRef="undo" '
        'targetRef="undone"/>',
    )


def with_message(xml: str) -> str:
    """Add a message catch that is never reached; it changes how a retry runs."""
    process = re.search(r"<process [^>]*>", xml).group()
    process_id = re.search(r' id="([^"]+)"', process).group(1)
    return (
        xml.replace(
            process,
            f'<collaboration id="talk"><participant id="pool" '
            f'processRef="{process_id}"/>'
            '<correlationKey id="order_key" name="Order"><correlationPropertyRef>order'
            "</correlationPropertyRef></correlationKey></collaboration>"
            '<message id="paid" name="Paid"/>'
            '<correlationProperty id="order" name="Order">'
            '<correlationPropertyRetrievalExpression messageRef="paid">'
            "<messagePath>order</messagePath></correlationPropertyRetrievalExpression>"
            f"</correlationProperty>{process}",
        )
        .replace(
            flow("next", "end"),
            flow("next", "choose")
            + '<exclusiveGateway id="choose" default="choose_end"/>'
            + conditional("choose", "wait", "False")
            + '<sequenceFlow id="choose_end" sourceRef="choose" targetRef="end"/>'
            + '<intermediateCatchEvent id="wait">'
            + '<messageEventDefinition messageRef="paid"/></intermediateCatchEvent>'
            + flow("wait", "end"),
        )
        .replace(
            "</process>",
            '<correlationSubscription correlationKeyRef="order_key">'
            '<correlationPropertyBinding correlationPropertyRef="order">'
            "<dataPath>runs</dataPath></correlationPropertyBinding>"
            "</correlationSubscription></process>",
        )
    )


@pytest.mark.parametrize("wrap", [str, in_subprocess, with_compensation, with_message])
@pytest.mark.parametrize(
    ("condition", "before", "error"),
    [
        ("[a, b, c].count('yes') &gt;= 2", "a = b = c = None", "no branch is left"),
        ("activationCount == 3 and b == 'yes'", "b = None", "no branch is left"),
        ("activationCount == 3 and extra &gt; 1", "a = 1", "extra"),
    ],
)
def test_retry_with_a_corrected_value_continues_after_the_last_branch(
    session, actor, wrap, condition, before, error
):
    instance = start(session, actor, wrap(reviews(condition, before=before)))
    finish(session, actor, "a", task_data={"a": "yes"})
    finish(session, actor, "b", task_data={"b": "no"})
    fail(session, actor, instance, "c", error, c="no")
    upsert(session, actor, instance, "b", "yes")
    upsert(session, actor, instance, "extra", "2")
    retry(session, actor, instance)
    reload(session)
    assert instance.status == "complete"
    assert completed(instance, "next") == 1
    assert data(instance)["b"] == "yes"


def test_retry_without_a_correction_fails_again_and_can_be_repeated(session, actor):
    instance = start(session, actor, reviews("allowed == 'yes'", before="allowed = 0"))
    finish(session, actor, "a")
    finish(session, actor, "b")
    fail(session, actor, instance, "c", "no branch is left")
    for _ in range(2):
        with pytest.raises(WorkflowTaskException, match="no branch is left"):
            retry(session, actor, instance)
        # As after any failed retry: the failure was saved on its own.
        session.rollback()
        assert instance.status == "error"
    upsert(session, actor, instance, "allowed", "yes")
    retry(session, actor, instance)
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_retry_after_no_outgoing_flow_could_be_taken(session, actor):
    after = (
        conditional("join", "next", "route == 'go'")
        + script("next", "runs = globals().get('runs', 0) + 1")
        + flow("next", "end")
    )
    instance = start(session, actor, reviews(before="route = None", after=after))
    finish(session, actor, "a")
    fail(session, actor, instance, "b", "No conditions satisfied")
    upsert(session, actor, instance, "route", "go")
    retry(session, actor, instance)
    assert completed(instance, "next") == 1
    assert pending(session, actor) == {"c"}
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_retry_of_a_corrected_condition_continues_before_the_next_branch(
    session, actor
):
    instance = start(session, actor, reviews("needed &lt;= activationCount"))
    fail(session, actor, instance, "a", "needed")
    upsert(session, actor, instance, "needed", "1")
    retry(session, actor, instance)
    assert completed(instance, "next") == 1
    finish(session, actor, "b")
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


@pytest.mark.parametrize("wrap", [str, with_message])
@pytest.mark.parametrize("correct", [False, True])
def test_retry_waits_for_a_branch_that_can_still_arrive(session, actor, wrap, correct):
    instance = start(session, actor, wrap(reviews("needed &lt;= activationCount")))
    fail(session, actor, instance, "a", "needed")
    if correct:
        upsert(session, actor, instance, "needed", "2")
    retry(session, actor, instance)
    assert instance.status == "user_input_required"
    assert completed(instance, "next") == 0
    assert pending(session, actor) == {"b", "c"}
    finish(session, actor, "b", task_data={"needed": 2})
    assert completed(instance, "next") == 1
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


@pytest.mark.parametrize("wrap", [str, in_subprocess, with_compensation, with_message])
@pytest.mark.parametrize("needed", ["2", "3"])
def test_retry_after_several_branches_failed(session, actor, wrap, needed):
    instance = start(session, actor, wrap(reviews("needed &lt;= activationCount")))
    fail(session, actor, instance, "a", "needed")
    retry(session, actor, instance)
    fail(session, actor, instance, "b", "needed")
    upsert(session, actor, instance, "needed", needed)
    retry(session, actor, instance)
    reload(session)
    assert completed(instance, "next") == (1 if needed == "2" else 0)
    assert pending(session, actor) == {"c"}
    finish(session, actor, "c")
    reload(session)
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_retry_after_a_failed_branch_brought_its_own_wrong_value(session, actor):
    instance = start(session, actor, reviews("needed &lt;= activationCount"))
    fail(session, actor, instance, "a", "needed")
    retry(session, actor, instance)
    fail(session, actor, instance, "b", "needed", needed="two")
    upsert(session, actor, instance, "needed", "2")
    retry(session, actor, instance)
    assert completed(instance, "next") == 1
    assert pending(session, actor) == {"c"}
    finish(session, actor, "c")
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_retry_after_every_branch_failed(session, actor):
    instance = start(session, actor, reviews("needed &lt;= activationCount"))
    fail(session, actor, instance, "a", "needed")
    retry(session, actor, instance)
    fail(session, actor, instance, "b", "needed")
    retry(session, actor, instance)
    fail(session, actor, instance, "c", "needed")
    with pytest.raises(WorkflowTaskException, match="needed"):
        retry(session, actor, instance)
    session.rollback()
    assert instance.status == "error"
    upsert(session, actor, instance, "needed", "3")
    retry(session, actor, instance)
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_retry_of_a_failed_step_behind_the_gateway(session, actor):
    after = (
        flow("join", "call")
        + SERVICE
        + flow("call", "next")
        + script("next", "runs = globals().get('runs', 0) + 1")
        + flow("next", "end")
    )
    connector = Connector(fail=True)
    with connected(connector):
        instance = start(session, actor, reviews(before="answer = None", after=after))
        finish(session, actor, "a")
        session.commit()
        with pytest.raises(api.ServiceTaskExecutionError):
            finish(session, actor, "b")
        session.commit()
        connector.fail = False
        retry(session, actor, instance)
        assert completed(instance, "next") == 1
        finish(session, actor, "c", task_data={"answer": "late"})
    assert instance.status == "complete"
    assert data(instance) == {"answer": "late", "price": 1, "runs": 1}


@pytest.mark.parametrize("condition", [TWO, "activationCount &gt;= 3"])
def test_a_branch_ended_by_its_boundary_event_is_not_awaited(session, actor, condition):
    xml = reviews(condition).replace(
        user_task("c"),
        user_task("c")
        + '<boundaryEvent id="stop" attachedToRef="c">'
        + '<signalEventDefinition signalRef="sig"/></boundaryEvent>'
        + flow("stop", "stopped")
        + '<endEvent id="stopped"/>',
    )
    instance = start(session, actor, xml)
    finish(session, actor, "a")
    finish(session, actor, "b")
    publish(session, actor, "stop")
    session.commit()
    run(session, actor[0])
    session.commit()
    if condition == TWO:
        assert instance.status == "complete"
        assert completed(instance, "next") == 1
    else:
        assert instance.status == "error"
        assert completed(instance, "next") == 0


def test_two_flows_from_one_element_count_as_two_branches(session, actor):
    second = flow("fork", "join").replace('id="', 'id="second_', 1)
    xml = reviews(names="ab").replace(
        flow("a", "join"),
        flow("a", "fork")
        + '<parallelGateway id="fork"/>'
        + flow("fork", "join")
        + second,
    )
    instance = start(session, actor, xml)
    finish(session, actor, "a")
    assert completed(instance, "next") == 1
    finish(session, actor, "b")
    assert instance.status == "complete"
    assert completed(instance, "next") == 1


def test_branches_completed_together_continue_once(engine, session, actor):
    if engine.dialect.name != "postgresql":
        pytest.skip("needs row locks")
    instance_id = start(session, actor, reviews()).id
    finish(session, actor, "c")
    items = [
        item.id for item in api.execute_query(session, api.GetPendingTasksQuery(*actor))
    ]
    for item in items:
        api.execute_command(session, api.ClaimTaskCommand(actor[0], item, actor[1]))
    session.commit()
    ready = Barrier(2)

    def complete(item: int) -> None:
        with Session(engine) as worker:
            ready.wait(timeout=10)
            api.execute_command(
                worker, api.CompleteTaskCommand(actor[0], item, actor[1])
            )
            worker.commit()

    with ThreadPoolExecutor(max_workers=2) as pool:
        for future in [pool.submit(complete, item) for item in items]:
            future.result(timeout=30)
    session.expire_all()
    instance = session.get(ProcessInstanceModel, instance_id)
    assert instance.status == "complete"
    assert completed(instance, "next") == 1
    assert data(instance)["runs"] == 1
