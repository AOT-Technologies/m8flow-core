#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""One set of catch rules for every BPMN error, whoever raises it.

An error end event, a script's ``BpmnError`` and a connector's coded failure all
go to the nearest matching boundary event or event subprocess. Both the failed
task and its catcher keep the error's details.
"""

from __future__ import annotations

import signal
from datetime import datetime

import pytest
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.util.task import TaskState

from m8flow_core.errors import ServiceTaskExecutionError
from m8flow_core.services.error_escalation_runtime import (
    ERROR_DETAILS_KEY,
    MAX_RESPONSE_BODY_LENGTH,
    record_error_details,
)
from m8flow_core.services.workflow_engine import _restore_workflow
from m8flow_core.services.workflow_runtime import (
    _build_workflow,
    _run_all_catching_bpmn_errors,
)
from m8flow_core.services.workflow_state import _serialize_runtime_workflow
from test_bpmn_error_escalation_standards import (
    ERROR,
    ESCALATION,
    _boundary,
    _error_end,
    _escalation_then_continue,
    _flow,
    _handler,
    _markers,
    _process,
    _script,
    _work,
)

SCRIPT_ERROR = (
    f"{_script('Boom', 'raise BpmnError(&quot;A&quot;, &quot;Rejected&quot;)')}"
    f'<bpmn:endEvent id="WorkEnd" />{_flow("k9", "Boom", "WorkEnd")}'
)
END_ERROR = _error_end(ERROR("ErrA"))
THROWERS = [
    pytest.param(SCRIPT_ERROR, id="script"),
    pytest.param(END_ERROR, id="error-end-event"),
]


@pytest.fixture(autouse=True)
def _time_limit():
    """A handler that catches its own error used to loop forever."""

    if not hasattr(signal, "SIGALRM"):  # Windows: the other CI jobs keep the limit
        yield
        return

    def stop(*_args):
        raise TimeoutError("the engine did not stop")

    previous = signal.signal(signal.SIGALRM, stop)
    signal.alarm(20)
    yield
    signal.alarm(0)
    signal.signal(signal.SIGALRM, previous)


def _run(xml: str, *, restore: bool = False):
    workflow = _build_workflow(bpmn_xml=xml, dmn_xml=None, bpmn_process_id=None)
    if restore:
        workflow = _restore_workflow(_serialize_runtime_workflow(workflow))
    _run_all_catching_bpmn_errors(workflow)
    return workflow


def _fail(xml: str):
    workflow = _build_workflow(bpmn_xml=xml, dmn_xml=None, bpmn_process_id=None)
    with pytest.raises(WorkflowTaskException) as exc_info:
        _run_all_catching_bpmn_errors(workflow)
    return workflow, exc_info.value


def _named(workflow, name: str):
    [task] = [task for task in workflow.get_tasks() if task.task_spec.name == name]
    return task


def _with_variable(xml: str) -> str:
    return xml.replace(
        '<bpmn:error id="ErrA" name="ErrA" errorCode="A" />',
        '<bpmn:error id="ErrA" name="ErrA" errorCode="A"><bpmn:extensionElements>'
        '<s:variableName xmlns:s="http://spiffworkflow.org/bpmn/schema/1.0/core">'
        "err</s:variableName></bpmn:extensionElements></bpmn:error>",
    )


# --- which catcher ------------------------------------------------------------


@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("thrower", THROWERS)
def test_process_event_subprocess_catches(thrower, restore):
    xml = _process(_work(thrower), _handler("H", ERROR("ErrA"), "outer_handled"))
    workflow = _run(xml, restore=restore)
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled", "handler_saw"}
    assert _named(workflow, "Work").state == TaskState.CANCELLED


@pytest.mark.parametrize("thrower", THROWERS)
def test_inner_event_subprocess_wins_over_outer_boundary(thrower):
    work = _work(thrower, _handler("Inner", ERROR("ErrA"), "inner_handled"))
    xml = _process(work, _boundary("B", "Work", ERROR("ErrA"), "outer_handled"))
    workflow = _run(xml)
    assert workflow.completed
    assert _markers(workflow) == {
        "before_throw",
        "inner_handled",
        "handler_saw",
        "main_done",
    }


@pytest.mark.parametrize("thrower", THROWERS)
def test_boundary_on_a_multi_instance_subprocess_catches(thrower):
    loop = (
        '<bpmn:multiInstanceLoopCharacteristics isSequential="true">'
        "<bpmn:loopCardinality>2</bpmn:loopCardinality>"
        "</bpmn:multiInstanceLoopCharacteristics>"
    )
    xml = _process(
        _work(thrower, loop), _boundary("B", "Work", ERROR("ErrA"), "outer_handled")
    )
    workflow = _run(xml)
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled"}


def _rethrowing_handler(thrower: str) -> str:
    return (
        '<bpmn:subProcess id="H" triggeredByEvent="true">'
        f'<bpmn:startEvent id="HS">{ERROR("ErrA")}</bpmn:startEvent>'
        f"{thrower.replace('Boom', 'Again').replace('WorkEnd', 'HE')}"
        f"{_flow('h1', 'HS', 'Again')}</bpmn:subProcess>"
    ).replace('id="k9"', 'id="h9"')


@pytest.mark.parametrize("thrower", THROWERS)
def test_handler_that_throws_its_own_error_passes_it_outward(thrower):
    work = _work(thrower, _rethrowing_handler(thrower))
    xml = _process(work, _boundary("B", "Work", ERROR("ErrA"), "outer_handled"))
    workflow = _run(xml)
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled"}


@pytest.mark.parametrize("thrower", THROWERS)
def test_handler_that_throws_its_own_error_uncaught_fails(thrower):
    workflow, _ = _fail(_process(_work(thrower), _rethrowing_handler(thrower)))
    assert _named(workflow, "Again").state == TaskState.ERROR


def test_boundary_does_not_catch_an_error_from_another_boundary_path():
    """The timer path runs beside the review; it is not inside it."""
    timer = (
        '<bpmn:boundaryEvent id="T" attachedToRef="Work" cancelActivity="false">'
        "<bpmn:timerEventDefinition><bpmn:timeDate>"
        "&quot;2020-01-01T00:00:00+00:00&quot;"
        "</bpmn:timeDate></bpmn:timerEventDefinition></bpmn:boundaryEvent>"
        f"{SCRIPT_ERROR}{_flow('t1', 'T', 'Boom')}"
    )
    xml = _process(
        '<bpmn:manualTask id="Work" />',
        timer + _boundary("B", "Work", ERROR("ErrA"), "outer_handled"),
    )
    workflow, _ = _fail(xml)
    assert _named(workflow, "Boom").state == TaskState.ERROR
    assert _named(workflow, "Work").state == TaskState.READY


@pytest.mark.parametrize("thrower", THROWERS)
def test_error_event_subprocess_always_interrupts(thrower):
    """BPMN 2.0: ``isInterrupting="false"`` does not apply to error starts."""
    handler = _handler("H", ERROR("ErrA"), "outer_handled", interrupting=False)
    workflow = _run(_process(_work(thrower), handler))
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled", "handler_saw"}


@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("thrower", THROWERS)
def test_error_boundary_always_interrupts(thrower, restore):
    """BPMN 2.0: ``cancelActivity="false"`` does not apply to error boundaries."""
    outer = _boundary(
        "B", "Work", ERROR("ErrA"), "outer_handled", cancel_activity=False
    )
    workflow = _run(_process(_work(thrower), outer), restore=restore)
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled"}
    assert _named(workflow, "Work").state == TaskState.CANCELLED


def test_error_from_an_escalation_handler_reaches_the_error_handler():
    escalate = (
        f'<bpmn:intermediateThrowEvent id="Boom">{ESCALATION}'
        '</bpmn:intermediateThrowEvent><bpmn:endEvent id="WorkEnd" />'
        f"{_flow('k9', 'Boom', 'WorkEnd')}"
    )
    escalation_handler = _rethrowing_handler(END_ERROR).replace(
        ERROR("ErrA"), ESCALATION, 1
    )
    handlers = escalation_handler + _handler("E", ERROR("ErrA"), "outer_handled")
    workflow = _run(_process(_work(escalate), handlers))
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "outer_handled", "handler_saw"}


# --- the error's details ------------------------------------------------------


@pytest.mark.parametrize(
    ("thrower", "message"),
    [
        pytest.param(SCRIPT_ERROR, "Rejected", id="script"),
        pytest.param(END_ERROR, "ErrA", id="error-end-event"),
    ],
)
@pytest.mark.parametrize("catcher", ["boundary", "event-subprocess"])
@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("error_name", ["ErrA", ERROR_DETAILS_KEY])
def test_variable_and_both_tasks_receive_the_details(
    thrower, message, catcher, restore, error_name
):
    """An error may have the name that the details are saved under."""
    if catcher == "boundary":
        outer, catching = _boundary("C", "Work", ERROR("ErrA"), "outer_handled"), ["C"]
    else:
        outer, catching = _handler("C", ERROR("ErrA"), "outer_handled"), ["C", "CS"]
    xml = _with_variable(_process(_work(thrower), outer))
    xml = xml.replace('name="ErrA"', f'name="{error_name}"')
    message = message.replace("ErrA", error_name)
    workflow = _run(xml, restore=restore)

    assert workflow.data["err"] == {"code": "A", "message": message}
    details = _named(workflow, "Boom").internal_data[ERROR_DETAILS_KEY]
    assert datetime.fromisoformat(details["time"]).tzinfo is not None
    assert {key: details[key] for key in ("code", "message", "task_id")} == {
        "code": "A",
        "message": message,
        "task_id": "Boom",
    }
    assert details["task_guid"] == str(_named(workflow, "Boom").id)
    for name in catching:
        assert _named(workflow, name).internal_data[ERROR_DETAILS_KEY] == details


def test_an_escalation_may_have_the_name_the_details_are_saved_under():
    xml = _process(
        _work(_escalation_then_continue()),
        _boundary("B", "Work", ESCALATION, "outer_handled"),
    ).replace(
        '<bpmn:escalation id="EscA" name="EscA" escalationCode="A" />',
        f'<bpmn:escalation id="EscA" name="{ERROR_DETAILS_KEY}" escalationCode="A">'
        '<bpmn:extensionElements xmlns:s="http://spiffworkflow.org/bpmn/schema/1.0/core">'
        "<s:payloadExpression>{'level': 2}</s:payloadExpression>"
        "<s:variableName>seen</s:variableName>"
        "</bpmn:extensionElements></bpmn:escalation>",
    )
    workflow = _run(xml)
    assert _markers(workflow) == {"before_throw", "outer_handled"}
    assert workflow.data["seen"] == {"level": 2}


def test_uncaught_error_end_event_says_which_error_was_not_caught():
    workflow, exc = _fail(_process(_work(END_ERROR)))
    assert "'A'" in str(exc)
    details = _named(workflow, "Boom").internal_data[ERROR_DETAILS_KEY]
    assert details["code"] == "A"
    assert details["message"] in str(exc)


def test_uncaught_script_failure_keeps_a_readable_message():
    thrower = SCRIPT_ERROR.replace(
        "raise BpmnError(&quot;A&quot;, &quot;Rejected&quot;)", "1 / 0"
    )
    outer = _boundary("B", "Work", ERROR(None), "outer_handled")
    workflow, _ = _fail(_process(_work(thrower), outer))
    details = _named(workflow, "Boom").internal_data[ERROR_DETAILS_KEY]
    assert details["code"] is None
    assert "division by zero" in details["message"]


def test_catch_all_boundary_catches_a_blank_error_code():
    thrower = SCRIPT_ERROR.replace(
        "BpmnError(&quot;A&quot;, &quot;Rejected&quot;)", "BpmnError(&quot;&quot;)"
    )
    workflow = _run(
        _process(_work(thrower), _boundary("B", "Work", ERROR(None), "outer_handled"))
    )
    assert "outer_handled" in _markers(workflow)


def test_response_body_is_cut_only_when_it_is_saved():
    """A host masks secrets in the whole body first; a cut one could keep a part."""
    body = "x" * MAX_RESPONSE_BODY_LENGTH + "secret"
    error = ServiceTaskExecutionError("failed", response_body=body)
    assert error.response_body == body

    _, exc = _fail(_process(_work(END_ERROR)))
    task = exc.task
    record_error_details(task, code="A", message="failed", response_body=body)
    saved = task.internal_data[ERROR_DETAILS_KEY]["response_body"]
    assert saved == body[:MAX_RESPONSE_BODY_LENGTH]
