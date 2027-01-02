#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Compensation next to elements that compensation itself does not support.

A call activity, loop, multi-instance activity, error event or event subprocess
is refused only where compensation would have to handle it.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select

from m8flow_core import api
from m8flow_core.db import build_session_factory
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.workflow_engine import _restore_workflow

TENANT = "comp"
LOOPS = {
    "standardLoopCharacteristics": "<standardLoopCharacteristics loopMaximum='2'>"
    "<loopCondition>True</loopCondition></standardLoopCharacteristics>",
    "multiInstanceLoopCharacteristics": "<multiInstanceLoopCharacteristics>"
    "<loopCardinality>2</loopCardinality></multiInstanceLoopCharacteristics>",
}


def flow(source: str, target: str) -> str:
    return (
        f'<sequenceFlow id="f_{source}_{target}" '
        f'sourceRef="{source}" targetRef="{target}"/>'
    )


def script(name: str, code: str, inner: str = "") -> str:
    return f'<scriptTask id="{name}">{inner}<script>{code}</script></scriptTask>'


def undoable(name: str, inner: str = "") -> str:
    """A script task with a compensation boundary and its handler."""
    return (
        script(name, f"{name} = 1", inner)
        + f'<boundaryEvent id="b_{name}" name="Undo {name}?" attachedToRef="{name}" '
        'cancelActivity="false"><compensateEventDefinition/></boundaryEvent>'
        f'<association id="a_{name}" sourceRef="b_{name}" targetRef="undo_{name}"/>'
        f'<scriptTask id="undo_{name}" isForCompensation="true">'
        f"<script>undone_{name} = 1</script></scriptTask>"
    )


def scope(name: str, body: str, *steps: str, tag: str = "subProcess") -> str:
    """An embedded scope that runs ``steps`` in order; ``body`` declares them."""
    chain = [f"{name}_start", *steps, f"{name}_end"]
    flows = "".join(flow(a, b) for a, b in zip(chain, chain[1:], strict=False))
    return (
        f'<{tag} id="{name}"><startEvent id="{name}_start"/>{body}'
        f'<endEvent id="{name}_end"/>{flows}</{tag}>'
    )


def definitions(body: str) -> str:
    return (
        '<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiff="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        f'targetNamespace="urn:compensation">{body}</definitions>'
    )


A = scope("A", undoable("pay"), "pay")
CALL = '<callActivity id="call" name="Close request" calledElement="child"/>'
CATCH = (
    '<boundaryEvent id="caught" attachedToRef="B">'
    '<errorEventDefinition errorRef="Err"/></boundaryEvent>'
    '<userTask id="fix" name="Fix"/>' + flow("caught", "fix") + flow("fix", "throw")
)


def model(b: str, extra: str = "", *, throw: str = "", other: str = "") -> str:
    """A (undoable) -> B -> compensation throw -> After."""
    return definitions(
        '<error id="Err" errorCode="E1"/><signal id="Sig" name="Alert"/>'
        '<process id="saga" isExecutable="true"><startEvent id="start"/>'
        + A
        + b
        + '<intermediateThrowEvent id="throw"><compensateEventDefinition '
        + f'{throw}/></intermediateThrowEvent><userTask id="after" name="After"/>'
        + '<endEvent id="end"/>'
        + flow("start", "A")
        + flow("A", "B")
        + flow("B", "throw")
        + flow("throw", "after")
        + flow("after", "end")
        + extra
        + "</process>"
        + other
    )


def child(task_id: str = "child_task", body: str | None = None) -> str:
    body = body or f'<userTask id="{task_id}" name="Child task"/>'
    return definitions(
        '<process id="child" isExecutable="true"><startEvent id="c_start"/>'
        + body
        + '<endEvent id="c_end"/>'
        + flow("c_start", task_id)
        + flow(task_id, "c_end")
        + "</process>"
    )


@pytest.fixture(autouse=True)
def close_sessions(engine):
    """Close each Run's session before ``engine`` drops the tables."""
    yield
    for run in Run.opened:
        run.session.close()
    Run.opened.clear()


class Run:
    """One tenant and instance; ``restart`` continues on a new session."""

    opened: list[Run] = []

    def __init__(self, engine, xml: str, called: str | None = None) -> None:
        self.engine = engine
        self.session = build_session_factory(engine)()
        self.opened.append(self)
        now = datetime.now(UTC)
        user = UserModel(
            username="operator",
            service=TENANT,
            service_id="operator",
            created_at=now,
            updated_at=now,
        )
        self.session.add_all(
            [M8flowTenantModel(id=TENANT, name=TENANT, slug=TENANT), user]
        )
        self.session.flush()
        ensure_v1_role(
            self.session, tenant_id=TENANT, role_name=ROLE_ADMIN, user_ids=[user.id]
        )
        self.user = user.id
        self.definition = self.do(
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT,
                bpmn_identifier="saga",
                user_id=self.user,
                source_bpmn_xml=xml,
            )
        ).id
        self.called = called

    def do(self, command):
        return api.execute_command(self.session, command)

    def start(self) -> Run:
        def resolve(context):
            assert self.called is not None
            return api.CallActivityDefinition(context.called_element, self.called)

        self.do(
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT,
                bpmn_process_definition_id=self.definition,
                process_initiator_id=self.user,
                call_activity_resolver=resolve,
            )
        )
        return self

    def restart(self) -> Run:
        self.session.commit()
        self.session.close()
        self.session = build_session_factory(self.engine)()
        return self

    @property
    def instance(self) -> ProcessInstanceModel:
        return self.session.scalars(select(ProcessInstanceModel)).one()

    @property
    def status(self) -> str:
        return str(self.instance.status)

    def pending(self) -> list[str]:
        query = api.GetPendingTasksQuery(TENANT)
        return sorted(
            item.task_title for item in api.execute_query(self.session, query)
        )

    def finish(self, title: str, data: dict | None = None) -> None:
        query = api.GetPendingTasksQuery(TENANT)
        item = next(
            item
            for item in api.execute_query(self.session, query)
            if item.task_title == title
        )
        self.do(api.ClaimTaskCommand(TENANT, item.id, self.user))
        self.do(api.CompleteTaskCommand(TENANT, item.id, self.user, task_data=data))

    def undone(self) -> list[tuple[str, str]]:
        """Explicitly handled activities in completion order, with their state."""
        query = api.GetProcessInstanceCompensationsQuery(TENANT, self.instance.id)
        return [
            (row.activity_id, str(row.status))
            for row in api.execute_query(self.session, query)
            if row.handler_id
        ]


def check(xml: str) -> None:
    api.validate_compensation_bpmn(xml)


def test_call_activity_elsewhere_runs_and_compensation_works(engine) -> None:
    run = Run(engine, model(scope("B", CALL, "call")), child()).start().restart()
    assert run.pending() == ["Child task"]
    assert run.undone() == [("pay", "available")]

    run.finish("Child task")

    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]
    run.finish("After")
    assert run.status == "complete"


def test_cancel_during_a_call_undoes_the_earlier_work(engine) -> None:
    run = Run(engine, model(scope("B", CALL, "call")), child()).start().restart()

    run.do(api.CancelProcessInstanceCommand(TENANT, run.instance.id, run.user))

    assert run.status == "cancelled"
    assert run.pending() == []
    assert run.undone() == [("pay", "completed")]


def test_called_process_task_with_the_same_id_is_not_compensated(engine) -> None:
    run = Run(engine, model(scope("B", CALL, "call")), child("pay")).start()
    run.restart().finish("Child task")
    assert run.undone() == [("pay", "completed")]


def test_call_without_handler_beside_undoable_work_in_the_throw_scope(engine) -> None:
    body = (
        undoable("book")
        + CALL
        + '<intermediateThrowEvent id="inner"><compensateEventDefinition/>'
        "</intermediateThrowEvent>"
    )
    run = Run(engine, model(scope("B", body, "book", "call", "inner")), child())
    run.start().finish("Child task")
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed"), ("book", "completed")]


def test_called_process_with_compensation_is_still_refused(engine) -> None:
    called = child("book", undoable("book"))
    run = Run(engine, model(scope("B", CALL, "call")), called)
    with pytest.raises(api.CallActivityResolutionError, match="'child' uses compens"):
        run.start()


def test_called_process_in_the_same_file_with_compensation_is_refused() -> None:
    other = (
        '<process id="child" isExecutable="true"><startEvent id="o_start"/>'
        + undoable("book")
        + flow("o_start", "book")
        + "</process>"
    )
    with pytest.raises(api.ValidationError, match="'Close request'.*'child'.*uses"):
        check(model(scope("B", CALL, "call"), other=other))


def test_called_process_that_calls_the_compensating_process_is_refused(engine) -> None:
    called = child("back", '<callActivity id="back" calledElement="saga"/>')
    run = Run(engine, model(scope("B", CALL, "call")), called)
    with pytest.raises(api.CallActivityResolutionError, match="'saga' uses compens"):
        run.start()


@pytest.mark.parametrize("loop", LOOPS)
def test_loop_elsewhere_runs_and_compensation_works(engine, loop) -> None:
    b = scope("B", script("step", "step = 1", LOOPS[loop]), "step")
    run = Run(engine, model(b)).start()
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_error_end_event_elsewhere_is_caught(engine) -> None:
    b = scope("B", "").replace(
        '<endEvent id="B_end"/>',
        '<endEvent id="B_end"><errorEventDefinition errorRef="Err"/></endEvent>',
    )
    run = Run(engine, model(b, CATCH)).start().restart()
    assert run.pending() == ["Fix"]
    run.finish("Fix")
    assert run.undone() == [("pay", "completed")]


def test_script_error_elsewhere_reaches_its_boundary(engine) -> None:
    b = scope("B", script("step", 'raise BpmnError("E1")'), "step")
    run = Run(engine, model(b, CATCH)).start().restart()
    assert run.pending() == ["Fix"]
    run.finish("Fix")
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_script_error_after_a_user_task_reaches_its_boundary(engine) -> None:
    body = '<userTask id="ask" name="Ask"/>' + script("step", 'raise BpmnError("E1")')
    run = Run(engine, model(scope("B", body, "ask", "step"), CATCH)).start().restart()
    run.finish("Ask")
    assert run.pending() == ["Fix"]


class Connector:
    connector_key = "crm"

    def __init__(self, code: str | None) -> None:
        self.code = code

    def list_commands(self):
        return (api.ServiceTaskCommandDefinition("crm", "Run"),)

    def execute(self, request):
        if self.code:
            raise api.ServiceTaskExecutionError("refused", error_code=self.code)
        return api.ServiceTaskResult()


SERVICE = (
    '<serviceTask id="notify"><extensionElements>'
    '<spiff:serviceTaskOperator id="crm/Run"><spiff:parameters/>'
    "</spiff:serviceTaskOperator></extensionElements></serviceTask>"
)


def test_connector_error_elsewhere_reaches_its_boundary(engine) -> None:
    b = scope("B", SERVICE, "notify")
    connector = Connector("E1")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        run = Run(engine, model(b, CATCH)).start()
        assert run.pending() == ["Fix"]


def test_unmatched_connector_error_fails_and_can_be_retried(engine) -> None:
    b = scope("B", SERVICE, "notify")
    connector = Connector("OTHER")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        run = Run(engine, model(b, CATCH))
        with pytest.raises(api.ServiceTaskExecutionError):
            run.start()
        run.restart()
        assert run.status == "error"
        connector.code = None
        run.do(api.RetryProcessInstanceCommand(TENANT, run.instance.id, run.user))
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_handler_error_never_reaches_a_boundary_of_the_main_flow(engine) -> None:
    """A failed undo step stops compensation; no error boundary may hide it."""
    guarded = (
        scope("B", '<userTask id="hold" name="Hold"/>', "hold")
        + '<boundaryEvent id="guard" attachedToRef="B">'
        '<errorEventDefinition errorRef="Err"/></boundaryEvent>'
        '<endEvent id="hidden"/>' + flow("guard", "hidden")
    )
    xml = model(guarded).replace("undone_pay = 1", 'raise BpmnError("E1")')
    run = Run(engine, xml).start()
    with pytest.raises(api.CompensationExecutionError):
        run.finish("Hold")
    assert run.status == "error"
    assert run.undone() == [("pay", "failed")]


ESP = (
    '<subProcess id="ES" triggeredByEvent="true">'
    '<startEvent id="es" isInterrupting="{interrupting}">{event}</startEvent>'
    '<userTask id="react" name="React"/><endEvent id="es_end"/>'
    + flow("es", "react")
    + flow("react", "es_end")
    + "</subProcess>"
)
CONDITION = (
    "<conditionalEventDefinition><condition>{}</condition></conditionalEventDefinition>"
)
TWO_STEPS = scope(
    "B",
    '<userTask id="one" name="One"/><userTask id="two" name="Two"/>',
    "one",
    "two",
)


@pytest.mark.parametrize("interrupting", ["true", "false"])
def test_conditional_event_subprocess_elsewhere_runs(engine, interrupting) -> None:
    """Conditions are only checked between runs, so the loop must check them."""
    esp = ESP.format(interrupting=interrupting, event=CONDITION.format("alarm"))
    xml = model(TWO_STEPS, esp).replace("pay = 1", "pay = 1; alarm = False", 1)
    run = Run(engine, xml).start().restart()
    assert run.pending() == ["One"]
    run.finish("One", {"alarm": True})
    expected = ["React"] if interrupting == "true" else ["React", "Two"]
    assert run.pending() == expected


def test_unused_event_subprocess_does_not_block_completion(engine) -> None:
    esp = ESP.format(interrupting="false", event=CONDITION.format("False"))
    run = Run(engine, model(TWO_STEPS, esp)).start().restart()
    for title in ("One", "Two", "After"):
        run.finish(title)
    assert run.status == "complete"
    assert run.undone() == [("pay", "completed")]


def test_signal_event_subprocess_elsewhere_runs(engine) -> None:
    event = '<signalEventDefinition signalRef="Sig"/>'
    esp = ESP.format(interrupting="false", event=event)
    run = Run(engine, model(TWO_STEPS, esp)).start().restart()
    run.do(api.PublishSignalCommand(TENANT, "Alert", run.user, "alert-1"))
    run.do(api.RunSignalDeliveriesCommand(TENANT))
    assert run.pending() == ["One", "React"]
    for title in ("React", "One", "Two"):
        run.finish(title)
    assert run.undone() == [("pay", "completed")]


def test_error_event_subprocess_elsewhere_runs(engine) -> None:
    event = '<errorEventDefinition errorRef="Err"/>'
    esp = ESP.format(interrupting="true", event=event)
    b = scope("B", script("step", 'raise BpmnError("E1")'), "step")
    run = Run(engine, model(b, esp)).start()
    assert run.pending() == ["React"]


HANDLER_SUB = (
    script("book", "book = 1")
    + '<boundaryEvent id="b_book" attachedToRef="book" cancelActivity="false">'
    '<compensateEventDefinition/></boundaryEvent><association id="a_book" '
    'sourceRef="b_book" targetRef="undo"/>'
)


def in_handler(body: str, *steps: str) -> str:
    handler = scope("undo", body, *steps).replace(
        '<subProcess id="undo">',
        '<subProcess id="undo" name="Undo booking" isForCompensation="true">',
    )
    return model(scope("B", HANDLER_SUB + handler, "book"))


def bound_call(attrs: str = "") -> str:
    return (
        CALL.replace("<callActivity", f"<callActivity{attrs}")
        + '<boundaryEvent id="b_call" attachedToRef="call" cancelActivity="false">'
        '<compensateEventDefinition/></boundaryEvent><association id="a_call" '
        'sourceRef="b_call" targetRef="undo_call"/>'
        '<userTask id="undo_call" isForCompensation="true"/>'
    )


def transaction(body: str, *steps: str) -> str:
    return (
        scope("B", body, *steps, tag="transaction").replace(
            '<endEvent id="B_end"/>',
            '<endEvent id="B_end"><cancelEventDefinition/></endEvent>',
        )
        + '<boundaryEvent id="cancelled" attachedToRef="B"><cancelEventDefinition/>'
        '</boundaryEvent><endEvent id="gone"/>' + flow("cancelled", "gone")
    )


LOOP = LOOPS["standardLoopCharacteristics"]
MI = LOOPS["multiInstanceLoopCharacteristics"]
ERROR_BOUNDARY = (
    '<boundaryEvent id="oops" name="Oops" attachedToRef="step">'
    '<errorEventDefinition errorRef="Err"/></boundaryEvent>'
)
SIGNAL_ESP = ESP.format(
    interrupting="false", event='<signalEventDefinition signalRef="Sig"/>'
)


@pytest.mark.parametrize(
    ("xml", "message"),
    [
        pytest.param(
            model(scope("B", bound_call(), "call")),
            "Call activity 'Close request' can't be compensated yet",
            id="call-with-boundary",
        ),
        pytest.param(
            model(CALL.replace('"call"', '"B"'), throw='activityRef="B"'),
            "Call activity 'Close request' can't be compensated yet",
            id="call-named-by-throw",
        ),
        pytest.param(
            in_handler(CALL, "call"),
            "Call activity 'Close request' isn't supported inside compensation "
            "handler 'Undo booking' yet",
            id="call-in-handler",
        ),
        pytest.param(
            model(
                scope(
                    "B",
                    HANDLER_SUB + '<callActivity id="undo" calledElement="child" '
                    'isForCompensation="true"/>',
                    "book",
                )
            ),
            "Call activity 'undo' can't be a compensation handler yet",
            id="call-as-handler",
        ),
        pytest.param(
            model(transaction(CALL, "call")),
            "Call activity 'Close request' isn't supported inside Transaction 'B' "
            "with a Cancel Boundary Event yet",
            id="call-in-transaction",
        ),
        pytest.param(
            model(scope("B", undoable("book", MI), "book")),
            "Multi-instance activity 'book' can't be compensated yet",
            id="multi-instance-with-boundary",
        ),
        pytest.param(
            model(scope("B", undoable("book", LOOP), "book")),
            "Loop activity 'book' can't be compensated yet",
            id="loop-with-boundary",
        ),
        pytest.param(
            model(scope("B", MI + undoable("book"), "book")),
            "Multi-instance activity 'B' can't contain compensation yet",
            id="multi-instance-around-compensation",
        ),
        pytest.param(
            in_handler(script("step", "x = 1", MI), "step"),
            "Multi-instance activity 'step' isn't supported inside compensation "
            "handler 'Undo booking' yet",
            id="multi-instance-in-handler",
        ),
        pytest.param(
            in_handler(script("step", "x = 1") + ERROR_BOUNDARY, "step"),
            "Error event 'Oops' isn't supported inside compensation handler "
            "'Undo booking' yet",
            id="error-in-handler",
        ),
        pytest.param(
            in_handler(script("step", "x = 1") + SIGNAL_ESP, "step"),
            "Event subprocess 'ES' isn't supported inside compensation handler "
            "'Undo booking' yet",
            id="event-subprocess-in-handler",
        ),
        pytest.param(
            model(
                TWO_STEPS,
                SIGNAL_ESP.replace(
                    '<endEvent id="es_end"/>',
                    '<endEvent id="es_end"><compensateEventDefinition/></endEvent>',
                ),
            ),
            "Event subprocess 'ES' can't contain compensation yet",
            id="event-subprocess-around-compensation",
        ),
    ],
)
def test_unsupported_elements_on_the_compensation_path_are_named(xml, message) -> None:
    with pytest.raises(api.ValidationError) as error:
        check(xml)
    assert str(error.value) == message


@pytest.mark.parametrize(
    "annotation",
    [
        "",
        '<textAnnotation id="note"/><association id="to_note" sourceRef="b_ask" '
        'targetRef="note"/>',
    ],
    ids=["bare", "with-annotation"],
)
def test_boundary_without_handler_is_named_first(annotation) -> None:
    """The model also has unrelated calls and event subprocesses."""
    body = (
        '<userTask id="ask" name="2.5 Start the request"/><boundaryEvent id="b_ask" '
        'name="Cancel request" attachedToRef="ask"><compensateEventDefinition/>'
        "</boundaryEvent>" + annotation
    )
    xml = model(scope("B", body + CALL, "ask", "call"), SIGNAL_ESP)
    with pytest.raises(api.ValidationError) as error:
        check(xml)
    assert str(error.value) == (
        "Compensation boundary 'Cancel request' on '2.5 Start the request' "
        "has no handler"
    )


def test_error_boundary_on_an_undoable_activity(engine) -> None:
    """The failed attempt is not undone; only completed work is."""
    body = undoable("book").replace("book = 1", 'raise BpmnError("E1")', 1)
    body += '<boundaryEvent id="oops" attachedToRef="book"><errorEventDefinition '
    body += 'errorRef="Err"/></boundaryEvent>' + flow("oops", "B_end")
    run = Run(engine, model(scope("B", body, "book"))).start()
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_failed_task_in_a_called_process_can_be_retried(engine) -> None:
    called = child("notify", SERVICE)
    connector = Connector("E1")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        run = Run(engine, model(scope("B", CALL, "call")), called)
        with pytest.raises(api.ServiceTaskExecutionError):
            run.start()
        run.restart()
        workflow = _restore_workflow(run.instance.workflow_state_json)
        [failed] = workflow.get_tasks(state=TaskState.ERROR)
        connector.code = None
        run.do(
            api.RetryFailedTaskCommand(
                TENANT, run.instance.id, str(failed.id), run.user
            )
        )
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_process_retry_after_a_failure_in_a_called_process(engine) -> None:
    connector = Connector("E1")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        run = Run(engine, model(scope("B", CALL, "call")), child("notify", SERVICE))
        with pytest.raises(api.ServiceTaskExecutionError):
            run.start()
        run.restart()
        connector.code = None
        run.do(api.RetryProcessInstanceCommand(TENANT, run.instance.id, run.user))
    assert run.pending() == ["After"]
    assert run.undone() == [("pay", "completed")]


def test_error_from_a_called_process_reaches_the_callers_boundary(engine) -> None:
    called = child("step", script("step", 'raise BpmnError("E1")'))
    run = Run(engine, model(scope("B", CALL, "call"), CATCH), called).start()
    assert run.pending() == ["Fix"]


def test_error_boundary_on_a_cancellable_transaction(engine) -> None:
    """An error leaves the Transaction at once; its own work is not undone."""
    body = undoable("book") + script("step", 'raise BpmnError("E1")')
    run = Run(engine, model(transaction(body, "book", "step"), CATCH)).start()
    assert run.pending() == ["Fix"]
    run.finish("Fix")
    assert run.undone() == [("pay", "completed"), ("book", "available")]


def test_error_end_event_inside_a_cancellable_transaction_is_named() -> None:
    body = script("step", "x = 1") + ERROR_BOUNDARY
    with pytest.raises(api.ValidationError, match="Error event 'Oops'.*Transaction"):
        check(model(transaction(body, "step")))


def test_error_is_caught_while_an_undo_task_waits(engine) -> None:
    """A throw that does not wait leaves undo work open beside the main flow."""
    b = scope("B", script("step", "step = 1"), "step")
    xml = model(b, throw='waitForCompletion="false"').replace(
        '<scriptTask id="undo_pay" isForCompensation="true">'
        "<script>undone_pay = 1</script></scriptTask>",
        '<userTask id="undo_pay" name="Refund" isForCompensation="true"/>',
    )
    late = scope("late", script("boom", 'raise BpmnError("E1")'), "boom")
    late += CATCH.replace('attachedToRef="B"', 'attachedToRef="late"').replace(
        flow("fix", "throw"), flow("fix", "end")
    )
    xml = xml.replace(flow("after", "end"), late + flow("after", "late"))
    run = Run(engine, xml).start().restart()
    assert run.pending() == ["After", "Refund"]
    run.finish("After")
    assert run.pending() == ["Fix", "Refund"]
    run.finish("Refund")
    run.finish("Fix")
    assert run.status == "complete"
    assert run.undone() == [("pay", "completed")]
