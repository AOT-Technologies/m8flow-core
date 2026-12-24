#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""BPMN error and escalation catch semantics for SpiffWorkflow.

Instance-local adapters: no Spiff classes are patched globally.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import UTC, datetime
from types import MethodType
from typing import Any

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.parser.event_parsers import (
    CONDITIONAL_EVENT_XPATH,
    ERROR_EVENT_XPATH,
    ESCALATION_EVENT_XPATH,
    MESSAGE_EVENT_XPATH,
    SIGNAL_EVENT_XPATH,
    TIMER_EVENT_XPATH,
)
from SpiffWorkflow.bpmn.specs.event_definitions.item_aware_event import (
    ErrorEventDefinition,
    EscalationEventDefinition,
)
from SpiffWorkflow.bpmn.specs.mixins.events.event_types import CatchingEvent
from SpiffWorkflow.bpmn.specs.mixins.events.intermediate_event import BoundaryEvent
from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.specs.event_definitions import (
    ErrorEventDefinition as ParsedErrorEventDefinition,
)
from SpiffWorkflow.util.deep_merge import DeepMerge
from SpiffWorkflow.util.task import TaskState

from m8flow_core.services.signal_runtime import SignalStartParser

_INTERRUPTING_EXTENSION = "m8f_interrupting"

# Task ``internal_data`` key for an error's details: on the task that failed and
# on the boundary event or event subprocess that caught it.
ERROR_DETAILS_KEY = "m8f_error"
_PENDING_PAYLOAD_KEY = "m8f_error_payload"
MAX_RESPONSE_BODY_LENGTH = 4000


_XML_BOOLEANS = {"true": True, "1": True, "false": False, "0": False}


def _xml_bool(value: str | None, *, default: bool) -> bool:
    """Read an ``xsd:boolean`` attribute: ``true``/``1`` or ``false``/``0``."""
    if value is None:
        return default
    return _XML_BOOLEANS.get(value.strip().lower(), default)


class EventSubprocessStartEventParser(SignalStartParser):
    """Parse error and escalation start events of event subprocesses as triggers.

    Spiff only parses message, signal, timer and conditional start events, so an
    error or escalation event subprocess became a none start: it ran every time
    its scope started and caught nothing. As a trigger, Spiff lists the
    event subprocess in the start task's ``trigger_specs`` and
    ``_throw_to_nearest_catcher`` starts it. ``isInterrupting`` is kept in the
    start event's extensions, which the workflow serializer saves.
    """

    def _in_event_subprocess(self) -> bool:
        parent = self.node.getparent()
        return parent is not None and _xml_bool(
            parent.get("triggeredByEvent"), default=False
        )

    def create_task(self) -> Any:
        xpaths = [
            MESSAGE_EVENT_XPATH,
            SIGNAL_EVENT_XPATH,
            TIMER_EVENT_XPATH,
            CONDITIONAL_EVENT_XPATH,
        ]
        if self._in_event_subprocess():
            xpaths += [ERROR_EVENT_XPATH, ESCALATION_EVENT_XPATH]
        task = self._create_task(self.get_event_definition(xpaths))
        self.spec.start.connect(task)
        return task

    def parse_extensions(self, node: Any = None) -> dict[str, Any]:
        extensions: dict[str, Any] = super().parse_extensions(node)
        if node is None and self._in_event_subprocess():
            extensions[_INTERRUPTING_EXTENSION] = _xml_bool(
                self.node.get("isInterrupting"), default=True
            )
        return extensions


def install_scoped_error_escalation_throw(workflow: BpmnWorkflow) -> None:
    """Route error and escalation throws through ``_throw_to_nearest_catcher``.

    Spiff's throw for these events has no target scope, so every matching
    waiting catcher in the whole process caught it. The override is an
    instance attribute, so it is not serialized and is installed on every build
    and restore, together with the handlers' wiring to their scope's end.
    """
    for spec in (workflow.spec, *workflow.subprocess_specs.values()):
        _connect_handlers_to_scope_end(spec, workflow.subprocess_specs)
        for task_spec in spec.task_specs.values():
            definition = getattr(task_spec, "event_definition", None)
            if isinstance(definition, ErrorEventDefinition | EscalationEventDefinition):
                definition.throw = MethodType(_throw_to_nearest_catcher, definition)
            # Until a catcher runs, Spiff keeps the payload in its internal_data
            # under the error's name, which must not be the details' key. Errors
            # match by code, so the catcher's name is free to change.
            if (
                isinstance(definition, ErrorEventDefinition)
                and isinstance(task_spec, CatchingEvent)
                and definition.name == ERROR_DETAILS_KEY
            ):
                definition.name = _PENDING_PAYLOAD_KEY


def _connect_handlers_to_scope_end(spec: Any, subprocess_specs: Any) -> None:
    """Give each error or escalation event subprocess of ``spec`` a path to its end.

    A triggered handler needs that path so its scope completes after it. The
    wiring is set the same way on every build and restore, never when an event
    is thrown, so every instance sees the same spec. The scope's start is not
    connected to the handler: Spiff would then start the handler every time the
    scope starts again, for example in a loop.
    """
    for name in getattr(spec.start, "trigger_specs", []):
        handler_spec = subprocess_specs.get(name)
        if handler_spec is None or not _starts_on(
            handler_spec, ErrorEventDefinition | EscalationEventDefinition
        ):
            continue
        task_spec = spec.task_specs[name]
        if spec.end not in task_spec.outputs:
            task_spec.connect(spec.end)


def _starts_on(handler_spec: Any, definition_types: Any) -> bool:
    return any(
        isinstance(start.event_definition, definition_types)
        for start in handler_spec.bpmn_start_events
    )


def _throw_to_nearest_catcher(definition: Any, thrower: Any) -> None:
    """Hand an error or escalation event to the nearest matching catcher.

    An escalation nothing catches is dropped and the flow goes on. An error end
    event nothing catches fails its task, which puts the instance into error.
    """
    is_error = isinstance(definition, ErrorEventDefinition)
    expression = getattr(definition, "expression", None)
    payload: Any = None
    if expression:
        payload = thrower.workflow.script_engine.evaluate(thrower, expression)
    elif is_error:
        payload = {"code": definition.code, "message": definition.name}
    catchers = _catch_in_nearest_scope(BpmnEvent(definition, payload=payload), thrower)
    if not is_error:
        return
    if catchers:
        record_error_details(
            thrower, *catchers, code=definition.code, message=definition.name
        )
        return
    message = (
        f"Error {definition.code or definition.name!r} was not caught by a boundary "
        "event or an event subprocess"
    )
    record_error_details(thrower, code=definition.code, message=message)
    thrower.error()
    raise WorkflowTaskException(message, task=thrower)


def throw_error_from_task_code(
    failed: Any,
    *,
    code: str | None,
    message: str | None,
    response_body: str | None = None,
) -> bool:
    """Hand an error raised by ``failed``'s code to the nearest matching catcher.

    Returns False, with the task still in ERROR, when nothing catches it.
    """
    # Spiff marked the task ERROR. Put it back to running so its catcher cancels
    # it, as it would any activity it interrupts.
    failed._set_state(TaskState.STARTED)
    # Spiff matches definitions of the same class only, so use the parser's.
    event = BpmnEvent(
        ParsedErrorEventDefinition(code, code=code),
        payload={"code": code, "message": message},
    )
    catchers = _catch_in_nearest_scope(event, failed)
    if not catchers:
        failed._set_state(TaskState.ERROR)
        return False
    record_error_details(
        failed, *catchers, code=code, message=message, response_body=response_body
    )
    return True


def record_error_details(
    failed: Any,
    *catchers: Any,
    code: str | None,
    message: str | None,
    response_body: str | None = None,
) -> None:
    """Keep what went wrong in ``failed`` on it and on the tasks that caught it."""
    spec = failed.task_spec
    details = {
        "code": code,
        "message": message,
        "time": datetime.now(UTC).isoformat(),
        "task_guid": str(failed.id),
        "task_id": getattr(spec, "bpmn_id", None) or spec.name,
        "task_name": getattr(spec, "bpmn_name", None),
    }
    if response_body is not None:
        details["response_body"] = response_body[:MAX_RESPONSE_BODY_LENGTH]
    for task in (failed, *catchers):
        task.internal_data[ERROR_DETAILS_KEY] = dict(details)


def clear_own_error_details(task: Any) -> None:
    """Forget ``task``'s own failure before it runs again; keep one it caught."""
    details = task.internal_data.get(ERROR_DETAILS_KEY)
    # Any other event with this name keeps its own payload here until it runs.
    if isinstance(details, dict) and details.get("task_guid") == str(task.id):
        del task.internal_data[ERROR_DETAILS_KEY]


def _catch_in_nearest_scope(event: BpmnEvent, thrower: Any) -> list[Any]:
    """Deliver ``event`` to the nearest matching catcher; return its tasks.

    The walk goes up from the thrower. Boundary events on each activity it runs
    inside come first (a multi-instance activity runs its iterations inside it),
    then the event subprocesses of its scope, then the same again from the
    activity that hosts the scope. The first match handles the event. A boundary
    event on a parallel sibling is never on that path.
    """
    entered_from = task = thrower
    while True:
        if caught := _catch_on_boundary(task, event):
            return caught
        if task.parent is not None:
            task = task.parent
            continue
        scope = task.workflow
        if not _is_running_handler(scope, entered_from, event) and (
            caught := _start_matching_event_subprocess(scope, event, thrower)
        ):
            return caught
        host_id = getattr(scope, "parent_task_id", None)
        if host_id is None:
            return []
        entered_from = task = scope.top_workflow.get_task_from_id(host_id)


def _is_running_handler(scope: Any, task: Any, event: BpmnEvent) -> bool:
    """True when ``task`` is a handler of ``scope`` that must throw outward.

    An error or escalation handler that throws again would otherwise start
    itself, or a sibling that starts it, without end. An escalation handler may
    still raise an error for its scope's error handler.
    """
    if task.task_spec.name not in getattr(scope.spec.start, "trigger_specs", []):
        return False
    handled = (
        ErrorEventDefinition
        if isinstance(event.event_definition, ErrorEventDefinition)
        else ErrorEventDefinition | EscalationEventDefinition
    )
    return _starts_on(scope.top_workflow.subprocess_specs[task.task_spec.name], handled)


def _catch_on_boundary(host: Any, event: BpmnEvent) -> list[Any]:
    """Catch ``event`` on a waiting boundary event attached to ``host``."""
    # Spiff puts an activity and its boundary events under one split task. A
    # boundary event is not the activity: its path runs outside it.
    if host.parent is None or isinstance(host.task_spec, BoundaryEvent):
        return []
    for task in host.parent.children:
        if (
            task is not host
            and isinstance(task.task_spec, BoundaryEvent)
            and task.state == TaskState.WAITING
            and task.task_spec.catches(task, event)
        ):
            _deliver(task, event)
            # BPMN 2.0: an error always interrupts the activity.
            if (
                isinstance(event.event_definition, ErrorEventDefinition)
                or task.task_spec.cancel_activity
            ):
                _interrupt([host])
            return [task]
    return []


def _start_matching_event_subprocess(
    scope: Any, event: BpmnEvent, thrower: Any
) -> list[Any]:
    """Start the first event subprocess of ``scope`` whose start event matches.

    Returns the handler's task and its started event, or nothing.

    Mirrors Spiff's ``BpmnStartTask.trigger_wf``, but the spec is not rewired,
    the handler starts from the thrower's data rather than the scope root's data
    from when the scope began, continues to the scope's end, and an interrupting
    handler cancels the rest of the scope.
    """
    top = scope.top_workflow
    start = scope.spec.start
    for name in getattr(start, "trigger_specs", []):
        matching = [
            start_event
            for start_event in top.subprocess_specs[name].bpmn_start_events
            if start_event.event_definition == event.event_definition
        ]
        if not matching:
            continue
        task_spec = scope.spec.task_specs[name]
        handler = scope.task_tree._add_child(task_spec, TaskState.FUTURE)
        handler.triggered = True
        task_spec._update(handler)
        # Spiff starts the subprocess without predicting the handler's path to
        # the scope's end, so it would finish without completing the scope.
        task_spec._predict(handler, mask=TaskState.NOT_FINISHED_MASK)
        thrower_data = deepcopy(thrower.data)
        handler.data = DeepMerge.merge(handler.data, deepcopy(thrower_data))
        subprocess = top.subprocesses[handler.id]
        for task in subprocess.get_tasks():
            task.data = DeepMerge.merge(task.data, deepcopy(thrower_data))
        # BPMN 2.0: an error always interrupts its scope.
        if isinstance(event.event_definition, ErrorEventDefinition) or matching[
            0
        ].extensions.get(_INTERRUPTING_EXTENSION, True):
            siblings = handler.parent.children
            _interrupt([sibling for sibling in siblings if sibling is not handler])
        started = [
            task
            for task in list(top.event_manager.tasks.values())
            if task.workflow is subprocess and task.task_spec.catches(task, event)
        ]
        for task in started:
            _deliver(task, event)
        return [handler, *started]
    return []


def _interrupt(tasks: list[Any]) -> None:
    """Cancel ``tasks`` and keep every subprocess task under them cancelled.

    Cancelling a subprocess task ends its subprocess, and Spiff's completion
    callback for that subprocess moves the task back to READY, after which it
    completes. An interrupted activity then showed as completed, so
    the callbacks are disconnected first.
    """
    if not tasks:
        return
    top = tasks[0].workflow.top_workflow
    roots = {task.id for task in tasks}
    for host_id, subprocess in list(top.subprocesses.items()):
        host = top.get_task_from_id(host_id)
        if not host.has_state(TaskState.FINISHED_MASK) and _within(host, roots):
            subprocess.completed_event.disconnect(
                host.task_spec._on_subworkflow_completed
            )
    for task in tasks:
        task.cancel()


def _within(task: Any, roots: set[Any]) -> bool:
    """True when ``task`` is one of ``roots`` or below one, across subprocesses."""
    current = task
    while current is not None:
        if current.id in roots:
            return True
        parent = current.parent
        if parent is None:
            host_id = getattr(current.workflow, "parent_task_id", None)
            parent = (
                current.workflow.top_workflow.get_task_from_id(host_id)
                if host_id is not None
                else None
            )
        current = parent
    return False


def _deliver(task: Any, event: BpmnEvent) -> None:
    task.task_spec.catch(task, event)
    task.task_spec._update(task)
