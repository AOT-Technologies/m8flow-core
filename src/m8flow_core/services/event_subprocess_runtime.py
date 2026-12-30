#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Timer, conditional, Multiple and Parallel Multiple event subprocess starts.

Spiff starts a timer event subprocess together with its scope and parks the
start event as a waiting task, but it ignores ``isInterrupting``, hands the
handler the data its scope had when it began, and the parked handler keeps the
scope from ever completing. Conditional, Multiple and Parallel Multiple starts
it only lists as triggers, which nothing ever throws.

Core arms all of them the timer way ("armed handlers"): the handler is created
with its scope and its start event waits like any catch. Timers then use the
intermediate timer scheduler, signals reach the waiting task through its
subscription, conditions are evaluated here after every run, and a Parallel
Multiple start keeps what it has seen in its task, so all of it is part of the
stored workflow. When a start fires, the handler gets the scope's current data
and an interrupting one cancels the rest of its scope; a non-interrupting one
is armed again for the next trigger. Once the scope's own flow has finished, no
new handler may start (BPMN 2.0 section 13.4.4), so handlers still waiting are
withdrawn and the scope can complete.

Instance-local adapters: no Spiff classes are patched globally.
"""

from __future__ import annotations

from copy import deepcopy
from types import MethodType
from typing import Any

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.specs.event_definitions.base import EventDefinition
from SpiffWorkflow.bpmn.specs.event_definitions.conditional import (
    ConditionalEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.item_aware_event import (
    SignalEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.multiple import (
    MultipleEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.timer import TimerEventDefinition
from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.util.task import TaskState

from m8flow_core.models.process_instance_metadata import APPLIED_METADATA_PREFIX
from m8flow_core.services.error_escalation_runtime import (
    _INTERRUPTING_EXTENSION,
    _interrupt,
)
from m8flow_core.services.event_gateway_runtime import timer_event_definition
from m8flow_core.services.value_version_runtime import merge_data

_CONDITION_STATE = "m8f_condition_true"
_TIMER_SPENT = "m8f_timer_spent"
_LIVE = TaskState.READY | TaskState.WAITING | TaskState.STARTED | TaskState.ERROR


def _armable(definition: Any) -> bool:
    """A conditional start, or a Multiple of signals, one timer and one condition."""
    if isinstance(definition, ConditionalEventDefinition):
        return True
    if not isinstance(definition, MultipleEventDefinition):
        return False
    children = definition.event_definitions
    return (
        all(
            isinstance(
                child,
                SignalEventDefinition
                | TimerEventDefinition
                | ConditionalEventDefinition,
            )
            for child in children
        )
        and sum(isinstance(child, TimerEventDefinition) for child in children) <= 1
        and sum(isinstance(child, ConditionalEventDefinition) for child in children)
        <= 1
    )


def arm_event_subprocesses(spec: Any, subprocess_specs: Any) -> None:
    """Create conditional and Multiple event subprocesses with their scope.

    Called once at parse time, before the workflow is built; the wiring is part
    of the stored spec, so restored instances keep it.
    """
    for parent in (spec, *subprocess_specs.values()):
        start = parent.start
        for name in list(getattr(start, "trigger_specs", [])):
            handler_spec = subprocess_specs.get(name)
            if handler_spec is None or not all(
                _armable(event.event_definition)
                for event in handler_spec.bpmn_start_events
            ):
                continue
            start.trigger_specs.remove(name)
            task_spec = parent.task_specs[name]
            start.connect(task_spec)
            task_spec.connect(parent.end)


def install_event_subprocess_handlers(workflow: Any) -> None:
    """Hook each armed handler start of ``workflow``; run on build and restore."""
    for spec in workflow.subprocess_specs.values():
        for start in spec.bpmn_start_events:
            if not _is_armed_start(start):
                continue
            start._on_ready_hook = MethodType(_on_handler_start, start)
            definition = start.event_definition
            if isinstance(definition, MultipleEventDefinition):
                definition.has_fired = MethodType(_multiple_has_fired, definition)
                children = definition.event_definitions
            else:
                children = [definition]
            for child in children:
                if isinstance(child, ConditionalEventDefinition):
                    # Only ``advance_event_subprocesses`` decides, from the scope's
                    # current data; the start task's own data is stale.
                    child.has_fired = MethodType(EventDefinition.has_fired, child)


def _is_armed_start(start: Any) -> bool:
    if _INTERRUPTING_EXTENSION not in getattr(start, "extensions", {}):
        return False
    definition = start.event_definition
    return isinstance(definition, TimerEventDefinition) or _armable(definition)


def _handler_host(task: Any) -> Any:
    """The event subprocess task in the parent scope that hosts ``task``."""
    host_id = getattr(task.workflow, "parent_task_id", None)
    return task.workflow.top_workflow.get_task_from_id(host_id) if host_id else None


def _is_handler_host(task: Any) -> bool:
    """True for the task that runs an event subprocess (its spec class varies)."""
    handler_spec = task.workflow.top_workflow.subprocess_specs.get(
        getattr(task.task_spec, "spec", None)
    )
    return handler_spec is not None and any(
        _INTERRUPTING_EXTENSION in getattr(start, "extensions", {})
        for start in handler_spec.bpmn_start_events
    )


def _scope_tasks(scope: Any, state: int) -> list[Any]:
    return [
        task
        for task in scope.get_tasks(state=state)
        if task.workflow is scope and not _is_handler_host(task)
    ]


def _current_data(scope: Any) -> dict[str, Any]:
    """The scope's data now: its latest step, its live tokens, then process data.

    Submitted form values are process data (the top workflow's ``data``), so
    that layer wins; a handler must not see an older value from a token. A value
    the token already received stays as the token's later steps left it.
    """
    done = _scope_tasks(scope, TaskState.COMPLETED)
    latest = max(done, key=lambda task: task.last_state_change, default=None)
    process = scope.top_workflow.data
    current: dict[str, Any] = {}
    for data in [
        *([latest.data] if latest is not None else []),
        *(task.data for task in _scope_tasks(scope, _LIVE)),
    ]:
        merge_data(current, deepcopy(data), process)
    newer = {}
    for key, value in process.items():
        marker = f"{APPLIED_METADATA_PREFIX}{key}"
        if marker not in process or current.get(marker) != process[marker]:
            newer[key] = deepcopy(value)
    return merge_data(current, newer, process)


def _timer_spent(task: Any) -> bool:
    host = _handler_host(task)
    return bool(
        task.internal_data.get(_TIMER_SPENT)
        or (host is not None and host.internal_data.get(_TIMER_SPENT))
    )


def _multiple_has_fired(definition: Any, my_task: Any) -> bool:
    """Spiff's check, without a timer this handler already used."""
    if not _timer_spent(my_task):
        return bool(MultipleEventDefinition.has_fired(definition, my_task))
    seen = my_task.internal_data.get("seen_events", [])
    if definition.parallel:
        return False  # its timer can never fire again
    return len(seen) > 0


def pending_timer(task: Any) -> TimerEventDefinition | None:
    """The timer a waiting task still waits for, if any."""
    definition = getattr(task.task_spec, "event_definition", None)
    if isinstance(definition, TimerEventDefinition):
        return definition
    if isinstance(task.task_spec, EventBasedGateway):
        # A gateway has its own timer activation, even inside a handler whose
        # start timer has already fired. Preserve gateway timer validation too.
        return timer_event_definition(task)
    if not isinstance(definition, MultipleEventDefinition) or _timer_spent(task):
        return None
    seen = [
        event.event_definition for event in task.internal_data.get("seen_events", [])
    ]
    return next(
        (
            child
            for child in definition.event_definitions
            if isinstance(child, TimerEventDefinition) and child not in seen
        ),
        None,
    )


def _on_handler_start(start_spec: Any, my_task: Any) -> None:
    """The armed start fired: give it the scope's data, then interrupt or re-arm."""
    type(start_spec)._on_ready_hook(start_spec, my_task)
    host = _handler_host(my_task)
    if host is None:
        return
    scope = host.workflow
    current = _current_data(scope)
    for task in my_task.workflow.get_tasks():
        merge_data(task.data, deepcopy(current), scope.top_workflow.data)
    if start_spec.extensions.get(_INTERRUPTING_EXTENSION, True):
        _interrupt([sibling for sibling in host.parent.children if sibling is not host])
        if not scope.get_tasks(
            spec_name=scope.spec.end.name, state=TaskState.NOT_FINISHED_MASK
        ):
            host.task_spec._predict(host, mask=TaskState.NOT_FINISHED_MASK)
    else:
        _rearm(host, my_task)


def _rearm(host: Any, fired: Any) -> None:
    """Arm a fresh copy of a non-interrupting handler for its next trigger.

    A timer belongs to the scope, not to one handler: the copy keeps the timer's
    original due time, and once the timer has fired no copy waits for it again.
    """
    definition = fired.task_spec.event_definition
    if isinstance(definition, TimerEventDefinition):
        return  # a timer handler fires once per scope, as before
    timer = next(
        (
            child
            for child in getattr(definition, "event_definitions", [])
            if isinstance(child, TimerEventDefinition)
        ),
        None,
    )
    seen = [
        event.event_definition for event in fired.internal_data.get("seen_events", [])
    ]
    timer_spent = timer is not None and (timer in seen or _timer_spent(fired))
    if timer_spent and definition.parallel:
        return  # every trigger is required and the timer cannot recur
    copy = host.parent._add_child(host.task_spec, TaskState.FUTURE)
    if timer_spent:
        copy.internal_data[_TIMER_SPENT] = True
    copy.task_spec._update(copy)
    copy.task_spec._predict(copy, mask=TaskState.NOT_FINISHED_MASK)
    subprocess = copy.workflow.top_workflow.subprocesses.get(copy.id)
    for task in subprocess.get_tasks(state=TaskState.WAITING) if subprocess else []:
        if task.task_spec.name != fired.task_spec.name:
            continue
        task.internal_data[_CONDITION_STATE] = fired.internal_data.get(
            _CONDITION_STATE, False
        )
        if timer_spent:
            task.internal_data[_TIMER_SPENT] = True
        elif timer is not None and "event_value" in fired.internal_data:
            task.internal_data["event_value"] = fired.internal_data["event_value"]


def _waiting_armed_starts(workflow: Any) -> list[Any]:
    return [
        task
        for task in list(workflow.event_manager.tasks.values())
        if task.state == TaskState.WAITING
        and _is_armed_start(task.task_spec)
        and _handler_host(task) is not None
    ]


def _condition(definition: Any) -> ConditionalEventDefinition | None:
    if isinstance(definition, ConditionalEventDefinition):
        return definition
    return next(
        (
            child
            for child in getattr(definition, "event_definitions", [])
            if isinstance(child, ConditionalEventDefinition)
        ),
        None,
    )


def _evaluate(
    start: Any, scope: Any, condition: ConditionalEventDefinition
) -> dict[str, Any] | None:
    """The scope's current data when ``condition`` holds in it, else None.

    An unset variable means "not yet". Any other failure is raised on ``start``
    so the instance errors instead of waiting forever.
    """
    current = _current_data(scope)
    data = deepcopy(current)
    business_key = getattr(scope.script_engine, "business_key", None)
    if business_key is not None:
        data["business_key"] = business_key
    try:
        holds = scope.script_engine.environment.evaluate(condition.expression, data)
    except NameError:
        return None
    except Exception as exc:
        raise WorkflowTaskException(
            f"Error evaluating condition {condition.expression!r}: {exc}",
            task=start,
            exception=exc,
        ) from exc
    return current if holds else None


def _scope_is_completing(scope: Any) -> bool:
    """True once the scope's own flow has no token left outside its handlers."""
    return all(
        task.task_spec.name == scope.spec.end.name
        for task in _scope_tasks(scope, _LIVE)
    )


def advance_event_subprocesses(workflow: Any) -> bool:
    """Withdraw handlers of completing scopes, then fire newly true conditions.

    Returns True when anything changed, so the caller runs the workflow again.
    """
    changed = False
    for start in _waiting_armed_starts(workflow):
        host = _handler_host(start)
        if (
            start.state != TaskState.WAITING
            or host.state != TaskState.STARTED
            or not _scope_is_completing(host.workflow)
        ):
            continue
        _interrupt([host])
        for end in host.workflow.get_tasks(
            spec_name=host.workflow.spec.end.name, state=TaskState.WAITING
        ):
            end.task_spec._update(end)
        changed = True
    for start in _waiting_armed_starts(workflow):
        condition = _condition(start.task_spec.event_definition)
        host = _handler_host(start)
        if (
            condition is None
            or start.state != TaskState.WAITING
            or host.state != TaskState.STARTED
        ):
            continue
        data = _evaluate(start, host.workflow, condition)
        was_true = start.internal_data.get(_CONDITION_STATE, False)
        start.internal_data[_CONDITION_STATE] = data is not None
        if data is None or was_true:
            continue
        merge_data(start.data, deepcopy(data), host.workflow.top_workflow.data)
        start.task_spec.catch(start, BpmnEvent(condition))
        start.task_spec._update(start)
        changed = True
    return changed
