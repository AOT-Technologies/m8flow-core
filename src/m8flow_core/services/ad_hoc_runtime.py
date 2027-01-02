#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Ad-hoc subprocesses: activities without a fixed order, offered together.

SpiffWorkflow 3.2.0 parses them, but its runtime fails as soon as one starts. As
in BPMN 2.0 (section 13.3.5), every activity without an incoming flow starts with
the subprocess, and the completion condition is evaluated each time an activity
completes, not before. When it holds, the open activities are cancelled, unless
``cancelRemainingInstances`` is false. Without a condition, or if it never holds,
the subprocess ends when nothing is left to do.

The activities have no flow between them to carry data, so they share it: what
one changes reaches the others, and the condition. The data of the subprocess's
start task holds the shared values.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator, Mapping
from copy import deepcopy
from typing import Any

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.parser.ProcessParser import AdHocParser
from SpiffWorkflow.bpmn.parser.task_parsers import SubprocessParser
from SpiffWorkflow.bpmn.serializer.default.process_spec import (
    BpmnProcessSpecConverter,
)
from SpiffWorkflow.bpmn.specs import AdHocSubprocessSpec
from SpiffWorkflow.bpmn.specs.control import (
    BoundaryEventJoin,
    BoundaryEventSplit,
    BpmnStartTask,
    SimpleBpmnTask,
    _EndJoin,
)
from SpiffWorkflow.bpmn.specs.defaults import AdHocSubprocess
from SpiffWorkflow.bpmn.specs.mixins import AdHocSubprocessMixin
from SpiffWorkflow.bpmn.specs.mixins.multiinstance_task import LoopTask
from SpiffWorkflow.bpmn.specs.mixins.unstructured_join import UnstructuredJoin
from SpiffWorkflow.specs.MultiChoice import MultiChoice
from SpiffWorkflow.spiff.parser.process import SpiffProcessParser
from SpiffWorkflow.spiff.parser.task_spec import SpiffTaskParser
from SpiffWorkflow.spiff.serializer.task_spec import SubWorkflowTaskConverter
from SpiffWorkflow.spiff.specs.defaults import CallActivity
from SpiffWorkflow.spiff.specs.spiff_task import SpiffBpmnTask
from SpiffWorkflow.util.task import TaskState

from m8flow_core.errors import ValidationError
from m8flow_core.services.collaborations import _parse_xml

_BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
_ACTIVITIES = {
    _BPMN + name
    for name in (
        "task",
        "userTask",
        "manualTask",
        "scriptTask",
        "serviceTask",
        "businessRuleTask",
        "sendTask",
        "receiveTask",
        "callActivity",
        "subProcess",
        "transaction",
        "adHocSubProcess",
    )
}
# Steps that only route: they change no data and complete no activity.
_ROUTING = (MultiChoice, UnstructuredJoin, BoundaryEventSplit, BoundaryEventJoin)
_STARTED_WORK = TaskState.WAITING | TaskState.READY | TaskState.STARTED
_MISSING = object()


def validate_ad_hoc_bpmn(source_bpmn_xml: str | bytes) -> None:
    """Refuse ad-hoc subprocess forms that core does not run.

    Raises ``ValidationError`` naming the subprocess: sequential ordering, no
    activity, start or end events, an event subprocess or a compensation handler
    directly inside, or a completion condition that is not a Python expression.
    """
    source = (
        source_bpmn_xml.encode("utf-8")
        if isinstance(source_bpmn_xml, str)
        else source_bpmn_xml
    )
    for node in _parse_xml(source).iter(_BPMN + "adHocSubProcess"):
        problem = _problem(node)
        if problem is not None:
            raise ValidationError(f"Ad-hoc subprocess {node.get('id')!r} {problem}")


def _problem(node: Any) -> str | None:
    ordering = node.get("ordering", "Parallel").strip()
    if ordering.lower() != "parallel":
        return f"must offer its activities in parallel (ordering={ordering!r})"
    if any(child.tag in {_BPMN + "startEvent", _BPMN + "endEvent"} for child in node):
        return "must not contain start or end events"
    if any(
        child.tag == _BPMN + "subProcess" and _is_true(child, "triggeredByEvent")
        for child in node
    ):
        return "must not contain an event subprocess"
    if any(_is_true(child, "isForCompensation") for child in node):
        return "must not contain a compensation handler"
    if not any(child.tag in _ACTIVITIES for child in node):
        return "contains no activity"
    condition = _condition_text(node)
    if condition is not None:
        try:
            ast.parse(_expression(condition), mode="eval")
        except (SyntaxError, ValueError):
            return f"has an invalid completionCondition: {condition!r}"
    return None


def _is_true(node: Any, attribute: str) -> bool:
    return node.get(attribute, "").strip() in {"true", "1"}


def _condition_text(node: Any) -> str | None:
    return (node.findtext(_BPMN + "completionCondition") or "").strip() or None


def _expression(condition: str) -> str:
    """In parentheses a condition can span lines, as text areas allow."""
    return f"({condition}\n)"


class RuntimeAdHocSubprocessSpec(AdHocSubprocessSpec):
    """Replaces Spiff's path handling; only its wiring attributes are reused."""

    def create_paths(self) -> None:
        for task_spec in self._steps():
            if not task_spec.inputs:
                self.start.connect(task_spec)
            if not task_spec.outputs:
                task_spec.connect(self.end)
        self.listen()

    def listen(self) -> None:
        """Connect the runtime hooks; the stored spec does not hold them."""
        for task_spec in self._steps():
            task_spec.completed_event.connect(self._on_step_completed)
        self.end.completed_event.connect(self._on_end)

    def _steps(self) -> list[Any]:
        """The modeled elements, without a loop's own iterations."""
        iterations = {
            task_spec.task_spec
            for task_spec in self.task_specs.values()
            if isinstance(task_spec, LoopTask)
        }
        return [
            task_spec
            for name, task_spec in self.task_specs.items()
            if name not in iterations
            and not isinstance(task_spec, (BpmnStartTask, _EndJoin))
            and type(task_spec) is not SimpleBpmnTask
        ]

    def _on_step_completed(self, workflow: Any, task: Any) -> None:
        if isinstance(task.task_spec, _ROUTING):
            # A join merges what its branches held when they ended.
            task.data = deepcopy(workflow.task_tree.data)
            return
        _share(workflow, task)
        if self.cancel_remaining and self._condition_holds(workflow, task):
            self._finish(workflow, task)

    def _on_end(self, workflow: Any, task: Any) -> None:
        task.data = deepcopy(workflow.task_tree.data)

    def _condition_holds(self, workflow: Any, task: Any) -> bool:
        if self.completion_condition is None:
            return False
        data = deepcopy(workflow.task_tree.data)
        business_key = getattr(workflow.script_engine, "business_key", None)
        if business_key is not None:
            data["business_key"] = business_key
        try:
            return bool(
                workflow.script_engine.environment.evaluate(
                    _expression(self.completion_condition),
                    data,
                    external_context={"business_key": None, **workflow.data_objects},
                )
            )
        except NameError:
            return False  # a variable that no activity has set yet
        except Exception as exc:
            raise WorkflowTaskException(
                "Error evaluating the completion condition of ad-hoc subprocess "
                f"{self.name!r} ({self.completion_condition!r}): {exc}",
                task=task,
                exception=exc,
            ) from exc

    def _finish(self, workflow: Any, last: Any) -> None:
        """Cancel the open work and lead ``last`` to the end."""
        open_tasks = workflow.get_tasks(state=_STARTED_WORK, skip_subprocesses=True)
        # Iterations before their loop: cancelling the loop first would remove
        # them, and their work items would not show as cancelled.
        for task in reversed(open_tasks):
            if task.task_spec is not self.end:
                task.cancel()
        last._drop_children()
        end = last._add_child(self.end, TaskState.FUTURE)
        self.end._predict(end, mask=TaskState.NOT_FINISHED_MASK)


def _share(workflow: Any, task: Any) -> None:
    """Give the changes ``task`` made to the shared data and to the open work.

    Open work that changed a value itself keeps its own version, and shares it
    when it completes.
    """
    shared = workflow.task_tree.data
    base = _data_at_start(task, shared)
    changes = {
        key: value
        for key, value in task.data.items()
        if base.get(key, _MISSING) != value
    }
    for target in _open_work(workflow.task_tree):
        if target is task or target is workflow.task_tree:
            continue
        for key, value in changes.items():
            if target.data.get(key, _MISSING) == shared.get(key, _MISSING):
                target.data[key] = deepcopy(value)
    shared.update(deepcopy(changes))
    task.data = deepcopy(shared)


def _data_at_start(task: Any, shared: Mapping[str, Any]) -> Mapping[str, Any]:
    """What to compare ``task`` with to see its changes.

    A called process runs on its own copy and, without mapped outputs, returns
    all of it. Only what differs from the data it received is a change.
    """
    spec = task.task_spec
    called = task.workflow.top_workflow.subprocesses.get(task.id)
    if (
        not isinstance(spec, CallActivity)
        or called is None
        or getattr(spec, "m8f_output_mappings", None) is not None
    ):
        return shared
    io_specification = called.spec.io_specification
    if io_specification is not None and io_specification.data_outputs:
        return shared
    data: Mapping[str, Any] = called.task_tree.data
    return data


def _open_work(task: Any) -> Iterator[Any]:
    """The open tasks below ``task``, and the tasks they take their data from.

    Embedded subprocesses are included; a called process has its own data.
    """
    is_open = task.has_state(TaskState.NOT_FINISHED_MASK)
    nested = task.workflow.top_workflow.subprocesses.get(task.id)
    if is_open and nested is not None and not isinstance(task.task_spec, CallActivity):
        yield from _open_work(nested.task_tree)
    if is_open or any(
        child.has_state(TaskState.NOT_FINISHED_MASK) for child in task.children
    ):
        yield task
    for child in task.children:
        yield from _open_work(child)


class RuntimeAdHocSubprocess(AdHocSubprocessMixin, SpiffBpmnTask):
    """The activity itself, with the pre- and post-scripts other activities have."""


class RuntimeAdHocTaskParser(SpiffTaskParser):
    def create_task(self) -> RuntimeAdHocSubprocess:
        extensions = self.parse_extensions()
        return RuntimeAdHocSubprocess(
            self.spec,
            self.bpmn_id,
            subworkflow_spec=SubprocessParser.get_ad_hoc_spec(self),
            prescript=extensions.get("preScript"),
            postscript=extensions.get("postScript"),
            **self.bpmn_attributes,
        )


class RuntimeAdHocParser(AdHocParser, SpiffProcessParser):
    # Spiff's own one misses the extended elements, such as data objects.
    def create_spec(self) -> RuntimeAdHocSubprocessSpec:
        cancel = self.node.get("cancelRemainingInstances", "true").strip()
        return RuntimeAdHocSubprocessSpec(
            completion_condition=_condition_text(self.node),
            cancel_remaining=cancel not in {"false", "0"},
            name=self.bpmn_id,
            description=self.get_name(),
            filename=self.filename,
        )


class _AdHocSpecConverter(BpmnProcessSpecConverter):
    # Spiff's converter always stores cancel_remaining as true.
    def to_dict(self, spec: RuntimeAdHocSubprocessSpec) -> dict[str, Any]:
        return {
            **super().to_dict(spec),
            "completion_condition": spec.completion_condition,
            "cancel_remaining": spec.cancel_remaining,
        }

    def from_dict(self, dct: dict[str, Any]) -> RuntimeAdHocSubprocessSpec:
        spec: RuntimeAdHocSubprocessSpec = super().from_dict(dct)
        spec.completion_condition = (dct["completion_condition"] or "").strip() or None
        spec.cancel_remaining = dct["cancel_remaining"]
        # Spiff restores the start but leaves ``end`` on the one it replaced.
        spec.end = spec.task_specs[spec.end.name]
        # States stored before this runtime existed: Spiff left such activities,
        # for example loops with a completion condition, unconnected.
        for name in dct.get("conditional_paths", ()):
            spec.start.connect(spec.task_specs[name])
        spec.listen()
        return spec


def configure_ad_hoc_serializer(registry: Any) -> None:
    # Keep the historical wire typenames, while restoring into the runtime classes.
    _AdHocSpecConverter(
        RuntimeAdHocSubprocessSpec, registry, typename=AdHocSubprocessSpec.__name__
    )
    SubWorkflowTaskConverter(
        RuntimeAdHocSubprocess, registry, typename=AdHocSubprocess.__name__
    )
