#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Complex gateways: continue once an activation condition over the branches holds.

SpiffWorkflow 3.2.0 has no complex gateway. As in BPMN 2.0 (section 13.4.5), the
gateway evaluates its condition each time a branch arrives. When the condition
holds, the arrived branches are merged and the process continues once. The other
branches stay active; each is absorbed when it arrives, and the gateway starts a
new activation only after no such branch is left. Absorbing a branch never takes
an outgoing flow.
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Iterator, Mapping
from copy import deepcopy
from typing import Any
from uuid import UUID

from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.parser.task_parsers import ConditionalGatewayParser
from SpiffWorkflow.bpmn.serializer.default.task_spec import (
    ConditionalGatewayConverter,
)
from SpiffWorkflow.bpmn.specs.defaults import CallActivity, InclusiveGateway
from SpiffWorkflow.util.deep_merge import DeepMerge
from SpiffWorkflow.util.task import TaskState

from m8flow_core.errors import ValidationError
from m8flow_core.services.collaborations import _local_ref, _parse_xml
from m8flow_core.services.value_version_runtime import _replace, _settle

_BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
# Set on each arrived branch: the ID of the gateway task that used it.
_ACTIVATION = "m8f_complex_gateway_activation"
_OPEN = (
    TaskState.FUTURE
    | TaskState.WAITING
    | TaskState.READY
    | TaskState.STARTED
    | TaskState.ERROR
)
_MISSING = object()


def validate_complex_gateway_source(source: bytes) -> None:
    """Require a usable activation condition where a complex gateway joins."""
    if b"complexGateway" not in source:
        return
    root = _parse_xml(source)
    namespace = root.get("targetNamespace")
    for gateway in root.iter(_BPMN + "complexGateway"):
        gateway_id = gateway.get("id")
        condition = _condition_text(gateway)
        if condition is None:
            incoming = sum(
                _local_ref(flow, "targetRef", namespace) == gateway_id
                for flow in gateway.getparent().findall(_BPMN + "sequenceFlow")
            )
            if incoming > 1:
                raise ValidationError(
                    f"Complex gateway {gateway_id!r} joins {incoming} sequence flows "
                    "and requires an activationCondition"
                )
            continue
        try:
            ast.parse(condition, mode="eval")
        except (SyntaxError, ValueError) as exc:
            raise ValidationError(
                f"Complex gateway {gateway_id!r} has an invalid activationCondition: "
                f"{condition!r}"
            ) from exc


def _condition_text(gateway: Any) -> str | None:
    text = gateway.findtext(_BPMN + "activationCondition")
    return (text or "").strip() or None


class ComplexGateway(InclusiveGateway):
    def __init__(
        self,
        wf_spec: Any,
        name: str,
        activation_condition: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(wf_spec, name, **kwargs)
        self.activation_condition = activation_condition

    def _update_hook(self, my_task: Any) -> bool:
        if my_task.internal_data.get(_ACTIVATION) == str(my_task.id):
            return True
        my_task._inherit_data()
        activation = self._open_activation(my_task)
        if activation is not None:
            if self._flow(my_task) in self._used_flows(
                activation
            ) or my_task.is_descendant_of(activation):
                # This branch belongs to the next activation.
                my_task._set_state(TaskState.WAITING)
                return False
            my_task.internal_data[_ACTIVATION] = str(activation.id)
            _carry_changes_forward(my_task, activation)
            _discard(my_task)
            return False
        try:
            ready = self._activate(my_task)
        except WorkflowTaskException:
            # Running the task reports the problem like any other failed task.
            return True
        if not ready:
            my_task._set_state(TaskState.WAITING)
        return ready

    def _run_hook(self, my_task: Any) -> bool:
        if my_task.internal_data.get(_ACTIVATION) != str(my_task.id):
            # The update, or a retry, could not decide.
            if not self._activate(my_task):
                raise WorkflowTaskException(
                    f"Complex gateway {self.name!r} is not activated yet", task=my_task
                )
        matches, defaults = self._get_matching_outputs(my_task)
        if not matches and not defaults:
            raise WorkflowTaskException(
                f"No conditions satisfied on complex gateway {self.name!r}",
                task=my_task,
            )
        my_task._sync_children(matches or defaults, TaskState.FUTURE)
        for child in my_task.children:
            child.task_spec._predict(
                child, mask=TaskState.FUTURE | TaskState.PREDICTED_MASK
            )
        return True

    def retry(
        self,
        my_task: Any,
        unapplied: Callable[[Mapping[str, Any]], Mapping[str, Any]],
    ) -> None:
        """Decide again for a failed gateway, with the values corrected since."""
        if not my_task.has_state(TaskState.ERROR):
            return  # another failed branch was retried first and used this one
        if my_task.internal_data.get(_ACTIVATION) == str(my_task.id):
            # The condition held, but no outgoing flow could be taken.
            my_task.data.update(unapplied(my_task.data))
            my_task._set_state(TaskState.READY)
            return
        # The gateway takes its data from the arrived branches, not from itself.
        branch = my_task.parent.data
        branch.update(unapplied(branch))
        try:
            ready = self._activate(my_task)
        except WorkflowTaskException:
            arrived = {
                self._flow(task)
                for task in self._arrived(my_task.workflow)
                if self._used_by(task) is None
            }
            if self._can_receive(my_task, arrived):
                return  # the next branch to arrive decides again
            ready = True  # running the task reports the problem again
        my_task._set_state(TaskState.READY if ready else TaskState.WAITING)

    def _activate(self, my_task: Any) -> bool:
        """Use the arrived branches if the condition holds for them."""
        branches: dict[tuple[str, int], Any] = {}
        for task in self._arrived(my_task.workflow):
            if self._used_by(task) is None:
                branches.setdefault(self._flow(task), task)
        if my_task not in branches.values():
            return False  # a second arrival on one flow waits for the next round
        members = [task for task in branches.values() if task is not my_task]
        members.append(my_task)
        sources = [task.parent.data for task in members]
        merged: dict[str, Any] = {}
        for data in sources:
            DeepMerge.merge(merged, deepcopy(data))
        _replace(merged, _settle(sources, my_task.workflow.top_workflow.data))
        my_task.data = merged
        if not self._condition_holds(my_task, len(members)):
            if self._can_receive(my_task, set(branches)):
                return False
            raise WorkflowTaskException(
                f"The activation condition of complex gateway {self.name!r} is false "
                "and no branch is left that could change it",
                task=my_task,
            )
        for task in members:
            task.internal_data[_ACTIVATION] = str(my_task.id)
            if task is not my_task:
                _discard(task)
        return True

    def _condition_holds(self, my_task: Any, count: int) -> bool:
        if self.activation_condition is None:
            return True
        # The count wins over process data of the same name, and is not stored.
        shadowed = my_task.data.pop("activationCount", _MISSING)
        try:
            return bool(
                my_task.workflow.script_engine.evaluate(
                    my_task,
                    self.activation_condition,
                    external_context={"activationCount": count},
                )
            )
        finally:
            if shadowed is not _MISSING:
                my_task.data["activationCount"] = shadowed

    def _arrived(self, workflow: Any) -> list[Any]:
        return sorted(
            (
                task
                for task in workflow.tasks.values()
                if task.task_spec is self and task.parent.state == TaskState.COMPLETED
            ),
            key=lambda task: task.parent.last_state_change,
        )

    def _flow(self, task: Any) -> tuple[str, int]:
        """The incoming sequence flow; two flows can come from one element."""
        siblings = [child for child in task.parent.children if child.task_spec is self]
        return task.parent.task_spec.name, siblings.index(task)

    def _used_by(self, task: Any) -> Any:
        used_by = task.internal_data.get(_ACTIVATION)
        if used_by is None:
            return None
        # A reset can remove the task that used this branch.
        return task.workflow.tasks.get(UUID(used_by))

    def _used_flows(self, activation: Any) -> set[tuple[str, int]]:
        return {
            self._flow(task)
            for task in self._arrived(activation.workflow)
            if self._used_by(task) is activation
        }

    def _open_activation(self, my_task: Any) -> Any:
        """The latest activation, while one of its other branches can still arrive."""
        activations = [
            task
            for task in self._arrived(my_task.workflow)
            if self._used_by(task) is task
        ]
        if not activations:
            return None
        latest = max(activations, key=lambda task: task.last_state_change)
        used = self._used_flows(latest)
        late = self._flow(my_task) not in used and not my_task.is_descendant_of(latest)
        return (
            latest if late or self._can_receive(my_task, used, after=latest) else None
        )

    def _can_receive(
        self, my_task: Any, arrived: set[tuple[str, int]], after: Any = None
    ) -> bool:
        """Whether a branch that has not arrived can still reach this gateway.

        Work after ``after``, the open activation, belongs to the next one.
        """
        missing = {spec.name for spec in self.inputs} - {name for name, _ in arrived}
        reachable: dict[str, bool] = {}
        return any(
            self._reaches(task.task_spec, missing, reachable)
            for task in my_task.workflow.tasks.values()
            if task.task_spec is not self
            and task.has_state(_OPEN)
            and (after is None or not task.is_descendant_of(after))
        )

    def _reaches(self, start: Any, names: set[str], known: dict[str, bool]) -> bool:
        if start.name not in known:
            seen, queue = {start.name}, [start]
            while queue:
                for spec in queue.pop().outputs:
                    if spec is not self and spec.name not in seen:
                        seen.add(spec.name)
                        queue.append(spec)
            known[start.name] = not names.isdisjoint(seen)
        return known[start.name]


def _discard(task: Any) -> None:
    task._set_state(TaskState.CANCELLED)
    task._drop_children()


def _carry_changes_forward(late: Any, activation: Any) -> None:
    """Give the continued path what a late branch changed.

    The path started from data without those changes and would otherwise write the
    old values back when it ends. A value the path itself changed stays.
    """
    ancestors = set()
    task = activation
    while task is not None:
        ancestors.add(task.id)
        task = task.parent
    base = late.parent
    while base is not None and base.id not in ancestors:
        base = base.parent
    before = base.data if base is not None else {}
    changes = {
        key: value
        for key, value in late.parent.data.items()
        if before.get(key, _MISSING) != value
    }
    if not changes:
        return
    for target in _continuing(activation):
        for key, value in changes.items():
            if target.data.get(key, _MISSING) == before.get(key, _MISSING):
                target.data[key] = deepcopy(value)


def _continuing(task: Any) -> Iterator[Any]:
    """The open tasks below ``task``, and the tasks they will take data from."""
    subprocess = task.workflow.top_workflow.subprocesses.get(task.id)
    if (
        subprocess is not None
        and task.has_state(_OPEN)
        and not isinstance(task.task_spec, CallActivity)
    ):
        yield from _continuing(subprocess.task_tree)
    if task.has_state(_OPEN) or any(child.has_state(_OPEN) for child in task.children):
        yield task
    for child in task.children:
        yield from _continuing(child)


class ComplexGatewayParser(ConditionalGatewayParser):
    def create_task(self) -> ComplexGateway:
        return ComplexGateway(
            self.spec,
            self.bpmn_id,
            activation_condition=_condition_text(self.node),
            **{**self.bpmn_attributes, "description": "Complex Gateway"},
        )

    def connect_outgoing(
        self, outgoing_task: Any, sequence_flow_node: Any, is_default: bool
    ) -> None:
        if is_default or self.parse_condition(sequence_flow_node) is not None:
            super().connect_outgoing(outgoing_task, sequence_flow_node, is_default)
        else:
            # An unconditional flow is always taken, next to any conditional ones.
            self.task.connect_outgoing_if("True", outgoing_task)


class _ComplexGatewayConverter(ConditionalGatewayConverter):
    def to_dict(self, spec: ComplexGateway) -> dict[str, Any]:
        return {
            **super().to_dict(spec),
            "activation_condition": spec.activation_condition,
        }


def configure_complex_gateway_serializer(registry: Any) -> None:
    _ComplexGatewayConverter(ComplexGateway, registry)
