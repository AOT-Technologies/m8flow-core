#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Merges that keep one version of a submitted value.

Joins, loops and event handlers merge the data of two branches. If the branches
hold different versions of a submitted value, a plain merge mixes two objects or
lists, or brings back the older version when its branch comes last. Here the
newer version replaces the older one before any later step runs.

Runtime classes, like ``multi_instance_runtime``: no Spiff class is patched
globally.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from typing import Any

from SpiffWorkflow.bpmn.serializer.default.task_spec import (
    BpmnTaskSpecConverter,
    ConditionalGatewayConverter,
    ParallelGatewayConverter,
)
from SpiffWorkflow.bpmn.specs.control import _EndJoin
from SpiffWorkflow.bpmn.specs.defaults import InclusiveGateway, ParallelGateway
from SpiffWorkflow.bpmn.specs.mixins.unstructured_join import UnstructuredJoin
from SpiffWorkflow.spiff.serializer.task_spec import StandardLoopTaskConverter
from SpiffWorkflow.spiff.specs.defaults import StandardLoopTask
from SpiffWorkflow.util.deep_merge import DeepMerge
from SpiffWorkflow.util.task import TaskState

from m8flow_core.models.process_instance_metadata import APPLIED_METADATA_PREFIX


def merge_data(
    target: dict[str, Any], source: Mapping[str, Any], process: Mapping[str, Any]
) -> dict[str, Any]:
    """Merge ``source`` into ``target``, keeping the newer version of a value.

    ``process`` is the top workflow's data, which holds the newest versions.
    """
    settled = _settle([target, source], process)
    DeepMerge.merge(target, source)
    _replace(target, settled)
    return target


def _settle(
    sources: Sequence[Mapping[str, Any]], process: Mapping[str, Any]
) -> dict[str, dict[str, Any]]:
    """The newest version, with its marker, of each value the sources disagree on."""
    settled: dict[str, dict[str, Any]] = {}
    markers = dict.fromkeys(
        key
        for data in sources
        for key in data
        if key.startswith(APPLIED_METADATA_PREFIX)
    )
    for marker in markers:
        versions = [data[marker] for data in sources if marker in data]
        if all(version == versions[0] for version in versions):
            continue
        name = marker.removeprefix(APPLIED_METADATA_PREFIX)
        newest = process.get(marker, versions[-1])
        settled[name] = {marker: newest}
        # Prefer a branch that holds the version: a script may have changed it.
        holders = [data for data in sources if data.get(marker) == newest]
        for data in holders or [process]:
            if name in data:
                DeepMerge.merge(settled[name], {name: deepcopy(data[name])})
    return settled


def _replace(data: dict[str, Any], settled: Mapping[str, Mapping[str, Any]]) -> None:
    for name, version in settled.items():
        data.pop(name, None)
        data.update(deepcopy(dict(version)))


class _VersionedJoin(UnstructuredJoin):
    """Listed before the Spiff class in each runtime class below."""

    def _run_hook(self, my_task: Any) -> Any:
        # The finished siblings SpiffWorkflow 3.2.0 merges, in its order.
        siblings = [
            task
            for task in my_task.workflow.tasks.values()
            if task.task_spec == self
            and task.has_state(TaskState.FINISHED_MASK)
            and not my_task.is_descendant_of(task)
        ]
        siblings.sort(key=lambda task: task.last_state_change)
        inputs = [(task.parent, task.parent.data) for task in [*siblings, my_task]]
        settled = _settle(
            [data for _, data in inputs], my_task.workflow.top_workflow.data
        )
        # Spiff reads the inputs itself, and an inclusive gateway then evaluates
        # its conditions, so they agree while it runs.
        for task, data in inputs:
            task.data = dict(data)
            _replace(task.data, settled)
        _replace(my_task.data, settled)
        try:
            return super()._run_hook(my_task)
        finally:
            for task, data in inputs:
                task.data = data


class RuntimeParallelGateway(_VersionedJoin, ParallelGateway):
    pass


class RuntimeInclusiveGateway(_VersionedJoin, InclusiveGateway):
    pass


class RuntimeEndJoin(_VersionedJoin, _EndJoin):
    pass


class RuntimeStandardLoopTask(StandardLoopTask):
    def merge_child(self, workflow: Any, child: Any) -> None:
        # An iteration starts from the loop's data, so its version is the newer.
        data = child.parent.data
        for name in _settle([data, child.data], {}):
            data.pop(name, None)
        super().merge_child(workflow, child)


_RUNTIME_CLASSES: dict[type, tuple[type, type]] = {
    ParallelGateway: (RuntimeParallelGateway, ParallelGatewayConverter),
    InclusiveGateway: (RuntimeInclusiveGateway, ConditionalGatewayConverter),
    _EndJoin: (RuntimeEndJoin, BpmnTaskSpecConverter),
    StandardLoopTask: (RuntimeStandardLoopTask, StandardLoopTaskConverter),
}


def configure_value_version_serializer(registry: Any) -> None:
    # Keep the historical wire typenames, while restoring into the runtime classes.
    for spiff_class, (runtime_class, converter) in _RUNTIME_CLASSES.items():
        converter(runtime_class, registry, typename=spiff_class.__name__)


def adapt_value_version_specs(root_spec: Any, subprocess_specs: Any) -> None:
    for spec in [root_spec, *subprocess_specs.values()]:
        for task_spec in spec.task_specs.values():
            if type(task_spec) in _RUNTIME_CLASSES:
                task_spec.__class__ = _RUNTIME_CLASSES[type(task_spec)][0]
