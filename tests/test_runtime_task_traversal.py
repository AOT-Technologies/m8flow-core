#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from types import SimpleNamespace
from uuid import uuid4

from SpiffWorkflow.util.task import TaskState

from m8flow_core.services.compensation_runtime import runtime_tasks


class _Task:
    def __init__(self, state: int, *, children: list[_Task] | None = None) -> None:
        self.id = uuid4()
        self.state = state
        self.children = children or []
        self.last_state_change = 1
        self.task_spec = SimpleNamespace(manual=False)

    def has_state(self, state: int) -> bool:
        return bool(self.state & state)


class _Workflow:
    def __init__(self, root: _Task, iterator_tasks: list[_Task] | None = None) -> None:
        self.task_tree = root
        self.subprocesses: dict[str, _Workflow] = {}
        self._m8f_compensation = None
        self.iterator_tasks = iterator_tasks or []
        self.iterator_calls = 0

    def get_tasks(self, **kwargs) -> list[_Task]:
        self.iterator_calls += 1
        return self.iterator_tasks


def test_runtime_tasks_uses_spiff_iterator_for_active_state_filters() -> None:
    ready = _Task(TaskState.READY)
    workflow = _Workflow(_Task(TaskState.STARTED), [ready])

    assert runtime_tasks(workflow, state=TaskState.READY, manual=False) == [ready]
    assert workflow.iterator_calls == 1


def test_runtime_tasks_walks_started_ancestors_to_find_finished_descendants() -> None:
    failed = _Task(TaskState.ERROR)
    workflow = _Workflow(_Task(TaskState.STARTED, children=[failed]))

    assert runtime_tasks(workflow, state=TaskState.ERROR) == [failed]
    assert workflow.iterator_calls == 0
