#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from types import SimpleNamespace

import pytest
from defusedxml import ElementTree

from m8flow_core.services import manual_task_retries, workflow_runtime, workflow_state


def test_retry_policy_is_parsed_once_for_a_pinned_bpmn_source(monkeypatch) -> None:
    source = """<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <process id="retry_policy">
        <serviceTask id="default_limit"/>
        <scriptTask id="disabled"><extensionElements>
          <m8flow:manualRetries>0</m8flow:manualRetries>
        </extensionElements></scriptTask>
        <userTask id="not_retryable"/>
      </process>
    </definitions>"""
    original_fromstring = ElementTree.fromstring
    parse_count = 0

    def count_parse(*args, **kwargs):
        nonlocal parse_count
        parse_count += 1
        return original_fromstring(*args, **kwargs)

    manual_task_retries._manual_retry_policy.cache_clear()
    monkeypatch.setattr(ElementTree, "fromstring", count_parse)
    try:
        assert manual_task_retries.manual_retry_limits(source) == {"disabled": 0}
        assert manual_task_retries.retryable_bpmn_task_ids(source) == frozenset(
            {"default_limit", "disabled"}
        )
        assert manual_task_retries.manual_retry_task_limits(source) == {
            "default_limit": manual_task_retries.DEFAULT_MANUAL_RETRIES,
            "disabled": 0,
        }
        assert (
            manual_task_retries.manual_retry_limit_for_task(source, "default_limit")
            == manual_task_retries.DEFAULT_MANUAL_RETRIES
        )
        assert parse_count == 1
    finally:
        manual_task_retries._manual_retry_policy.cache_clear()


def test_task_retry_checkpoint_round_trips_only_task_state() -> None:
    task = SimpleNamespace(
        data={"attempt_values": [1, 2]},
        internal_data={"execution": {"offset": 3}},
    )

    checkpoint = workflow_state._serialize_task_retry_checkpoint(task)
    assert len(checkpoint) < 500
    task.data["attempt_values"].append(4)
    task.internal_data["execution"]["offset"] = 5

    assert workflow_state._restore_task_retry_checkpoint(task, checkpoint)
    assert task.data == {"attempt_values": [1, 2]}
    assert task.internal_data == {"execution": {"offset": 3}}
    assert not workflow_state._restore_task_retry_checkpoint(task, '{"old": true}')


def test_checkpoint_is_attached_to_the_task_selected_for_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeTask:
        def __init__(self, bpmn_id: str) -> None:
            self.task_spec = SimpleNamespace(bpmn_id=bpmn_id)
            self.internal_data: dict[str, str] = {}
            self.run_count = 0

        def run(self) -> bool:
            self.run_count += 1
            raise RuntimeError(f"{self.task_spec.bpmn_id} failed")

    first = FakeTask("first")
    second = FakeTask("second")

    class FakeWorkflow:
        last_task = None
        task_tree = object()

        def __init__(self) -> None:
            self.selection_count = 0

        def run_next(self, use_last_task=True, halt_on_manual=True):
            raise AssertionError("the checkpoint wrapper should run the selected task")

        def run_all(self, halt_on_manual=True):
            self.run_next(halt_on_manual=halt_on_manual)

        def get_next_task(self, first_task, task_filter):
            self.selection_count += 1
            return first if self.selection_count == 1 else second

        def update_waiting_tasks(self) -> None:
            raise AssertionError("a ready task was selected")

    workflow = FakeWorkflow()
    monkeypatch.setattr(
        workflow_runtime, "_serialize_task_retry_checkpoint", lambda _: "snapshot"
    )
    monkeypatch.setattr(
        workflow_runtime,
        "_serialize_runtime_workflow",
        lambda _: pytest.fail("task execution should not serialize the whole workflow"),
    )
    monkeypatch.setattr(
        workflow_runtime, "_throw_bpmn_error_from_task_code", lambda *_: False
    )

    with pytest.raises(RuntimeError, match="first failed"):
        workflow_runtime._run_all_catching_bpmn_errors(workflow, {"first": 1})

    assert workflow.selection_count == 1
    assert first.run_count == 1
    assert first.internal_data["m8f_manual_retry_checkpoint"] == "snapshot"
    assert second.run_count == 0
