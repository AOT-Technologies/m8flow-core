#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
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
        id="run-1",
        task_spec=SimpleNamespace(bpmn_id="script"),
        data={"attempt_values": [1, 2]},
        internal_data={"execution": {"offset": 3}},
    )

    checkpoint = workflow_state._serialize_task_retry_checkpoint(task)
    assert len(checkpoint) < 500
    task.data["attempt_values"].append(4)
    task.internal_data["execution"]["offset"] = 5

    checkpoint_state = workflow_state._decode_task_retry_checkpoint(task, checkpoint)
    workflow_state._apply_task_retry_checkpoint(task, checkpoint_state)
    assert task.data == {"attempt_values": [1, 2]}
    assert task.internal_data == {"execution": {"offset": 3}}
    with pytest.raises(
        workflow_state.TaskRetryCheckpointError,
        match="Unsupported task retry checkpoint format",
    ):
        workflow_state._decode_task_retry_checkpoint(task, '{"old": true}')


@pytest.mark.parametrize(
    ("checkpoint", "expected_message"),
    [
        ("{", "not valid serialized data"),
        (
            json.dumps(
                {
                    "m8f_task_retry_checkpoint_version": 999,
                    "task_run_id": "run-1",
                    "bpmn_task_id": "script",
                    "data": {},
                    "internal_data": {},
                }
            ),
            "Unsupported task retry checkpoint format",
        ),
        (
            json.dumps(
                {
                    "m8f_task_retry_checkpoint_version": 2,
                    "task_run_id": "run-1",
                    "bpmn_task_id": "script",
                    "data": [],
                    "internal_data": {},
                }
            ),
            "invalid task state",
        ),
        (
            json.dumps(
                {
                    "m8f_task_retry_checkpoint_version": 2,
                    "task_run_id": "different-run",
                    "bpmn_task_id": "script",
                    "data": {},
                    "internal_data": {},
                }
            ),
            "does not match the selected task run",
        ),
        (
            json.dumps(
                {
                    "m8f_task_retry_checkpoint_version": 2,
                    "task_run_id": "run-1",
                    "bpmn_task_id": "different-task",
                    "data": {},
                    "internal_data": {},
                }
            ),
            "does not match the selected task run",
        ),
    ],
)
def test_task_retry_checkpoint_rejects_invalid_or_mismatched_payloads(
    checkpoint: str, expected_message: str
) -> None:
    task = SimpleNamespace(
        id="run-1",
        task_spec=SimpleNamespace(bpmn_id="script"),
        data={"original": True},
        internal_data={"original": True},
    )

    with pytest.raises(workflow_state.TaskRetryCheckpointError, match=expected_message):
        workflow_state._decode_task_retry_checkpoint(task, checkpoint)
    assert task.data == {"original": True}
    assert task.internal_data == {"original": True}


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
