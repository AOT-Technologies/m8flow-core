#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Validate whether a process-level retry can restart its failed tasks."""

from __future__ import annotations

from m8flow_core.errors import InvalidStateError
from m8flow_core.models.process_instance import ProcessInstanceModel


class _UnhandledScriptTaskRetryError(InvalidStateError):
    """Process-level retry cannot restart an isolated Script Task failure."""


def reject_unhandled_script_task_retry(
    process_instance: ProcessInstanceModel,
) -> None:
    """Keep unsupported isolated Script Task retries from reopening a process."""
    serialized_state = process_instance.workflow_state_json
    if serialized_state is None:
        return

    from SpiffWorkflow.util.task import TaskState

    from m8flow_core.services.compensation_runtime import coordinator, runtime_tasks
    from m8flow_core.services.data_stores import has_data_stores
    from m8flow_core.services.message_registry import has_managed_messages
    from m8flow_core.services.workflow_engine import _restore_workflow

    workflow = _restore_workflow(serialized_state)
    if has_data_stores(workflow) or has_managed_messages(workflow):
        return

    failed_tasks = runtime_tasks(workflow, state=TaskState.ERROR)
    comp = coordinator(workflow)
    compensation_task_ids = (
        {
            task.id
            for handler in comp.handlers.values()
            for task in runtime_tasks(handler, state=TaskState.ERROR)
        }
        if comp is not None
        else set()
    )
    has_unhandled_script_failure = any(
        type(task.task_spec).__name__ == "ScriptTask"
        and task.id not in compensation_task_ids
        for task in failed_tasks
    )
    if has_unhandled_script_failure:
        raise _UnhandledScriptTaskRetryError(
            "RetryProcessInstanceCommand cannot restart an isolated failed "
            "Script Task; use RetryFailedTaskCommand with its task-run ID"
        )
