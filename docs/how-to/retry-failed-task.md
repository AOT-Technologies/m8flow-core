<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Retry one failed task

Use `RetryFailedTaskCommand` to retry a failed Service Task or Script Task in
the same process instance. Core replays from the checkpoint immediately before
that task run, so completed upstream work is not run again. On success, the
instance continues to its next wait point or completion. On failure, it stays
in `error`; the failed attempt and its details are stored in
`task_retry_attempt`.
Service Tasks and Script Tasks in compensation handlers use the same retry
checkpoint and can be retried by their task-run UUID.

When `CompleteTaskCommand` completes a human task and a downstream Script Task
fails, both the human-task completion and the retryable failure state belong to
the caller's transaction. If the host rolls back whenever a command raises,
catch the `WorkflowTaskException` inside the transaction scope and commit before
re-raising it. Otherwise the rollback also undoes the human-task completion and
the failed task state, leaving nothing to retry:

```python
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException

try:
    api.execute_command(session, complete_task_command)
except WorkflowTaskException:
    session.commit()
    raise
```

This commits all changes in that transaction. Use it only when the failed task
state should be retained; rolling back remains appropriate when the host wants
to discard the whole operation.

Retrying a Service Task can repeat an external side effect if the connector
completed it before reporting a failure. Make connector operations idempotent
or deduplicate them with `request.context.task_guid`, which is stable for the
same task run across retries.

The target is a task-run UUID, not a BPMN task ID. Read `task_guid` from the
instance's `task_failed` event and pass it with the instance ID:

When a Script Task fails after a human task is completed, core persists the
advanced workflow state and `task_failed` event before returning the failure.
The event identifies the Script Task run that can be retried.

```python
from m8flow_core import api

instance = api.execute_command(
    session,
    api.RetryFailedTaskCommand(
        tenant_id="orders",
        process_instance_id=instance_id,
        task_run_id=failed_task_guid,
        user_id=actor_user_id,
    ),
)
```

`task.retry` is a separate permission from `process.retry`. M8Flow owns
tenant-scoped RBAC and should authorize this operation against the same
process instance before dispatch. Core also checks tenant membership, instance
state, current task state and type, and the retry limit. Keep compensation
orchestration retry on the existing process retry permission and operation.
For an individual failed Service Task or Script Task inside a compensation
handler, use this task retry command.

The default allowance is three additional attempts for each task run. A
Service Task or Script Task can set its own value in the pinned BPMN model:

```xml
<bpmn:serviceTask id="sendEmail">
  <bpmn:extensionElements>
    <m8flow:manualRetries>2</m8flow:manualRetries>
  </bpmn:extensionElements>
</bpmn:serviceTask>
```

Declare the readable `m8flow` prefix for
`urn:m8flow:bpmn:extensions`. Values must be non-negative integers; zero
disables manual retry. Each loop or multi-instance execution has a separate
task-run ID and allowance. Service Tasks and Script Tasks inside a called
process use the retry limits from that process's BPMN; task IDs in parent and
child processes have independent limits. Rejected requests do not consume an
attempt. A missing, malformed, unsupported, or task-mismatched checkpoint is
rejected before reservation. Once core accepts a request, it reserves an
attempt before the runtime restore and task execution. If a lock or eligibility
recheck fails before the reserved attempt runner is entered, core withdraws the
attempt and its event without consuming the allowance. Once the runner starts,
restore and execution failures consume the attempt.
Each accepted attempt also records the `process_instance_retried` lifecycle
event; a failed retry is followed by the task and process failure events.

For an isolated failed Script Task in a workflow without Data Stores or
managed messages, process-level retry cannot restart the task either. In that
case, `manualRetries=0` or an exhausted task retry allowance leaves the
instance unrecoverable through retry commands; terminate the instance. Set a
positive allowance when operators must be able to retry that Script Task.

By default, the operation uses the caller's transaction. Commit a captured failed result
to retain its attempt history; rolling back the caller's transaction discards
both the retry and its ledger record. `RetryInstanceStateError`,
`NonRetryableTaskError`, `UnknownTaskRunError`, and
`TaskRetryLimitExceededError` describe engine-state rejections.

## Keep the attempt when the transaction rolls back

A retried Service Task can reach an external system before a later step raises
an error. With the default behavior, rolling back then also discards the
attempt, so the external call can be repeated beyond the retry limit. To prevent
this, let core commit the attempt before the task runs:

```python
instance = api.execute_command(
    session,
    api.RetryFailedTaskCommand(
        tenant_id="orders",
        process_instance_id=instance_id,
        task_run_id=failed_task_guid,
        user_id=actor_user_id,
        commit_attempt=True,
    ),
)
session.commit()
```

This also commits any other pending work in the session, so dispatch the command
before unrelated changes. Commit the returned result as usual. Use a `Session`
that is bound to an engine, not inside a savepoint, and not inside a
`with session.begin()` or `with session_factory.begin()` block; core raises
`ValidationError` otherwise. Those context managers cannot continue after core
commits the reservation. If you set transaction-local database settings, such
as a row-level security tenant, apply them in an `after_begin` listener so they
are set again after the commit.

An attempt that was interrupted by a crash stays `running` and counts against the
limit. See [`RetryFailedTaskCommand`](../reference/api.md) for the full rules.
