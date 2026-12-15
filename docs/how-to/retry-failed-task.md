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

The target is a task-run UUID, not a BPMN task ID. Read `task_guid` from the
instance's `task_failed` event and pass it with the instance ID:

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
retry on the existing process retry permission and operation.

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
task-run ID and allowance. Rejected requests do not consume an attempt. Once
core accepts a request, it reserves an attempt before restoring and running the
checkpoint, including when that work fails before the task is re-run.

The operation uses the caller's transaction. Commit a captured failed result
to retain its attempt history; rolling back the caller's transaction discards
both the retry and its ledger record. `RetryInstanceStateError`,
`NonRetryableTaskError`, `UnknownTaskRunError`, and
`TaskRetryLimitExceededError` describe engine-state rejections.
