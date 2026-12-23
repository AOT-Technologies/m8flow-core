<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Run timers and scheduled retries

This guide shows how to run a scheduler loop that fires BPMN timers and
scheduled retries. The library stores due work in the `scheduler_job` table.
Your application decides when to wake up and calls one function,
`api.run_due_scheduler_jobs`, which does the rest.

The scheduler handles timer start events, recurring `timeCycle` timer starts,
intermediate timer catch events, interrupting timer boundary events, and
scheduled process retries, and BPMN collaboration messages. [About scheduling](../explanation/scheduling.md)
explains how each one is stored and run.

## Run an inline scheduler loop

To fire due jobs, call `run_due_scheduler_jobs` in a loop, each time inside
its own transaction:

```python
import logging
import time

from sqlalchemy import create_engine

from m8flow_core import api

engine = create_engine(DATABASE_URL)
logger = logging.getLogger(__name__)

while True:
    scheduler_error = None
    with engine.begin() as connection:
        try:
            processed = api.run_due_scheduler_jobs(
                connection,
                worker_id="inline-scheduler-1",
                tenant_id=TENANT_ID,
            )
        except api.BpmnCoreError as exc:
            # Commit successful jobs and the failed job's release/backoff.
            scheduler_error = exc
            processed = 0
    if scheduler_error is not None:
        logger.error("Scheduler poll failed: %s", scheduler_error)
    time.sleep(5 if processed == 0 else 1)
```

Replace the following:

- `DATABASE_URL`: the SQLAlchemy URL of the workflow database.
- `TENANT_ID`: the tenant to poll. Omit `tenant_id` to poll every tenant.

The function returns the number of jobs it processed, so the loop polls
faster while there's work. It processes at most `limit` jobs per call, 100 by
default. In tests, pass `now=` a timezone-aware `datetime` to decide what's due
without waiting for the real clock.

Workers use database row locks and a conditional update to avoid claiming the
same job concurrently on databases that support `SELECT FOR UPDATE SKIP
LOCKED`. SQLite ignores those locks, so run one poller when using SQLite.
Keep one writer per process instance because different jobs for the same
instance are not serialized together.

A timer start uses two durable jobs. One poll records the due occurrence and
advances the recurring schedule. Scheduler polls process cadence rows
separately from executable jobs, with the oldest unlocked due job choosing the
poll class. Commit the poll transaction, then poll again to start process
instances. If a slow occurrence is locked by another worker, another poll can
advance the cadence without waiting for it.

Cron timer starts catch up missed fires as distinct occurrences. The next
scheduled time is calculated from the previous scheduled time, not from the
poll time, and each missed time is queued separately to create its own process
instance. The scheduler does not coalesce missed fires or skip ahead after an
outage. A long outage can therefore leave a large backlog; each call processes
at most `limit` jobs, and the cadence and occurrence phases use separate polls.
Applications should continue polling until this backlog drains. The library
does not currently report schedule lateness or backlog metrics; see
[limitations](../reference/limitations.md#operations-and-observability).

An overdue recurring cron timer inside a running process fires once, then
calculates its next boundary from the current time. This applies to
intermediate catches, boundary timers, and event-subprocess timer starts, so
missed boundaries are skipped instead of replayed after a long outage.
Top-level timer-start catch-up follows the separate cadence policy described
above.
ISO 8601 cycle timers (`R/...`) inside running processes do not follow this
policy yet: each missed interval still fires in the same workflow transaction.

## Deliver collaboration messages

Apply `alembic upgrade head` before starting the updated runtime and scheduler
pollers. Use the same poll loop for modeled messages.

The sender's transaction stores each message as a `collaboration_message`
job. Delivery starts the modeled participant or resumes the unique waiting
instance with the same tenant, process definition, target event, and
correlation key. A job with no match or multiple matches stays queued for
another attempt after five seconds. Its `payload_json.delivery_status` is
`waiting_for_recipient` or `ambiguous_recipient`.

Receiver state and job removal share a transaction. If delivery fails, the
attempt rolls back and the job remains retryable. Before downgrading, finish
pending collaboration deliveries and stop pollers that can produce new jobs.

## Handle scheduler failures

If one job in a batch fails, the library releases that job's lock and still
runs the rest of the batch. After the batch, it raises the original error if
one job failed, or a single `BpmnCoreError` that lists every failed job key if
several failed.

Because your application owns the transaction, decide whether to commit the
jobs that succeeded or roll back the whole batch. With `engine.begin()`, as in
the preceding example, an escaping error rolls back the batch.

For eligible workflows, a failed task reached during a timer wake can save its
error state in a separate recovery transaction. Other workflows keep that
state in the scheduler transaction. Commit after handling the scheduler error
to retain the failure and retire the timer job; rolling back restores the
waiting workflow and due job, so the same occurrence can run again. See
[the failure transaction rule](../explanation/service-task-execution.md#the-failure-transaction-rule)
for the eligibility rules.

## Schedule a retry for a failed process instance

A scheduled retry reopens the same process instance later. It doesn't create
a new one. To schedule a retry, follow these steps:

1. Move the process instance into `error` with `ErrorProcessInstanceCommand`,
   if it isn't there already. A failed service task does this for you.
2. Schedule the retry:

   ```python
   from datetime import UTC, datetime

   api.execute_command(
       connection,
       api.ScheduleProcessInstanceRetryCommand(
           tenant_id=TENANT_ID,
           process_instance_id=errored_instance.id,
           user_id=workflow_admin_user_id,
           retry_at=datetime(2026, 11, 1, 9, 0, tzinfo=UTC),
       ),
   )
   ```

   The user needs the `process.retry` permission. Scheduling a second retry
   for the same instance updates the existing job instead of adding another.
3. Keep your scheduler loop running.

When the job is due, the library sets the instance back to `running`, reopens
its terminated tasks as `READY`, records a `process_instance_retried` event,
and deletes the job. If the error came from a service task, the library
reruns that service task straight away. If the instance has left `error` by
the time the job is due, the library deletes the job without retrying.
For an isolated failed Script Task, use `RetryFailedTaskCommand` with its
task-run ID; direct and scheduled process retries reject that path before
reopening the instance or creating a retry job.

## Run the scheduler from Celery

To run the scheduler from Celery instead of an inline loop, schedule a Celery
beat task that calls `api.run_due_scheduler_jobs`. The stored jobs are the
same, so nothing else changes. `examples/celery_scheduler.py` is a working
beat and worker setup, and
[Run the examples](run-the-examples.md#run-the-celery-timer-example) shows how
to start it.

The library doesn't ship its own Celery dispatcher yet.

## Related pages

- [About scheduling](../explanation/scheduling.md)
- [`run_due_scheduler_jobs` in the API reference](../reference/api.md#scheduler)
- [Run the examples](run-the-examples.md): the timer, cycle, boundary timer,
  and retry examples

## Retry compensation

The existing immediate and scheduled retry commands also resume failed
compensation handlers. Completed undo handlers remain completed and the
remaining reverse order is preserved. Compensation failure state is saved in
your transaction, so commit a captured failure before scheduling a later retry.
The scheduler also wakes timers inside compensation handler subprocesses.
See [Run compensation handlers](run-compensation.md).
