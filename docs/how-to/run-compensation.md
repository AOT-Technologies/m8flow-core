<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Run compensation handlers

Use compensation to undo activities that completed successfully. Attach a
compensation boundary event to the forward activity and associate it with an
activity marked `isForCompensation="true"`. The handler is outside normal
sequence flow:

```xml
<boundaryEvent id="payment_compensation" attachedToRef="charge_payment"
               cancelActivity="false">
  <compensateEventDefinition />
</boundaryEvent>
<userTask id="refund_payment" name="Refund payment" isForCompensation="true" />
<association id="payment_undo" sourceRef="payment_compensation"
             targetRef="refund_payment" />
```

Trigger compensation from an intermediate throw or end event:

```xml
<intermediateThrowEvent id="undo_order">
  <compensateEventDefinition waitForCompletion="true" />
</intermediateThrowEvent>
```

Without `activityRef`, the throw selects completed, uncompensated activities
in its runtime scope and invokes their handlers sequentially in reverse
completion order. Set `activityRef="charge_payment"` to select just that
activity. Activities that did not complete are ineligible. An empty selection
is a successful no-op. Another throw does not rerun consumed handlers.

The default `waitForCompletion="true"` holds the throwing token until its
handlers finish. With `false`, normal flow continues while compensation can
wait for a human task or timer. The instance remains active until both normal
flow and compensation finish. Your application uses its existing task APIs
and scheduler loop; no background worker is created by a throw.

## Use a compensation event subprocess

A regular embedded subprocess can contain one `subProcess` with
`triggeredByEvent="true"` and exactly one compensation start event. That start
must contain exactly one event definition, for compensation. Keep the undo body
outside the forward sequence flow and all sequence flows within their own scope.

When the containing subprocess completes, core records one eligible handler
and an immutable snapshot of its data. A parent-scope compensation throw with
`activityRef` naming that subprocess invokes the handler. An untargeted throw
also selects eligible completed subprocesses. Incomplete or cancelled parents
are ineligible, and another throw does not repeat consumed handlers. The
handler replaces default child compensation; it cannot coexist with a
compensation boundary handler on the same containing subprocess.

The handler reads the containing occurrence's completion data even if normal
flow has since changed it. Outputs stay in the saved handler data and do not
overwrite main process data. Supported task types, human-task assignment,
timer waits, both throw `waitForCompletion` values, retries, suspension,
termination, and caller-owned transactions use the existing compensation APIs.

See `tests/fixtures/compensation_event_subprocess/` for an importable BPMN and
the accompanying confirmation form. Answering No runs Void receipt followed
by Refund card; its saved handler data contains
`undo_log == ["Void receipt", "Refund card"]`. Answering Yes runs no undo work.
The stored BPMN and form references are preserved.

Root-process handlers, recursive compensation inside inline handlers, and
other unsupported compensation combinations remain rejected.

## Cancel a Transaction

Put a Cancel End Event directly inside the Transaction and attach one
interrupting Cancel Boundary Event to it. Model undo work using the same
compensation bindings. When the Cancel End is reached, the Transaction stops
its remaining work and timers. Its completed activities are compensated in
reverse completion order. The boundary path starts after compensation succeeds.
The normal outgoing flow is used when the Transaction completes successfully.

If a handler fails, commit the recovery point and retry as described below.
The boundary waits across reload and retry. Keep one writer per process
instance and deduplicate uncertain connector calls using the idempotency key.

## Cancel a process instance

`CancelProcessInstanceCommand` undoes an instance's completed work from
outside the model, then ends it as `cancelled`. It needs the `process.cancel`
permission and works on active instances; resume a `suspended` instance first:

```python
instance = api.execute_command(
    session,
    api.CancelProcessInstanceCommand(tenant_id, instance_id, user_id),
)
```

Cancel stops the main flow and closes its open work items. It then runs the
handlers of every completed, uncompensated activity, in the root scope and in
subprocesses that are still running, newest completion first. Each
handler reads the data its activity had when it completed, plus any other
variables that the scope's open tokens hold at the moment of cancel. If a
variable changed after the activity completed, the handler gets the activity's
value. A run that a BPMN throw already started finishes first.

- Without handlers to run, the instance is `cancelled` at once.
- With only automatic handlers, it is `cancelled` when the command returns.
- A human or timer handler keeps it `cancelling` until the handler finishes.
  Complete human handlers as described below.
- A failing handler puts it in `error`. Commit the recovery point and retry, as
  described under [Inspect progress and retry a failure](#inspect-progress-and-retry-a-failure);
  the retried undo still ends `cancelled`.

`cancelled` is terminal: it can't be resumed, retried, suspended, or terminated,
and cancelling it again changes nothing. Terminate stays a hard stop: terminating
an active instance, including a `cancelling` one, runs no further handlers.
`ErrorProcessInstanceCommand` refuses an instance that is being cancelled.

## Complete human handlers

Human handlers appear in `GetPendingTasksQuery`. Claim and complete them using
`ClaimTaskCommand` and `CompleteTaskCommand`. The usual tenant, authorization,
lane-owner, and initiator-lane rules apply. Suspension prevents completion
until the instance resumes. Termination cancels outstanding compensation.

Supported handlers are user, manual, untyped, script, business rule, service
tasks, and embedded subprocesses containing supported elements. Completed
subprocesses retain their compensation scopes. Without an explicit handler,
default compensation recursively invokes their eligible child handlers.
An explicit subprocess handler replaces that recursion. A throw in a parent
cannot compensate children of a subprocess that is still active.

Boundary handlers receive the applicable scope data. Completed subprocess
scopes retain their completion data. Keep distinct business receipts under
distinct variable names, such as `inventory_receipt` and `payment_receipt`.
Handler-local output does not overwrite unrelated forward branches.

## Inspect progress and retry a failure

```python
records = api.execute_query(
    session,
    api.GetProcessInstanceCompensationsQuery(tenant_id, instance_id),
)
for record in records:
    print(record.activity_id, record.status, record.attempts)
```

Records are ordered by ascending completion sequence. Existing history queries
include `compensation_started`, `compensation_completed`, and
`compensation_failed` events, linked to the handler task GUID.

A handler failure stops advancement and puts the instance in `error`.
Connector failures raise `ServiceTaskExecutionError`; other handler failures
raise `CompensationExecutionError`. Catch the failure and commit the session
if you want to retain that recovery point:

```python
try:
    api.execute_command(session, complete_handler_command)
except (api.ServiceTaskExecutionError, api.CompensationExecutionError):
    session.commit()  # Saves the failed handler and preceding undo completions.
    raise
```

Retry with `RetryProcessInstanceCommand` or
`ScheduleProcessInstanceRetryCommand`. Retry resumes the failed handler and
then continues the remaining order; completed handlers stay completed.
Operator metadata updates are applied to the failed task on retry.
For an individual failed Service Task or Script Task inside a handler, you can
also use `RetryFailedTaskCommand` with its task-run UUID and the separate
`task.retry` permission; see [Retry one failed task](retry-failed-task.md).

Compensation snapshots, journal rows, work items, and events share your
transaction. The library does not independently commit compensation progress,
including failures on start, timer wake-up, or retry. Rolling back also rolls
back undo completion records. A restart skips handlers whose completion was
committed. An external operation interrupted before commit can execute again.
Connectors receive `request.context.metadata["compensation"]` with the source
task GUID, scope ID, run ID, and stable idempotency key; use the key to
deduplicate uncertain external calls.

## Run the example and upgrade

Run `uv run python examples/compensation.py`. The SQLite example reserves
inventory, charges payment, arranges shipment, and compensates in shipment →
payment → inventory order. Press Enter to complete each pending handler and to
recreate the engine after committing shipment undo. The walkthrough shows the
restored journal and verifies that all three handlers have one attempt. Add
`--non-interactive` to run it without prompts.

Apply Alembic head before using an existing database. The additive revision
`compensation_journal` follows signal revision `l3m4n5o6p7q8`. Existing
workflows without compensation continue to restore normally. Legacy compensation
instances lack a reliable completion journal. Import the definition and start
a new instance to run compensation.

Root-process compensation event subprocesses, recursive compensation inside
inline handlers, nested Transactions inside a cancellable Transaction, and
automatic compensation from BPMN errors are outside this release. Compensation
models requiring these features are rejected at import.

## Use other elements beside compensation

A model with compensation can also use call activities, loops, multi-instance
activities, error events and event subprocesses, as long as compensation doesn't
have to handle them. The import is rejected, with a message naming the element,
when one of them is involved in compensation:

| Element | Rejected when |
|---|---|
| Call activity | It has a compensation boundary, a throw's `activityRef` names it, or it is a handler |
| Loop or multi-instance activity | The same, or it contains a compensation boundary, throw, handler or Cancel End |
| Event subprocess | It contains any of those. A compensation event subprocess has [its own rules](#use-a-compensation-event-subprocess) |
| Any of these, or an error event | It is inside a compensation handler, or inside a Transaction that has a Cancel Boundary Event |

- A call activity without a handler is skipped when its scope is compensated.
  The called process can't use compensation itself.
- An error that interrupts a subprocess or Transaction doesn't undo the work
  already completed in it.
- A failed handler stops compensation. Error boundaries in the main flow don't
  catch its error.
- A compensation boundary needs a handler. Without one, the message names the
  boundary and the activity it is attached to.
