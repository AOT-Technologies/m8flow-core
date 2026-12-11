<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Correlate external BPMN messages

In a single-process definition, model an Intermediate Message Catch Event with
a `messageRef` to a named BPMN message. Declare a `correlationKey` in the
process's collaboration and reference its properties with
`correlationPropertyRef`. A black-box pool may represent the external sender.
Bind every property
to process context through `correlationSubscription` and
`correlationPropertyBinding`. Declare the matching incoming `messagePath`
on each property's retrieval expression for that message.

The [payment BPMN fixture](../../tests/fixtures/message_waiting.bpmn) binds
`case_number` and `region` from the waiting task's data. The incoming message
supplies those values at `payment/caseNumber` and `payment/region`. Paths are
relative slash-separated field names. Values must be strings, finite numbers,
or booleans. Values and message names match exactly, including type and case.
For example, the number `17` and the string `"17"` are different keys. A
missing or non-scalar property makes that key ineligible.

Pass initial context through process submission metadata or set it inside
the workflow before the catch. A catch can optionally use Spiff's
`messageVariable` to expose the delivered JSON object to the continuing path.

## Receive Tasks

A non-instantiating `receiveTask` can use the same correlation declarations as
an Intermediate Message Catch Event. Set `messageRef` on the task itself;
`messageEventDefinition` is not needed. One executable receiver and an external
black-box sender pool still form a single-process definition.

A Receive Task is uncorrelated when no retrieval expression references its
message. The same process can use correlation for a different message. A
retrieval expression for the task's message requires a complete key and bindings.

An uncorrelated message matches by exact name within the tenant. Use
`process_definition_id` to narrow the lookup to one definition and
`process_instance_id` to narrow it to one instance. You can supply both IDs.
One eligible wait receives the message. Multiple eligible waits after filtering
raise `AmbiguousMessageCorrelationError` and leave the waits unchanged.

Place `spiffworkflow:messageVariable` in the Receive Task's `extensionElements`
to expose the entire incoming payload to subsequent steps. See the original
[simple](../../tests/fixtures/receive_tasks/row47b-receive-task-simple.bpmn) and
[correlated](../../tests/fixtures/receive_tasks/row47-receive-task-correlation.bpmn)
fixtures. Instantiating Receive Tasks and Receive Tasks after an event-based
gateway are unsupported. Messages are not buffered before the task waits.

## Deliver from an application

```python
from m8flow_core import api

with session_factory.begin() as session:
    receipt = api.execute_command(
        session,
        api.CorrelateMessageCommand(
            tenant_id=tenant_id,
            message_name="Payment received",
            user_id=integration_user_id,
            delivery_id="payment-17-west",
            payload={"payment": {"caseNumber": 17, "region": "west"}},
        ),
    )
```

Use a stable delivery ID across retries. An identical retry returns the
original receipt even after the instance advances. Altering the payload,
sender, message name, or target filters for that ID raises
`MessageDeliveryConflictError`. A request with no match or with multiple
matches leaves the ID available. Optional definition and instance IDs narrow
the same tenant-scoped lookup.

Commit before acknowledging delivery to the sender. Rolling back restores
the waiting task and releases the delivery ID. A receipt with outcome
`workflow_error` means the catch consumed the message and a later workflow
step failed. Recover the instance through the normal workflow retry API.

## Upgrade an existing core database

Run `alembic upgrade head` before starting workflow writers. If a tenant has
compatible legacy waits, run the maintenance command with the application
database configured and workflow writers stopped.

```sh
python -m m8flow_core.message_upgrade TENANT_ID
```

The command reindexes compatible waits, including legacy Receive Tasks, using
the BPMN version recorded on each instance and its stored workflow state.
It skips instances without a matching BPMN version in the tenant. It preserves
task GUIDs and completed work without replaying workflow steps. The command is
safe to rerun. Suspended instances are upgraded and become eligible after they
resume. Terminal instances are excluded. Stop all workflow writers and run the
command separately for each tenant after deploying the fixed core release.

For waits inside externally resolved Call Activities, run the maintenance
function from the host with the original child BPMN for each instance:

```python
from m8flow_core.message_upgrade import reindex_message_subscriptions

with session.begin():
    upgraded = reindex_message_subscriptions(
        session, tenant_id, call_activity_resolver=resolve_original_child
    )
```

The resolver receives the tenant, parent instance and definition IDs, and
the `calledElement`. Return the exact historical `CallActivityDefinition` used
when the instance started, or `None` when it cannot be established. Maintenance
logs unresolved called-process waits and leaves their native message specs in
place. Use archived BPMN to address those waits before rerunning maintenance.
