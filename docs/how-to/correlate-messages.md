<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Correlate external BPMN messages

In a single-process definition, model an Intermediate Message Catch Event with
a `messageRef` to a named BPMN message. Declare a `correlationKey` in the
process's collaboration and reference its properties with
`correlationPropertyRef`. A black-box or non-executable pool may represent the
external sender. Core never sends a message from that pool; deliver it with
`CorrelateMessageCommand`. Bind every property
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

## Message events without a correlation key

In a single-process definition, an Intermediate Message Catch Event, a Message
Boundary Event, and a message event subprocess start can leave out the
correlation key. The sender then names the process instance, as in Camunda 7.
Pass its ID as `process_instance_id`:

```python
api.CorrelateMessageCommand(
    tenant_id=tenant_id,
    message_name="Certificat Reçu",
    user_id=integration_user_id,
    delivery_id="sa2-cert-A102-001",
    payload={"certificateNo": "C-889"},
    process_instance_id=32,
)
```

The message name alone never selects such an event, even when only one instance
waits. For a wait inside a called process, pass the parent instance's ID.

An event has no key when no retrieval expression references its message. If one
does, the key, subscription and bindings must be complete, or the import fails.
Every message event needs a `messageRef`.

Exactly one wait in the instance may match. These models are ambiguous and need
a change:

- Parallel branches, or an event subprocess start and a catch, that wait for the
  same message at the same time. Use different message names.
- A multi-instance activity whose iterations wait for the same message. Model a
  correlation key that tells the iterations apart.

Each new delivery ID starts a non-interrupting boundary or event subprocess
again. Each pass of a loop waits for its own message.

The whole payload goes into the `spiffworkflow:messageVariable` of the event or
its message. **Without a `messageVariable`, the event continues and the payload
is discarded.** Camunda sets the payload's fields as process variables, so add a
`messageVariable` to migrated models that read them.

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

A failed request raises one of these errors and changes nothing:

| Situation | Error |
|---|---|
| Malformed name, ID, payload, or selector | `ValidationError` |
| Only events without a correlation key wait for the message, and `process_instance_id` is missing | `ValidationError` |
| `process_instance_id` is unknown or belongs to another tenant | `NotFoundError` |
| `process_definition_id` or `collaboration_correlation_key` doesn't match the instance | `NotFoundError` |
| The instance waits for the message with other key values | `NotFoundError` |
| No wait matches and `process_instance_id` is missing | `NotFoundError` |
| The named instance is suspended, in error, or no longer active | `InvalidStateError` |
| The named instance isn't waiting for the message: not yet, or no longer | `InvalidStateError` |
| More than one wait matches | `AmbiguousMessageCorrelationError` |
| The delivery ID was used with different inputs | `MessageDeliveryConflictError` |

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

The command reindexes compatible single-process waits, including legacy Receive
Tasks, using the BPMN version recorded on each instance and its stored workflow state.
It preserves task GUIDs and completed work without replaying workflow steps.
The command is safe to rerun. Suspended instances are upgraded and become
eligible after they resume. Terminal instances are excluded. Stop all workflow
writers and run the command separately for each tenant after deploying the
fixed core release.

The command prints the upgraded count to stdout and warns on stderr for each
instance with an active legacy message wait and no matching historical BPMN
snapshot in the tenant. Each warning includes the tenant, instance ID, and
recorded `bpmn_version_id`. Other eligible waits are upgraded in the same run.
For each skipped instance, recover the exact BPMN snapshot from the deployment
archive or backup and verify its association with the instance in that tenant
before rerunning the command. If you cannot establish the original snapshot,
escalate the instance to the application operator for manual recovery. The
skipped wait remains ineligible for message delivery until recovered.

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

## Correlation in collaborations

Declare properties at definitions level, a key in the collaboration, and a
subscription with complete property bindings on each correlated receiver.
A process can contain both keyed and unkeyed catches. A catch is unkeyed when
none of the properties in its process's subscriptions defines a retrieval for
that message. When a subscribed key has a retrieval for the message, every
property in that key must have one, and only one key may apply. Each retrieval
declaration contains one `messagePath`. Local qualified references resolve in
their XML namespace scope.

The shared `collaboration_correlation_key` is a grouping boundary. Modeled
internal messages first select the same tenant, deployment, BPMN version,
process, destination and group, then compare the incoming property values with
the receiving task's bindings. A missing or ambiguous recipient keeps the job
pending. An unkeyed receiver retains the existing group-and-route behavior.
An exclusive event-based gateway can receive these messages through a modeled
Message Flow. The scheduler applies the bindings to the gateway's waiting
activation, and that activation is eligible only while its race is unresolved.

Internal throws evaluate `spiffworkflow:messagePayload` once (default `{}`).
The queued job persists that JSON object and the evaluated correlation digest;
retries reuse both. A catch or message start receives it through the modeled
`spiffworkflow:messageVariable`. Message-started participants inherit the
sender's group. External messages deliver to existing waits and do not create
new collaboration participants.

For an external delivery, add `collaboration_correlation_key="order-group"` to
`CorrelateMessageCommand`, or specify `process_instance_id`. These selectors
scope eligible waits within the tenant. Every selector you supply must match,
and collaboration waits are ineligible if you omit both the group selector and
instance ID.

Within that scope, the modeled BPMN `correlationKey` identifies the properties
that must match between the message payload and the receiver's bindings. For
example, two receivers in `order-group` can wait for different order IDs. The
order ID in the payload selects the matching wait. Even when you specify the
instance directly, its bound property values must match the payload.

If no wait matches, the command raises `NotFoundError`, or `InvalidStateError`
when you name an instance that isn't waiting for the message. If more than one
wait matches, it raises `AmbiguousMessageCorrelationError`. All of them leave the
waits and delivery ID available for a retry.

## Python retrieval and binding expressions

Relative slash-separated field paths remain the default. To use Python, mark
`messagePath` or `dataPath` with `language="python"`, or set
`expressionLanguage="python"` on `definitions`. An expression-level language
overrides the definitions default. For example:

```xml
<messagePath language="python">order['id']</messagePath>
<dataPath language="python">order_id</dataPath>
```

Retrieval expressions see the incoming JSON object's fields; binding
expressions see the receiving task or event-subprocess scope's data. They use
the workflow Python expression environment on detached input. Missing fields
and non-scalar results make a key ineligible; invalid syntax or unsupported
languages fail validation. Other evaluation failures raise `ValidationError`
without consuming a wait. Arbitrary XPath syntax is not supported.

Run `uv run python examples/correlated_collaboration.py` to see internal and
external messages distinguish receivers with the same shared group key.
Existing path-only profiles, snapshots, queued unkeyed collaboration jobs,
and receipts without the new selector remain readable. No schema migration
is required; deployments must upgrade every workflow writer before using the
new expression profiles.
