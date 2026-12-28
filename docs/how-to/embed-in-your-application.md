<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Embed the library in your application

This guide shows how to call m8flow-core from your own application code:
how to pass it a database handle, run a workflow, read its state back, and
handle errors. For every command, query, and error, see the
[public API reference](../reference/api.md).

## Before you begin

You need the following:

- The library installed in your application's environment, as described in
  [Build and install the package](build-and-install-the-package.md).
- A database with the library's tables. The library ships its ORM models in
  `m8flow_core.models`. Your application owns the migrations for them;
  [About the sample app integration](../explanation/sample-app-integration.md)
  shows one way to set that up with Alembic.
- Tenants and users in that database. The library checks them but doesn't
  create them.

## Identify model releases

`ImportBpmnProcessDefinitionCommand.process_xml_digest` is optional. By default,
the library uses SHA-256 of the submitted BPMN source as the tenant-scoped
definition identity. Hosts with independent model releases can supply their
own stable digest derived from the model generation, release number, and BPMN
filename. Use a distinct digest for each release, even when only a form or DMN
changes, and reuse that digest when retrying the same deployment.

This also applies to collaborations. Their source XML is retained unchanged,
and an existing deployment rejects conflicting BPMN, model ownership, or
supplied DMN. Caller-owned digests do not weaken tenant membership or command
authorization checks. No database migration is needed for this option.

## Choose a session or a connection

`execute_command` and `execute_query` accept either a SQLAlchemy `Session` or
a `Connection`:

- Pass a **`Session`** to run the library inside an ORM session you already
  manage.
- Pass a **`Connection`** to control exactly when the transaction commits.
  The library opens a temporary session bound to the connection and never
  commits or rolls back. Your application owns the transaction boundary.

## Run a workflow in a caller-owned transaction

The following example imports a BPMN and DMN definition, starts a process
instance, and completes the first task, all inside one transaction that
commits when the `with` block ends:

```python
from sqlalchemy import create_engine

from m8flow_core import api

engine = create_engine(DATABASE_URL)
TENANT_ID = "tenant-conditional-approval"

with engine.begin() as connection:
    definition = api.execute_command(
        connection,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="m8flow-core-examples/conditional-approval-poc",
            user_id=definition_admin_user_id,
            bpmn_name="Conditional Approval POC",
            source_bpmn_xml=bpmn_xml,
            source_dmn_xml=dmn_xml,
            properties_json={"flow": "conditional_approval"},
        ),
    )

    process_instance = api.execute_command(
        connection,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=requester_user_id,
            summary="Expense claim submission",
            bpmn_process_id="Process_conditional_approval_8qpy9gh",
        ),
    )

    pending_tasks = api.execute_query(
        connection,
        api.GetPendingTasksQuery(tenant_id=TENANT_ID, user_id=requester_user_id),
    )
    submit_task = pending_tasks[0]

    api.execute_command(
        connection,
        api.ClaimTaskCommand(
            tenant_id=TENANT_ID,
            work_item_id=submit_task.id,
            user_id=requester_user_id,
        ),
    )

    api.execute_command(
        connection,
        api.CompleteTaskCommand(
            tenant_id=TENANT_ID,
            work_item_id=submit_task.id,
            user_id=requester_user_id,
            task_data={
                "expense_date": "2026-04-01",
                "expense_type": "Travel",
                "amount": 1500,
                "description": "Trip to LA",
            },
        ),
    )
```

Replace the following:

- `DATABASE_URL`: a SQLAlchemy URL, such as
  `postgresql+psycopg://user:password@localhost:5432/workflows`.
- `bpmn_xml` and `dmn_xml`: the BPMN and DMN source, as `str` or `bytes`.
  This example uses `tests/fixtures/conditional-approval.bpmn` and
  `tests/fixtures/check_eligibility.dmn`.
- `definition_admin_user_id` and `requester_user_id`: IDs of users in the
  tenant. The admin needs the `process_definition.import` permission, and the
  requester needs `process.start`, `task.claim`, and `task.complete`.

## Start participants from one collaboration

Pass the complete BPMN file to `ImportBpmnProcessDefinitionCommand`. The
returned definition's `collaboration_metadata["executable_process_ids"]`
lists the participants you can select with `bpmn_process_id`.

For independently started instances that exchange a message, pass the same
`collaboration_correlation_key` in each start command. This isn't the
[business key](../reference/api.md#business-keys), which only one active
instance of a process model can hold. A
message-started participant inherits its sender's key. Run
`api.run_due_scheduler_jobs` in a worker transaction to deliver committed
messages. The [Order and Fulfilment example](run-the-examples.md#run-the-sqlite-examples)
shows both paths.

## Start a process once per order

Pass your own ID as `business_key` so that a repeated or concurrent request
doesn't start the same work twice:

```python
try:
    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=requester_user_id,
            business_key="ORD-1001",
        ),
    )
except api.DuplicateBusinessKeyError as exc:
    # The order is already being handled by this instance.
    print(exc.process_instance_id, exc.status)
```

The key is free again when that instance is complete, terminated, or cancelled.
An `exc.status` of `not_started` or `error` can mean that the earlier start was
interrupted or failed. Terminate that instance to start the order again.
See [Business keys](../reference/api.md#business-keys) for the rules.

## Pass form values with the task

Send the values a user enters in a form as `CompleteTaskCommand.task_data`.
They enter process data with the types you pass, so `"123"` stays a string.
`task_payload` takes text instead, and turns `"123"` into a number.
For an inbox, run `ClaimTaskCommand` when the user starts work, then submit
`CompleteTaskCommand` when the form is ready. Use `UnclaimTaskCommand` to
return the task to its candidate group, or `ReassignTaskCommand` to hand it to
another user. Read the assignee and `claimed_at` from the work item, and read
assignment changes from `GetProcessInstanceEventsQuery`.
The library also stores each key as a process metadata row, as text of at most
255 characters. Use it to look values up, not as their source. A task inside
a multi-instance iteration is the exception: its values are applied to that
iteration only and leave it through the loop's output mapping.

To pass values when the process starts, use
`InitializeProcessInstanceFromDefinitionCommand.start_data`.

## Assign tasks through lanes

The library assigns a user task to the users who own its BPMN lane. Set the
owners in `properties_json["lane_owners"]` when you import the definition, as
a mapping from lane name to a list of user identifiers (username, email, or
`service_id`):

```python
properties_json = {"lane_owners": {"Manager": ["manager1"], "Finance": ["finance1"]}}
```

Named owners receive this definition's tasks only. To give someone every task
in a lane, add them to the tenant's lane group instead. Owners that match no
user in the tenant are skipped with a logged warning.

A script task in the BPMN can also set `lane_owners` at run time, as the
`conditional-approval.bpmn` and `parallel_review_poc.bpmn` fixtures do. A
`lane_owners` mapping in the task's data replaces the definition's whole mapping
for that task and later tasks of the same instance. To go back to the
definition's owners, set `lane_owners = None` in a later script. An empty
mapping, or one that leaves out a lane, gives that lane no named owners.

Only the definition and its scripts can set `lane_owners`. The library ignores
that key in task payloads, start data, facts, and process metadata. To let a
form choose an owner, submit the choice under another name and have a script use
it, for example `lane_owners = {"Manager": [approver]}`.

A task with no lane goes to the user who started the instance. To send a
lane's tasks to that user too, list the lane in `initiator_lanes`:

```python
properties_json = {
    "initiator_lanes": ["Requester"],
    "lane_owners": {"Manager": ["manager1"]},
}
```

A lane is never treated as the initiator's because of its name. Import rejects
an `initiator_lanes` entry that names no lane in the BPMN, or that also has a
key in `lane_owners`, with `ValidationError`.

`lane_owners` is optional. If a lane has no owners, the process still starts
and the work item waits as `READY` with no potential owners. When your
application later syncs lane group membership from its directory, call
`api.assign_pending_tasks_for_user(session, tenant_id=..., user_id=...)` to add
the user to the waiting work items in their lanes.

## Read the workflow state back

Use the following queries with `execute_query` to inspect a workflow:

| Query | Returns |
|---|---|
| `GetProcessInstanceQuery` | The process instance, including its status |
| `GetProcessInstanceMetadataQuery` | The stored metadata, including task payload values |
| `GetProcessInstanceEventsQuery` | The event history |
| `GetPendingTasksQuery` | The pending work items for a tenant, or for one user |
| `ListProcessInstancesQuery` | All instances in a tenant, optionally filtered by status |

## Handle errors

Every public failure is a subclass of `api.BpmnCoreError`. Each subclass is
also a matching built-in exception, so `except LookupError` catches
`NotFoundError` too. The following example catches each kind:

```python
try:
    api.execute_command(connection, api.ClaimTaskCommand(...))
except api.NotFoundError:
    # The work item or user doesn't exist in this tenant.
    ...
except api.AuthorizationError:
    # The user is outside the tenant, lacks the permission, or isn't assigned.
    ...
except api.InvalidStateError:
    # The work item is already completed.
    ...
```

The [errors section of the API reference](../reference/api.md#errors) lists
which errors each command and query raises. To see every error raised for
real, run `uv run python examples/errors_demo.py`.

## Show instances in the m8flow UI

If your application shares a database with an m8flow backend, use the same
`<group>/<model>` process model identifier that the backend catalog uses as
`bpmn_identifier`, for example
`m8flow-core-examples/conditional-approval-poc`. Process instance links
in the m8flow UI then resolve to the deployed model.

Users from a shared m8flow Keycloak realm can be scoped to one tenant by
storing the realm issuer in `user.service` and the tenant ID and slug in
`realm_identifier` and `external_org_id`.

## Ship your application with its dependencies

m8flow-core is licensed under the Apache License 2.0. Two of its
dependencies are licensed under the GNU Lesser General Public License:
SpiffWorkflow (LGPL-3.0-or-later) and, with the `postgresql` extra, psycopg
(LGPL-3.0). Installing them with pip or uv from PyPI places no extra
obligations on m8flow-core.

If you redistribute them inside your own artifact, such as a container image,
a frozen executable, or a vendored wheel directory, you take on the LGPL
conditions for that artifact. In practice:

- Include the GPL-3.0 and LGPL-3.0 license texts, and keep each package's own
  license files.
- Keep the libraries replaceable. Shipping them as ordinary installed Python
  packages satisfies this.
- Make the source of those libraries available, or include a written offer
  to provide it.
- If you modify SpiffWorkflow or psycopg, release your modifications under
  the LGPL.

The psycopg-binary wheels also bundle native libraries, such as libpq and
OpenSSL, under their own licenses. The [NOTICE](../../NOTICE) file lists the
dependencies with notable obligations. This section is guidance, not legal
advice.

## Related pages

- [Run timers and scheduled retries](run-timers-and-retries.md)
- [Call external services from service tasks](call-external-services.md)
- [Customize authorization](customize-authorization.md)
- [About the architecture](../explanation/architecture.md)

## Embed compensation workflows

Use the same start, claim, complete, scheduler, and lifecycle APIs for
compensation. Query progress with `GetProcessInstanceCompensationsQuery`.
Compensation failures remain in your transaction: catch
`ServiceTaskExecutionError` or `CompensationExecutionError` and commit when you
want to retain the failure for retry. Rolling back discards undo completions
from that transaction. Configure connector deduplication with the compensation
idempotency metadata. See [Run compensation handlers](run-compensation.md).

## Supply decisions from several DMN documents

By default a definition carries one DMN document, and each Business Rule Task
can call only the first decision in it. To let tasks call any decision in any
of a model's DMN documents, supply *decision sources*: a mapping from each
called decision id to an `api.DecisionSource` that holds the DMN document
defining it.

1. Pass the mapping as `decision_sources` to
   `ImportBpmnProcessDefinitionCommand`. Import fails with
   `api.DecisionResolutionError` when a called decision has no source, so a
   broken model fails before its first start.
2. Install a resolver with `api.set_default_decision_source_resolver`, or
   `api.decision_source_resolver_scope` for one block. Core calls it whenever it
   builds a workflow from a stored definition: starts, timers, signals,
   conditional starts and call activities. Return the same mapping as at
   import, or `None` to keep the single-DMN path.
3. Install the resolver in every process that builds workflows, such as the
   web application and the scheduler worker. If the resolver is installed when
   you import, you can leave out `decision_sources`: core asks the resolver and
   validates its sources at import. For a definition imported with
   decision sources, a process without a resolver, or a resolver that returns
   `None`, fails the build with `api.DecisionResolutionError`. It never runs
   the rules as no-ops.

Decisions inside embedded and event subprocesses resolve the same way. A
call-activity child takes its own sources through
`CallActivityDefinition.decision_sources`. Once one process in a workflow uses
decision sources, every parent and child that calls a decision must supply it
through its own sources or its own DMN, or the start fails with
`api.DecisionResolutionError`. Processes in one workflow can
share a decision when they supply the same DMN document for it; the same
decision id from a different document fails with `api.DecisionResolutionError`.
Running
instances keep the decision tables they started with, so changing a source
affects new instances only. See [Decision sources](../reference/api.md#decision-sources)
for the full contract and what is unsupported.

## Deliver signals

Hosts that distinguish drafts from deployed releases can import with
`activate_signal_starts=False` and use `reconcile_signal_start_definitions`
in the deployment transaction. Publish all active definition IDs together
for the model. Pass an empty collection to retire the model's Signal Starts.

BPMN signal throws publish durably in your transaction and deliver locally
immediately. Run `api.execute_command(session,
api.RunSignalDeliveriesCommand(tenant_id=tenant_id))` in a host-owned loop to
reach other instances and Signal Starts. Restrict runner access to trusted host
code and validate the tenant before dispatch. Use one runner per tenant and
commit the runner transaction. See [Publish signals](publish-signals.md) for
external publication, idempotency, payloads, retries, and suspension behavior.

If Signal Starts can invoke external Call Activities, supply the host's
tenant-scoped `call_activity_resolver` to the delivery command. The resolver
receives the same parent and tenant context as manual process initialization.
Importing or reconciling signal definitions does not require resolving those
external calls.

Timer Starts likewise import without resolving external Call Activities. Pass
that same tenant-aware resolver as `call_activity_resolver` to
`api.run_due_scheduler_jobs` so the scheduled occurrence can initialize its
parent workflow and resolve the called process.

## Correlated collaboration delivery

BPMN property retrievals and receiver bindings can refine selection inside a
shared collaboration group. Use `CorrelateMessageCommand` with
`collaboration_correlation_key` or `process_instance_id` for external delivery
to an existing wait. Both internal and external delivery preserve tenant
isolation and the existing command authorization contract. See
[correlate messages](correlate-messages.md#correlation-in-collaborations) for the
expression contract and [the runnable example](run-the-examples.md).

## Supply persistent Data Stores

Implement `api.DataStoreProvider.read(context)` and
`write(context, value, expected_version)`. Read an absent `(context.tenant_id,
context.store_key)` as `api.DataStoreSnapshot({}, 0)`. Atomically insert or update
that tenant-qualified key only when the revision matches, returning the new
snapshot; raise `api.DataStoreConflictError` otherwise. Perform every read and
write through `context.session`. Every write must participate in its current
transaction and the core's active output savepoint. Never open an independent
session or connection, persist to an external store, or commit or roll back
inside the provider. The core cannot undo writes made outside that transaction.

Store reads and outputs must be strict JSON documents; read and write-response
revisions must be non-negative integers, excluding booleans. A successful write
must return a revision strictly greater than `expected_version`; increases
greater than one are allowed.
Invalid provider reads raise `api.DataStoreExecutionError` before task scripts
execute. Writes execute within the workflow transaction, with all outputs from
one task sharing a savepoint.
An invalid write response raises `api.DataStoreExecutionError`, rolls back all
outputs from that task, and leaves its observed revisions unchanged.

Register your factory at application startup:

```python
api.set_default_data_store_provider_factory(DatabaseDataStoreProvider)
```

A model using `dataStore id="ds"` loads its document into the `ds` script
variable through an input association and persists it through an output
association. See `examples/persistent_data_store.bpmn` and the API reference.
