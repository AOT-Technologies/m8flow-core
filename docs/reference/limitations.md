<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Limitations

m8flow-core is a workflow core, not a full m8flow or SpiffArena
replacement. This page lists what it doesn't do yet, so you can plan around
it. Each section names what's covered and what's missing.

## What's covered

The library covers the following:

- Importing BPMN and DMN definitions
- Starting process instances from stored definitions
- Building human task worklists, and claiming and completing tasks
- Lane and fallback-group task assignment with host-marked service accounts
- Storing task payloads as process metadata, and reading metadata and event
  history
- Suspending, resuming, erroring, retrying, and terminating process instances
- Timers and scheduled retries, through a scheduler loop you run
- Synchronous service tasks through pluggable connectors
- Tenant membership checks and command permissions for the main workflow
  commands
- Caller-owned transactions through a `Session` or `Connection`

## Idempotent process starts

`start_key` guarantees one process instance per tenant, host-supplied caller,
process model, and key. A caller is required when a key is supplied and should
remain stable across client replacement. A repeated request in that scope with
the same digest returns the stored instance. `execution_started_at`
marks when workflow execution may have begun. If it is set while workflow state
is missing, the start can still be initializing or may have been interrupted.
The instance may still have status `not_started`. Core returns it without
running the workflow again; hosts should surface the start as pending or
indeterminate, then investigate before recovery. Core does not determine
whether an external step completed before a crash and has no automatic recovery
command for this state.

Signal, message, compensation, and multi-participant collaboration starts keep
their instance and workflow work in the caller's transaction. If that
transaction rolls back, the instance is removed and an external call made by a
workflow step can be repeated by a later start.

On SQLite, process starts use the caller's transaction because SQLite cannot
commit an independent writer while that transaction is open. If a start raises
a task execution error, catch it and commit to keep the failed workflow state
available for retry; rolling back removes the instance and its failure state.
Use one process-start worker with SQLite; concurrent keyed starts are covered
on PostgreSQL.

## Authorization

The library checks tenant membership and command permissions for
`process_definition.import`, `process.start`, task assignment and completion,
`process.suspend`, `process.resume`, `process.retry`, and `process.terminate`.
Grants target exact resources, such as one process model,
or a whole resource type or tenant.

Missing:

- **Permission checks on the rest of the API.** Creating a process instance,
  initializing a workflow, upserting metadata, recording events, erroring an
  instance, and every query have no command permission check. Command keys for
  the first five (`process.create`, `process.initialize_workflow`,
  `process.metadata.upsert`, `process.event.record`, and `process.error`)
  exist in the authorization module, but no command enforces them yet. Calls
  that take a `user_id` still check tenant membership.
- **Separate workflow and tenant administration.** The `admin` role is one
  coarse workflow operator role. It doesn't separate process administration
  from tenant identity and policy administration.
- **Rules that span resources.** A grant names one resource, so there's no
  built-in way to say "only Finance lane members may complete this task" or
  "only admins of process model X may terminate its instances". Terminate
  checks the instance, not its model. You can write these as a
  [custom policy](../how-to/customize-authorization.md#add-a-custom-policy).

## Service tasks

Service tasks run synchronously through registered connectors, including the
`m8flow-connector-proxy` adapter. A failure on start, timer wake-up, or retry
is saved durably and can be retried.

Missing:

- **Independent recovery writes for signal workflows.** Signal-bearing
  workflows keep service failures, publications, and receipts in the caller's
  transaction. Commit a failure state to retain it; rollback restores all of
  them together.
- **Durable failures after task completion.** A service task that fails after
  `CompleteTaskCommand` shares your transaction, so a rollback undoes the
  failure state too.
- **Backoff policies.** A failed call can be retried, but there's no built-in
  policy such as "retry in 30 seconds, then 2 minutes, then 10 minutes".
- **Dead-letter handling.** There's no operator flow that stops automatic
  retries after too many failures and sends the instance to a manual recovery
  queue.
- **Asynchronous connectors.** A connector must finish within the call. There's
  no way for it to start external work, return a correlation ID, and resume
  the workflow when a callback arrives.

## Timers and scheduling

Timer start events, ISO 8601 and Camunda-style cron recurring `timeCycle` timer
starts, intermediate timers, interrupting boundary timers, and scheduled retries
are stored as scheduler jobs. Your application runs them with
`run_due_scheduler_jobs`, inline or from Celery.

Cron timers use UTC. The `L` modifier in the day-of-week field is unsupported
and fails BPMN import with a validation error. The Camunda year field supports
1970 through 2199.

Missing:

- **Same-instance multi-worker coordination.** Workers avoid claiming the
  same scheduler job on databases with row-level skip-locked support, but
  distinct jobs that mutate one process instance aren't serialized together.
  SQLite ignores those locks, so use one poller with SQLite.
- **A library-owned Celery dispatcher.** The repository has a Celery example,
  not a supported Celery integration.
- **Reminder and escalation jobs.** Boundary-timer timeout paths work, but
  there's no general reminder or escalation job type.

## User management

The library checks users against tenant membership but doesn't manage them.

Missing:

- Commands to create, update, delete, and deactivate users
- Group and role management, beyond `ensure_v1_role`
- Profile synchronization from an identity provider
- Account lifecycle hooks and provisioning or offboarding workflows

## Tenant management

Tenants exist in the schema, but there are no commands to manage them.

Missing:

- Commands to create, update, suspend, and delete tenants
- Tenant-level configuration
- Realm and bootstrap provisioning
- Tenant administration for identity mapping and policy assignment

## Messaging and correlation

The library supports direct modeled Message Flows between top-level Message
Events in executable pools of the same collaboration definition. Delivery uses
the scheduler and each participant's stored workflow state. A DMN-only snapshot
difference does not prevent participants from exchanging messages. Intermediate
catches use the shared collaboration group key and can refine recipient
selection with modeled BPMN correlation properties.

The library supports tenant-scoped BPMN signal publication. Hosts run one
signal delivery loop per tenant; multi-worker signal delivery and external
broker delivery are not supported. See [Publish signals](../how-to/publish-signals.md).

In single-process and collaboration definitions, supported BPMN catches
accept synchronous external delivery by a modeled correlation key. Collaboration
waits also require a group selector or explicit instance ID. In a single-process
definition, a non-instantiating Receive Task can receive external delivery with
or without a modeled key. Uncorrelated delivery requires exactly one waiting
task. Instantiating Receive Tasks and Receive Tasks after event-based gateways
are unsupported. See
[Correlate external BPMN messages](../how-to/correlate-messages.md).

Missing:

- **Signal starts for collaboration participants**. Signal starts are supported
  for single-process definitions.
- **Other executable endpoints**, such as send and receive tasks and
  cross-pool messages to catches inside ordinary subprocesses. Message
  boundary events and top-level message event subprocesses are supported.
- **External message starts** and **buffered external delivery** to catches
  that only start waiting after the message arrives.
- **Webhook and event-bus transport**. The host calls the core API to
  deliver an external message.
- **Camunda business-key and REST compatibility**.
- **Outbound delivery** of thrown messages and signals to email, Kafka, or
  other subscribers.

## Advanced BPMN coverage

Call activities are supported through the host-supplied resolver described in
the [API reference](api.md#initializeprocessinstancefromdefinitioncommand).
Standard single-source call-activity data associations are supported. A
direction without associations retains transitional implicit variable transfer;
strict no-mapping behavior is deferred. Association assignments and
transformations, plus Camunda call-activity extensions, are not supported.
Sequential and parallel multi-instance activities, including user tasks, are
covered too; see [BPMN support](bpmn-support.md#supported-elements).
The following BPMN features aren't tested in the library:

- **Event subprocesses**, triggered by events inside a running parent process,
  often for cancellation or exception handling. Timer, conditional, signal,
  Multiple and Parallel Multiple starts (interrupting and non-interrupting),
  plus error and escalation event subprocesses, are covered. See
  [Messaging and correlation](#messaging-and-correlation) for message starts
  inside a running process. A condition is checked between steps, so a value
  that turns true and back to false within one automatic run isn't seen.
- **Advanced compensation combinations.** Boundary handlers and scoped
  throws and end events are supported, as is Transaction cancellation.
  Inline compensation event subprocesses in completed regular embedded
  subprocesses are supported. Root-process inline handlers, recursive throws
  inside inline handlers, other event-subprocess combinations, loops,
  multi-instance activities, call activities, nested Transactions inside a cancellable
  Transaction, or automatic compensation from BPMN errors are rejected. See
  [Run compensation handlers](../how-to/run-compensation.md).
- **Errors raised by task code, in event subprocesses.** A script's
  `raise BpmnError("INSUFFICIENT_FUNDS")` or a connector's coded failure is
  caught only by a matching error boundary. Error event subprocesses catch
  errors thrown by the model, such as by an error end event, but not these.
- **Other non-interrupting events**, beyond the tested timer and signal forms.
- **Conversations and Choreographies.** These modeling-only views aren't
  executed: the parser ignores Conversation, Sub-Conversation, Call
  Conversation, Conversation Link and Choreography elements, and message
  correlation reads only correlation keys placed directly on the
  collaboration, not ones nested in a Conversation. Hosts should reject them
  so modelers aren't misled.

Each event-based gateway supports at most one timer catch branch; models with
multiple timer branches on the same gateway are rejected. This limit does not
apply across separate gateways or to independent timer catches.

Exclusive event-based gateways cover signal races with another signal, a timer,
or a message flow from another pool in the same BPMN diagram. External message
correlation and Receive Tasks behind these gateways, parallel/instantiating
gateways, and Multiple/Parallel Multiple events outside the supported
top-level signal starts and event subprocess starts remain outside the
supported contract. Queued event publication timestamps do not override
runtime consumption order.
An overdue timer has no priority over a signal published after its deadline:
if timer processing is delayed and the runtime consumes that signal first,
the signal wins. Once the timer is consumed, later signal delivery cannot win.

## Operations and observability

Missing:

- Search and filter APIs for workflow history
- Audit trails for administrative actions
- Metrics and tracing hooks, including scheduler lateness and backlog metrics
- Job and process dashboards
- Replay and recovery commands

## Sample app gaps

The [sample app](../explanation/sample-app-integration.md#integration-findings)
found two read operations that the public API doesn't offer, so it reads the
ORM models directly:

- Listing a tenant's stored process definitions
- Loading one work item by ID

## Related pages

- [BPMN support](bpmn-support.md)
- [Public API reference](api.md)

## Compensation recovery boundary

Restart skips committed handler completions. Compensation does not independently
commit progress, including failed handlers; callers must catch and commit a
failure to retain that recovery point. External side effects before an uncertain
commit can repeat and need connector idempotency. Existing single-poller and
single-instance-writer constraints still apply. There is no multi-worker
coordination or automatic retry/backoff policy for compensation.

## Collaboration correlation expressions

Collaboration receivers support complete BPMN correlation keys, properties,
subscriptions and bindings alongside the shared collaboration grouping key.
Relative paths and explicitly marked or inherited Python expressions are
supported. See [message correlation](../how-to/correlate-messages.md#correlation-in-collaborations).
This does not expand conversation/choreography routing or external message-start
instantiation. Existing supported collaboration message destinations remain the
boundary of this feature.

## Persistent Data Store boundaries

Data Stores require an explicitly registered provider. The core ships the BPMN
adapter and serialization, but no default database implementation or store
administration API. Documents accept strict JSON values only. There are no
record-level operations or automatic conflict retries. Deleting process models
or instances does not delete a host's shared store documents. New snapshots
containing stores require a core build with the Data Store serializer.

Providers must use `context.session` and its current transaction and savepoint,
without committing or rolling back. Independent sessions, connections, and
external stores are unsupported: the core cannot roll back their writes when
another output from the same task conflicts or returns an invalid revision.
