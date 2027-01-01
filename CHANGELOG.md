<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Changelog

All notable changes to m8flow-core are recorded in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Each release
lists its changes under **Added**, **Changed**, **Deprecated**, **Removed**,
**Fixed**, and **Security**. Versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html); the
[versioning policy](docs/reference/versioning.md) defines the public contract
and what each version part means.

## [Unreleased]

### Changed

- **Behavior change:** `CorrelateMessageCommand` with a `process_instance_id`
  now raises `InvalidStateError` instead of `NotFoundError` when that instance
  is suspended, in error, ended, or not waiting for the message. An unknown
  instance, another tenant's instance, and a wrong definition, group, or key
  value still raise `NotFoundError`. This also applies to Receive Tasks, keyed
  catches, and collaborations.
- **Behavior change:** Users named in `lane_owners` no longer join the tenant's
  lane group, at import or when a task runs. They own the tasks they are named
  for and stop receiving every later task in that lane. Existing group
  memberships are not removed: prune them from your directory sync, or add
  users to the lane group yourself if you relied on the enrolment. A named
  owner who is active in another tenant when the task runs is skipped, and
  `assign_pending_tasks_for_user` no longer adds them later unless they are in
  the lane group. The same goes for an owner named in the definition when a
  script's `lane_owners` leaves out their lane. Reassigning to, or takeover by,
  a named owner still needs no `task.reassign_cross_group`.
- **Behavior change:** An error end event that nothing catches now puts the
  process instance into error, like any other uncaught error. Before, it ended
  its path and the instance could still complete. Models that relied on this
  need a matching error boundary or error event subprocess, or a plain end
  event. Uncaught escalations are still ignored.
- **Behavior change:** Connector proxy errors no longer include the response
  body in their message. It is on `ServiceTaskExecutionError.response_body`.
- An error always interrupts the activity or scope that catches it, as BPMN 2.0
  requires: `cancelActivity="false"` on an error boundary and
  `isInterrupting="false"` on an error start event are ignored.

- **Behavior change:** Overdue recurring cron timers inside a running process
  (intermediate catches, boundary timers, and event-subprocess timer starts)
  fire once, then calculate the next boundary from the current time. Missed
  boundaries are skipped instead of replayed in one scheduler job. Top-level
  cron timer starts still catch up each missed occurrence.

- Documented cron timer-start catch-up behavior: every missed scheduled fire
  creates its own occurrence and process instance, so a long scheduler outage
  can leave a backlog.

- Runtime re-materialization now keeps an active claim on a task that is
  still ready, in every process instance and not only collaborations. Before,
  advancing one parallel branch dropped the claim on a sibling task. A closed
  task that becomes ready again still returns to `READY` without an owner.

- Direct and scheduled process retries now reject isolated failed Script Tasks
  in workflows without Data Stores or managed messages. These failures require
  a positive `m8flow:manualRetries` allowance and an available task retry; once
  that allowance is disabled or exhausted, terminate the instance.

- **Behavior change:** `TerminateProcessInstanceCommand` accepts an instance in
  `error`. Before, it raised `InvalidStateError`, so an errored instance that
  couldn't be retried stayed in `error` for good.

### Added

- Single-process definitions now accept Intermediate Message Catch Events,
  Message Boundary Events, and message event subprocess starts without a
  correlation key. Deliver to them with `process_instance_id`; the message name
  alone raises `ValidationError`. No schema migration is required. A message
  event without a `messageRef` or in an unsupported place is now rejected with
  its name.
- Added an optional `business_key` to `CreateProcessInstanceCommand` and
  `InitializeProcessInstanceFromDefinitionCommand`, stored on
  `ProcessInstanceModel.business_key`. While an instance holds a key, starting
  the same process model with that key raises the new
  `DuplicateBusinessKeyError`, which names the holding instance. The key is free
  again once that instance is `complete`, `terminated`, or `cancelled`. Scripts,
  conditions, and service task parameters read it as `business_key`. Added
  `normalize_business_key`. A key can't be changed later, and a database trigger
  enforces that. Keys need PostgreSQL or SQLite. Adds the
  `process_instance_business_key` migration; existing instances have no key. See
  [Business keys](docs/reference/api.md#business-keys).
- Error event subprocesses catch errors raised by task code: a script's
  `BpmnError` and a connector's coded failure.
- Connector proxy timeouts have the error code `ConnectorTimeout`, so error
  boundaries and error event subprocesses can catch them.
- The failed task and the event that caught its error keep the error's code,
  message, time and source task. The error variable of an error end event
  receives `code` and `message` when no `payloadExpression` is set.
- `CompleteTaskCommand.task_data` and
  `InitializeProcessInstanceFromDefinitionCommand.start_data` take typed values
  that enter process data unchanged, at any length. `task_payload` and
  `submission_metadata` still take text and convert it.

- Typed process and task-local variable indexing for open and completed tasks, with
  tenant/model allowlists and resumable backfill.

- Track when users claim tasks and add unclaim, reassignment, and takeover
  commands with tenant-scoped permissions and assignment history. Reassignment
  requires `task.reassign` and `task.override`, which the basic `admin` role
  holds. Owners release their tasks before reassignment, supervisors take over
  before completion, and conflicting claims raise `InvalidStateError`.

- Business Rule Tasks can use decisions from several DMN documents, and from
  documents that hold several decisions. A host passes `decision_sources`
  (decision id to `DecisionSource`) to `ImportBpmnProcessDefinitionCommand`, and
  installs a `DecisionSourceResolver` (`set_default_decision_source_resolver` or
  `decision_source_resolver_scope`) that supplies the same sources whenever core
  builds a workflow from the stored definition. `CallActivityDefinition` gains
  an optional `decision_sources` field for called processes; processes can
  share a decision from the same document. `InitializeProcessInstanceWorkflowCommand`
  gains one too. With neither it nor `dmn_xml`, the command uses the instance's
  stored definition like every other start. A `dmn_xml` passed to it is never
  replaced by a resolver's sources; passing both, or a `dmn_xml` for a definition
  imported with sources, fails with `DecisionResolutionError`. Missing, conflicting (one id from
  two different documents), chained (DRD) and non-table decisions fail with
  the new `DecisionResolutionError`, as does a build of a definition imported
  with decision sources when no resolver supplies them. So does an invalid table,
  including one in a subprocess, called process or compensation handler. An import without
  `decision_sources` asks the active resolver, and validates what it returns.
  A single `dmn_xml` document can't replace a decision that a call-activity
  child or parent registered from decision sources; that fails with
  `DecisionResolutionError` too. The same document may be shared between the
  two paths in either order, including a document with several decisions.
  Once any process in a workflow uses decision sources, every parent and called
  process must supply the decisions it calls, through its own sources or its own
  DMN. One that supplies neither now fails to start with
  `DecisionResolutionError`, where its Business Rule Tasks did nothing before.
  A re-import keeps a definition on decision sources unless it passes
  `source_dmn_xml`. Without decision sources, every definition runs
  exactly as before, including the single `source_dmn_xml` document and the
  no-op engine when a definition has no DMN.
- Added the opt-in `commit_attempt` option to `RetryFailedTaskCommand` and
  `retry_failed_task`. It commits the attempt and its lifecycle event before the
  task runs, so a rollback or crash after an external call cannot restore the
  used retry allowance. The default still leaves every write in the caller's
  transaction. The option rejects SQLAlchemy transaction context-manager
  blocks before committing, so callers do not leave a closed managed
  transaction with a stranded attempt.

- Added `CancelProcessInstanceCommand` and `cancel_process_instance` to cancel
  an active instance with undo (a suspended one must be resumed first): the main flow stops and the
  compensation handlers of completed work run newest first. Added the
  `cancelling` (active) and `cancelled` (terminal) statuses, the
  `process_instance_cancel_requested` and `process_instance_cancelled` events,
  and the `process.cancel` permission (`PROCESS_CANCEL_COMMAND`), granted to the
  V1 `admin` role. A failed undo step recovers with `RetryProcessInstanceCommand`
  and still ends `cancelled`. Terminate refuses a `cancelled` instance and
  otherwise works as before. No schema change.
- Added `RetryProcessInstanceCommand.compensation_only` (default `False`). With
  `True`, the retry runs only when a compensation handler failed, and raises
  `InvalidStateError` otherwise.

- Added `RetryFailedTaskCommand` and `retry_failed_task` for bounded, audited
  retries of one failed Service Task or Script Task run in its existing process
  instance, plus `GetTaskRetryAvailabilityQuery` for authorization-aware
  availability, remaining retry counts, and safe attempt history
  checks against the current workflow state. Called-process tasks use the retry
  policy from their own BPMN, including when task IDs overlap with the parent.
  Accepted retries record `process_instance_retried`. Added the
  `m8flow:manualRetries` BPMN extension, the `manual_retry_limit_for_task`
  helper, and `task_retry_attempt` migration for durable attempt history.

- Camunda-style cron expressions for BPMN `timeCycle` timers, with UTC schedule
  calculation and durable recurrence state.
- Top-level Multiple and Parallel Multiple Signal Starts, durable partial
  progress, and a host API for activating published Signal Starts.
- Public persistent Data Store provider contract, tenant/session binding, BPMN
  associations, snapshot serialization, atomic outputs, and stale-write errors.
- Conditional start events placed directly in a process or pool start an
  instance when their condition over the process model's facts turns from
  false to true, per key, with the `key`, `singleActive`, and `holdFor` options
  on `m8flow:conditionalStart`. New functions write and read facts
  (`write_process_model_facts`, `list_process_model_facts`,
  `list_process_model_fact_log`, `prune_process_model_fact_log`), activate a
  release's starts (`reconcile_conditional_starts`, `list_conditional_starts`),
  and poll connectors for facts (`save_fact_source`, `list_fact_sources`,
  `delete_fact_source`). Scripts write facts with `set_fact`. Migration
  `conditional_start_watcher` adds five tenant-owned tables, and the scheduler
  runs three new job types. See
  [Start processes when a condition becomes true](docs/how-to/start-processes-on-conditions.md).

### Fixed

- A Business Rule Task whose `calledDecisionId` has surrounding whitespace, for
  example from a pretty-printed BPMN file, now finds its decision. Before, it
  failed to start with "No DMN Diagram available" naming a decision that the
  DMN does define.
- Starting several instances at the same moment on a new database no longer
  fails with a unique violation on `json_data`.
- An instance that is terminated or cancelled while a start or a process retry
  is still running it stays ended, and the start or retry raises
  `InvalidStateError`. Before, saving the run brought the instance back.
- Timer Start definitions with external Call Activities now import and schedule
  without resolving child processes. Scheduled timer occurrences accept a
  tenant-aware Call Activity resolver and roll back partial starts on failure.
- BPMN files with one executable pool next to black-box or non-executable pools
  import as single-process definitions again. Before, import required a Receive
  Task or a correlated message in the executable pool. Message events, Receive
  Tasks and correlation subscriptions in non-executable processes are no longer
  validated, and their conditional start events are no longer registered.
- BPMN errors go to the nearest matching catcher whoever raises them. An outer
  boundary no longer beats a nearer event subprocess, a multi-instance
  sub-process's boundary catches an error end event inside it, and a boundary no
  longer catches an error from another boundary's path.
- An error or escalation handler that throws its own event again passes it
  outward instead of starting itself without end.

- Stored metadata no longer overwrites newer process data. Before, every task
  completion and compensation retry wrote all submitted values back, undoing
  changes made by scripts and call activity mappings. Event subprocesses started
  from the old values too. Each stored value now reaches a branch once, and a
  join, loop or event handler keeps the newest version of a submitted value. An
  instance started on an earlier version applies its stored values one last
  time per branch. Submitted text over 255 characters is cut in metadata instead
  of failing on PostgreSQL.

- Retrying a process gives each failed task the stored values it has not
  received, even when another branch already has them.

- Task variable search configuration rejects malformed or DTD-bearing BPMN XML
  with `ValidationError` and preserves existing allowlists and indexed values.

- Invalid timer-start `timeCycle` values now fail during BPMN import with a
  typed `ValidationError` and guidance for supported ISO 8601 and cron formats.

- Signal definition import and registry refresh now discover signals without
  resolving external Call Activities. The signal delivery runner accepts an
  optional tenant-aware Call Activity resolver so Signal Starts can execute
  their called child processes. Legacy Signal End recovery matches the owning
  process scope as well as the event ID, preserving plain End Events in called
  children that reuse the same ID.
- A timer that fires while its instance is completing a task, being terminated,
  or being cancelled no longer deadlocks with that command on PostgreSQL. Every
  command, and every message and signal delivery, now locks the instance's
  scheduler jobs before the instance, as the scheduler does.
- Suspend, resume and error now wait for a command that is still ending the
  same instance, then refuse it. Before, on PostgreSQL, they could overwrite
  `cancelled` or `terminated` when the workflow had no compensation, signals or
  messages, which left an active instance with no open tasks.
- When a human undo task's own script fails, the undo run is now recorded as
  failed and the instance moves to `error` with a recovery point, so a retry
  reopens the task. Before, `CompleteTaskCommand` raised `WorkflowTaskException`
  and recorded nothing; it now raises `CompensationExecutionError`.
- A task keeps its `ended_at` once it has ended. Before, every later save, and
  terminating or erroring the instance, moved it to the time of that change.
- Retrying an errored instance no longer clears `completed_by_user_id`,
  `actual_owner_id`, and `claimed_at` on work items that were completed or
  cancelled before the failure.

- Persist retryable Script Task failures that happen while advancing after a
  human task is completed, including the failed workflow state and event.

- Cron timer-start occurrences now fire their selected start event once instead
  of advancing repeatedly from the forced 1970 due marker. The recurring
  scheduler remains responsible for the next cron boundary.

- Non-instantiating Receive Tasks now register durable external-message waits,
  with optional per-message BPMN correlation keys and task-level payload
  variables. Models with one executable receiver and a black-box sender import
  as single-process definitions. The tenant-scoped message maintenance command
  also upgrades compatible legacy Receive Task snapshots using the BPMN version
  recorded on the instance and reports skipped legacy waits when the historical
  BPMN is unavailable. It preserves workflow progress and supports called
  processes when the original child BPMN is supplied. Import reports incomplete
  correlation and rejects unsupported Receive Task start and collaboration
  configurations.

- Reject parallel and instantiating event-based gateways during BPMN import
  and initialization with a `ValidationError` naming the gateway.

- Reject event-based gateways with multiple timer catch branches during BPMN
  import and initialization instead of scheduling only the first timer. Restoring
  an unsupported gateway also fails explicitly. Each separate gateway may still
  have its own timer.

- Exclusive event-based gateways now schedule nested timers and receive modeled
  cross-pool messages. Modeled message flows select their exact gateway catch
  even when messages share a display name. Gateway races consume only
  the first event, cancel competing outcomes and retire losing signal listeners
  and timer jobs, including after workflow restoration. External message
  correlation after event-based gateways remains unsupported.
  Arbitration uses runtime consumption order: a signal published after the
  timer deadline can win if delayed timer processing has not consumed the timer.
  Gateways inside re-armed event subprocess handlers retain their own timer
  activations after the handler's start timer has fired.
  The scheduler retires queued modeled messages for a resolved activation so
  they cannot win a later loop iteration, including after a restart.

- Embedded compensation event subprocesses now compile as private undo handlers,
  register on parent completion, and execute with occurrence-specific snapshots.
  Journal recovery, human/timer waits, retry, and caller-owned transactions are
  preserved. Termination also closes handler work items created after the
  instance task collection was loaded. A mixed compensation start reports the
  offending event and requires exactly one compensation event definition.

- Clarified that Data Store providers must use `context.session` and its current
  transaction and savepoint, without independent persistence, commits, or
  rollbacks, for atomic rollback of all outputs from a task.

- Data Store write responses now reject invalid, unchanged, or decreasing revisions
  inside the task output savepoint, rolling back all outputs before observations
  can be updated.

- Data Store provider reads now reject non-JSON documents and invalid revisions
  before recording observations or exposing values to task scripts.

- An interrupting timer event subprocess now cancels the rest of its scope, and
  every timer event subprocess runs with its scope's current data instead of the
  data the scope started with.
- A timer event subprocess that never fired no longer keeps its scope, and so
  the instance, waiting after the scope's own flow has finished.
- Resuming a suspended instance restores its waiting status and its timer job,
  so its timers fire again.

- Collaboration imports now accept caller-owned `process_xml_digest` values,
  allowing hosts to deploy independent models and releases with identical BPMN
  source. Imports still default to the source SHA-256 and reject conflicting
  source or model ownership when a deployment identity is reused.

- Historical migration stamps are adopted only after validating column types,
  nullability, check and unique constraints, foreign-key behavior, and required
  lookup indexes, including column order and full-table coverage. Invalid schemas
  retain their original stamps and data. Unexpected columns and CHECK,
  foreign-key, or uniqueness restrictions are rejected, including partial and
  expression unique indexes. Equivalent constraint names and primary-key
  uniqueness remain valid; additional non-unique indexes are allowed.

- Signal subscriptions now include signal definitions nested in event-based
  gateways, allowing local and queued publications to reach their catch events.
  Long signal names keep hashed subscription keys within the database column
  limit while preserving the catcher activation identity.
- Recurring timer start schedules now enqueue uniquely keyed occurrences and
  advance from the original `timeCycle` cadence independently of process
  execution. Process creation and occurrence completion share the caller's
  transaction, preventing duplicate instances on retries. Failed automatic
  script and service tasks consume their occurrence while preserving the
  errored instance.

### Added

- BPMN correlation keys, properties, subscriptions and bindings now select
  collaboration recipients within their shared group. Retrieval and binding
  expressions support explicit/inherited Python in addition to legacy paths.
  Internal jobs persist payloads and evaluated correlation digests across retries.
  External delivery accepts `collaboration_correlation_key` or an explicit instance.
  A process can mix keyed and unkeyed catches for different messages.
- Starting a conditional-only process by hand. A process whose only start
  events are conditional can now be started from its start data
  (`submission_metadata`) as well as by the condition watcher. The conditions
  are checked before the instance is created, an unset variable counts as
  false, and data that meets no condition raises the new
  `StartConditionNotMetError` without creating an instance. With several
  conditional starts the process starts when any condition holds, and only
  once when several hold; the others are cancelled, and a condition that fails
  to evaluate raises `ValidationError`. Surrounding whitespace in a condition
  is ignored. `InitializeProcessInstanceWorkflowCommand` applies the same check
  to the instance's metadata. Collaboration participants whose only start
  events are conditional are still refused with
  `CONDITIONAL_START_ONLY_MESSAGE`.
- Standard BPMN call-activity input and output data associations with isolated
  directional mappings, persisted across child waits. Directions without
  associations retain the transitional implicit variable behavior; migration
  to strict no-mapping semantics is deferred.
- Conditional, Multiple and Parallel Multiple event subprocess starts,
  interrupting and non-interrupting. Conditions are checked after every step and
  start a handler on each false-to-true change; Parallel Multiple progress is
  stored with the instance.
- External correlation for Intermediate Message Catch Events through
  `CorrelateMessageCommand`. BPMN bindings and retrieval paths form composite
  keys. Delivery receipts are durable and idempotent within each tenant.
- Message Boundary Events and message event subprocess Start Events, both
  interrupting and non-interrupting, receive messages through
  `CorrelateMessageCommand` and as collaboration Message Flow targets.
  Subscriptions survive suspend/resume and restarts. Event subprocess handlers
  start from the scope's current data, and no new handler starts once an
  interrupting handler runs or the parent scope is completing.
- BPMN Transaction cancellation stops active work and timers, runs recorded
  compensation handlers, and follows the attached cancel boundary event once.
  `validate_compensation_bpmn` lets hosts check supported forms before saving.
  See [Cancel a Transaction](docs/how-to/run-compensation.md#cancel-a-transaction).
- [Publish a release](docs/how-to/publish-a-release.md#withdraw-or-replace-a-release)
  now covers yanking a broken version from PyPI, marking it on GitHub and in
  the changelog, and replacing it with a patch release.
- A [FAQ](docs/reference/faq.md) with short answers and links to the full
  docs.
- CI uploads test coverage from `main` to Codecov, and the README shows a
  coverage badge. The PyPI badge now reads the latest version from PyPI.
- BPMN collaborations deploy multiple executable pools from one file. Modeled
  messages start or resume a participant through the tenant-scoped scheduler.
  Run `alembic upgrade head` before starting the updated runtime
  and scheduler pollers.
- Alembic revision `m8f_merge_runtime` joins the collaboration and compensation
  migration branches without changing either history.
- Alembic revision `m8f_instance_definition_tenant` prevents instances from
  referencing a BPMN definition owned by another tenant.
- Alembic revision `m8f_instance_process_tenant` prevents instances from
  referencing a BPMN process owned by another tenant.
- Task code can raise a BPMN error that an error boundary event catches, for
  models migrated from Camunda 7. Scripts call
  `raise BpmnError("CODE")`. Connectors raise
  `ServiceTaskExecutionError(..., error_code="CODE")`, and the connector proxy
  client sets `error_code` from the proxy's reply, such as `HttpError404`. The
  nearest matching boundary cancels the task and takes over. Without a
  matching boundary the task fails as before, and other Python exceptions are
  never caught as BPMN errors.
- Multi-instance runtime values. Each iteration sees `loopCounter` (zero-based,
  as in Camunda 7), `nrOfInstances`, `nrOfActiveInstances` and
  `nrOfCompletedInstances`, and a `completionCondition` can use them.

### Changed

- Explicit acceptance criteria now document exclusive event-based gateway
  arbitration by runtime consumption order and the one-timer limit per gateway.
  Regression coverage verifies independent timers and signal subscriptions on
  concurrent gateways across restarts.

- Message correlation no longer reads correlation keys nested inside a
  `conversation`; put them directly on the `collaboration`. Conversations are
  modeling-only and are otherwise ignored.

- Message and compensation migration revisions now use `message_correlation`
  and `compensation_journal`. Updated migration tooling translates legacy
  stamps transactionally without replaying DDL; update host migration tooling
  alongside core before adopting these names. Schema operations are unchanged.

- CI runs the Python 3.13 and 3.14, macOS, and Windows test matrix on pull
  requests as well as on `main`.
- Release tags are GPG-signed. See
  [Set up tag signing](docs/how-to/publish-a-release.md#set-up-tag-signing).
- The Codecov upload runs in its own `main`-only job, so the job that runs
  pull request code no longer holds the `id-token: write` permission.
- The publish workflow attests build provenance in its own job, so the job
  that runs the tests no longer holds the `id-token: write` permission.
- SQLite engines created with `m8flow_core.db.build_engine()` enforce foreign
  keys on every connection. Process instance creation reports missing and
  out-of-tenant BPMN references as `NotFoundError`.
- Imports now reject BPMN collaborations with multiple pools but fewer than
  two distinct executable participant processes.
- Multi-instance iterations keep their input item, output item and runtime
  values to themselves; without an output mapping, their other variables still
  flow back. Parallel output collections now list results in input order, and
  an activity that runs again starts a new output collection instead of failing.
- `advance_process_instance_workflow` takes an optional `task_payload`, and
  `CompleteTaskCommand` passes it. A human task inside a multi-instance
  iteration applies its payload to that iteration only instead of recording it
  as process instance metadata, so one iteration's form values can't reach
  another. Other tasks record their payload as before.

### Fixed

- A `loopCardinality` multi-instance loop no longer fails with `NameError` when
  its output collection already exists (a SpiffWorkflow 3.2.0 bug).
- Error and escalation events now go to the nearest matching catcher.
  The walk starts in the thrower's scope and moves out one scope at a time. In
  each scope its event subprocesses come first, then boundary events on the
  activity that hosts the scope. Before, SpiffWorkflow broadcast the event to
  every matching catcher in the process, so with matching boundaries at two
  levels the outer one won.
- Event subprocesses with an error or escalation start event now run only when
  a matching event is thrown. SpiffWorkflow parsed those start events
  as none starts, so the handler ran every time its scope started and caught
  nothing. The handler starts from the thrower's data. An interrupting one,
  the BPMN default, cancels the rest of its scope, including waiting user
  tasks; one with `isInterrupting="false"` runs beside the main path.
- An escalation that nothing catches is ignored and the flow continues, and an
  error end event that nothing catches ends its path like a plain end event.
  Neither puts the instance into an error state.

### Security

- `lane_owners` submitted from outside a process is now ignored: in a task
  payload (also inside a multi-instance iteration), start data, facts, or
  process metadata, including rows stored before the upgrade. Before, anyone
  completing a task could name the owners of later tasks, so a requester could
  approve their own request. Definitions and scripts still set `lane_owners`.
  If your application passed it as data, submit the user under another name and
  set `lane_owners` in a script. A running instance keeps owners it already
  took from such data until a script sets `lane_owners` again.
- Connector proxy calls and the Keycloak provisioning helper no longer follow
  an HTTP redirect to a non-http(s) URL such as `ftp://`. They also no longer
  carry handlers for `ftp:`, `file:`, or `data:` URLs.
- A malformed connector proxy or Keycloak URL such as `http://[::1` or
  `http://example.com:bad` now raises
  `ValidationError` or `KeycloakProvisioningError` instead of a bare
  `ValueError`.

## [1.0.0] - 2026-11-12

The first stable release, and the first under the name m8flow-core. Versions
0.1.x to 0.2.1 were untagged development builds named `m8flow-bpmn-core`, and
`1.0.0b1` to `1.0.0b3` were pre-releases on PyPI. This release changes the
package name, the public API, and the database schema, so upgrade the library
and m8flow together. To move from a 0.x build or a beta, follow
[Upgrade to 1.0](docs/how-to/upgrade-to-1.0.md), which lists every renamed and
removed name.

### Added

- Public in-process API in `m8flow_core.api`: separate commands and queries,
  `execute_command` and `execute_query` dispatchers that accept a
  caller-owned `Session` or `Connection`, and the `BpmnCoreError` error
  hierarchy.
- BPMN and DMN import, process instances, human task worklists with claim and
  completion, process metadata, event history, and lifecycle commands to
  suspend, resume, error, retry, and terminate.
- Tenant-aware command authorization with built-in `user`, `manager`, and
  `admin` roles and pluggable policies.
- Persisted scheduler jobs for timer start events, `timeCycle` timers,
  intermediate and boundary timers, and scheduled retries, run through
  `run_due_scheduler_jobs`.
- Synchronous BPMN service tasks through pluggable connectors, including an
  adapter for `m8flow-connector-proxy`.
- BPMN call activities through the tenant-aware `CallActivityResolver` API,
  and sequential and parallel multi-instance tasks.
- Durable, tenant-scoped BPMN signals. Intermediate and end throw events
  broadcast to waiting intermediate catch events, boundary events, event
  subprocesses, and signal start events, with a subscription index and
  idempotent delivery receipts. New names: `PublishSignalCommand`,
  `RunSignalDeliveriesCommand`, `GetSignalPublicationQuery`,
  `ListSignalDeliveriesQuery`, `run_signal_deliveries`, the matching service
  functions, and the `SIGNAL_PUBLISH_COMMAND` permission, granted to managers
  and admins. Alembic revision `l3m4n5o6p7q8` adds the four signal registry
  tables. See [Publish signals](docs/how-to/publish-signals.md).
- BPMN compensation: compensation boundary events, task and subprocess
  handlers, intermediate throw and end events, targeted compensation, both
  wait modes, and durable reverse completion ordering with nested scope
  isolation. New names: `GetProcessInstanceCompensationsQuery`,
  `get_process_instance_compensations`, `CompensationRecordModel`,
  `CompensationStatus`, and `CompensationExecutionError`. Connectors get a
  stable idempotency key, and failed undo handlers can be retried. Alembic
  revision `compensation_journal` adds the three compensation journal tables.
  See [Run compensation handlers](docs/how-to/run-compensation.md).
- The `work_item` table and `WorkItemModel` for human-task claim state, with
  claims that are safe under concurrency.
- `properties_json["initiator_lanes"]`, to route a lane's tasks to the user
  who started the instance, and `assign_pending_tasks_for_user`, to add
  potential owners after a directory sync.
- Support for Python 3.12, 3.13, and 3.14.
- A sample host application in `sample_app/` and runnable examples, including
  interactive signal broadcast and compensation walkthroughs.
- Apache License 2.0 with [REUSE](https://reuse.software/) 3.3 compliance:
  every file declares its copyright and license, and the wheel and sdist ship
  the license texts.
- A [versioning policy](docs/reference/versioning.md) and a
  [performance baseline](docs/reference/performance-baseline.md).
- PyPI releases with PyPI and GitHub build provenance attestations. See
  [Publish a release](docs/how-to/publish-a-release.md#signing-and-provenance).

### Changed

- **Breaking:** renamed the distribution from `m8flow-bpmn-core` to
  `m8flow-core`, and the import package from `m8flow_bpmn_core` to
  `m8flow_core`.
- **Breaking:** the Alembic history starts again at a single baseline,
  `k2l3m4n5o6p7`, which creates the 1.0 schema on an empty database. Convert
  0.x databases yourself, then run `alembic stamp k2l3m4n5o6p7`.
- **Breaking:** every timestamp is a timezone-aware UTC `datetime`, in public
  parameters and in database columns. `*_in_seconds` names are gone.
- **Breaking:** `ClaimTaskCommand` and `CompleteTaskCommand` take
  `work_item_id` and return `WorkItemModel`, and `GetPendingTasksQuery`
  returns work items.
- **Breaking:** permission targets are exact `(resource_type, resource_id)`
  pairs instead of URI patterns.
- **Breaking:** user identity, group, serializer-version, and digest columns
  were renamed, and constraints and indexes use the `m8f_*` namespace.
- **Breaking:** a lane goes to the process initiator only when listed in
  `initiator_lanes`, not because its name looks like "process initiator".
- Lane owners that match no user in the tenant are skipped with a warning
  instead of failing the process.
- The minimum supported SpiffWorkflow version is 3.2.0.

### Removed

- **Breaking:** `HumanTaskModel` and the `human_task` tables, replaced by
  `work_item`.
- **Breaking:** `ProcessInstanceEventType`, replaced by
  `ProcessLifecycleEventType`, `TaskEventType`, and
  `ProcessInstanceEventCategory`.
- **Breaking:** several `ProcessInstanceModel` status helpers,
  `FutureTaskModel.insert_or_update`, the `added_by` argument for claims, and
  event types and `WorkItemUserAddedBy` labels the library never records.

### Fixed

- A timer start event inside an event subprocess fires within the running
  instance instead of starting extra instances.
- Race conditions when two requests create the same permission rows at once.

### Security

- Process and task payloads are isolated per tenant. Before, two tenants with
  equal payload content shared one `json_data` row.
- BPMN source XML is parsed with `defusedxml`.
- The connector proxy and Keycloak HTTP helpers reject URLs that aren't
  absolute `http` or `https` URLs, so a misconfigured base URL can't read
  local files through `file://`.

[Unreleased]: https://github.com/AOT-Technologies/m8flow-core/compare/1.0.0...HEAD
[1.0.0]: https://github.com/AOT-Technologies/m8flow-core/releases/tag/1.0.0
