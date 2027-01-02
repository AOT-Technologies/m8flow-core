<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Public API reference

This page is the contract for the public surface of m8flow-core. Every name on
it is exported from `m8flow_core.api`. Anything not on this page is internal
and can change in any release. Changes to this contract follow the
[versioning policy](versioning.md). To use the API, import the module:

```python
from m8flow_core import api
```

The library runs in your process. You pass it a SQLAlchemy `Session` or
`Connection` and own the transaction boundary.
[About the architecture](../explanation/architecture.md) explains the design.

## Conventions

Every part of the API follows these conventions:

- Writes are **commands**, dispatched with `execute_command`. Reads are
  **queries**, dispatched with `execute_query`. The two aren't
  interchangeable.
- Every command and query is a `@dataclass(frozen=True, slots=True)`.
- Fields follow this order:
  1. `tenant_id`, always first and always required.
  2. The primary entity ID, where there is one.
  3. Required business inputs.
  4. Optional inputs, usually defaulting to `None`.
  5. Trailing timestamp fields.
- Every timestamp is a timezone-aware UTC `datetime`, such as
  `datetime.now(UTC)`. There are no epoch-second parameters.
- Return values are SQLAlchemy ORM models from `m8flow_core.models`. Only the
  columns and behavior documented here are stable. Relationships and other
  columns can change without a major version bump.
- Every public failure is a subclass of `BpmnCoreError`. See [Errors](#errors).
- Every command or query that accepts a `user_id` checks that the user
  belongs to the tenant before it does anything else.

## Dispatchers

The two dispatchers have the following signatures:

```python
api.execute_command(session_or_connection, command)
api.execute_query(session_or_connection, query)
```

They behave as follows:

| Aspect | Behavior |
|---|---|
| First argument | A `sqlalchemy.orm.Session` or a `sqlalchemy.engine.Connection` |
| With a `Session` | The library never commits it, except when `RetryFailedTaskCommand` sets `commit_attempt=True` |
| With a `Connection` | The library opens a temporary `Session` bound to it and never commits or rolls back |
| Return value | The ORM model or list that the matching service function returns |
| Wrong payload kind | `execute_command` raises `TypeError` for a query or an unknown object; `execute_query` raises `TypeError` for a command or an unknown object |

Most commands and queries also have a service function you can call directly,
with the same arguments, such as `api.claim_task(...)` or
`api.list_process_instances(...)`.

## Commands

### CorrelateMessageCommand

External message correlation serves existing catches in single-process and
collaboration definitions. Single-process definitions also support
non-instantiating Receive Tasks. A Receive Task references a named BPMN message
through `messageRef` and can declare a correlation key using the same bindings
and retrieval paths as message events. A Receive Task with no retrieval paths
for its message matches by exact name within the tenant and can coexist with
correlated waits for other messages in the same process. The task-level
`spiffworkflow:messageVariable` receives the complete payload. Instantiating
Receive Tasks and Receive Tasks after event-based gateways are rejected.

`process_definition_id` limits matching to one definition and
`process_instance_id` limits matching to one instance. Callers can supply both
filters. Delivery requires exactly one eligible task after filtering.

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `message_name` | `str` | Yes |
| `user_id` | `int` | Yes |
| `delivery_id` | `str` | Yes |
| `payload` | `dict[str, Any]` | Yes |
| `process_definition_id` | `int \| None` | No |
| `process_instance_id` | `int \| None` | No |
| `collaboration_correlation_key` | `str \| None` | No |

The command uses a frozen, slotted dataclass with fields in the order shown.
It requires tenant membership and `MESSAGE_CORRELATE_COMMAND`
(`message.correlate`) with `execute` on the exact tenant resource. Core
manager and admin roles grant it.

Dispatch with `execute_command` to receive a `MessageDeliveryReceiptModel`.
Committed receipts expose `delivery_id`, `process_instance_id`, `task_guid`,
`delivered_at` in UTC, and `outcome` (`delivered` or `workflow_error`).
For a message caught after an event-based gateway, `task_guid` identifies the
gateway's message branch, not a runtime task.
Errors include `ValidationError` for malformed inputs, `NotFoundError` for
zero matches, `AmbiguousMessageCorrelationError` for multiple matches, and
`MessageDeliveryConflictError` for reusing a committed ID with changed inputs.
The two conflict errors inherit from `InvalidStateError`.

`validate_message_bpmn(source_bpmn_xml)` accepts `str` or `bytes` and raises
`ValidationError` for unsupported or invalid message constructs. See
[Correlate external BPMN messages](../how-to/correlate-messages.md).

External delivery to a collaboration wait uses two steps:

1. Scope eligible waits within the tenant using the collaboration group selector
   `collaboration_correlation_key` or an explicit `process_instance_id`. The
   group selector uses the same exact 1–255 character contract as collaboration
   start. Every supplied selector, including `process_definition_id`, must agree.
   Collaboration waits are ineligible if both the group selector and instance
   ID are omitted.
2. Use the modeled BPMN `correlationKey` to determine which properties to extract
   from the incoming payload and compare with the values bound by each wait for
   the named message. This property match is required even for an explicit
   instance ID.

Exactly one matching wait is required. Zero matches raise `NotFoundError`.
Multiple matches raise `AmbiguousMessageCorrelationError`. In either case,
the command leaves the waits and delivery ID available for a retry. The group
selector participates in delivery-ID conflict detection. Requests without it
retain their historical request digest.

The maintenance function `m8flow_core.message_upgrade.reindex_message_subscriptions`
accepts a caller-owned session and tenant ID. For single-process definitions, it
uses the BPMN snapshot identified by the instance's `bpmn_version_id` and skips
instances without a matching snapshot in the tenant. It logs a warning with the
tenant, instance ID, and recorded version ID for each skipped instance with an
active legacy message wait. For Call Activities, pass `call_activity_resolver=`
with the historical child definitions for each parent instance. The function
returns the number of snapshots upgraded in the caller's transaction.

### Signal publication and delivery

The following signal commands are frozen, slotted dataclasses. Their field
order is the order shown below; `tenant_id` is always first.

| Command | Fields, in order | Returns |
|---|---|---|
| `PublishSignalCommand` | `tenant_id: str`, `signal_name: str`, `user_id: int`, `occurrence_id: str`, `payload: Any = None`, `published_at: datetime \| None = None` | `SignalPublicationModel` |
| `RunSignalDeliveriesCommand` | `tenant_id: str`, `limit: int = 100`, `now: datetime \| None = None`, `call_activity_resolver: CallActivityResolver \| None = None` | `list[SignalDeliveryModel]` |

`PublishSignalCommand` validates publisher membership, then requires
`SIGNAL_PUBLISH_COMMAND` (`"signal.publish"`) with `execute` permission on the
exact tenant resource. Managers and admins receive that permission by default.
The runner has no acting-user authorization check. The host must restrict
invocation and validate the allowed tenant before dispatch. Both commands
preserve caller-owned transactions, including when dispatched with a
`Connection`.

Signal metadata discovery during import and registry refresh does not require
external called processes to be loaded. To execute a Signal Start with an
external Call Activity, supply the same tenant-aware resolver used for manual
process initialization to `RunSignalDeliveriesCommand` or
`run_signal_deliveries`. The resolver receives the new parent instance and
definition IDs and tenant ID. A failed resolution leaves the delivery pending
for retry and does not persist a partial instance.

Signal Start subscriptions are supported for single-process definitions.
Each matching Start Event starts independently. Multiple Starts made entirely
of signals accept any member. Parallel Multiple Starts wait for each distinct
member across runner calls and reset after starting. A partial or repeated
member has a delivered receipt without a process instance ID. The receipt for
the member that completes the cycle contains the new instance ID.
Signal names match exactly and case-sensitively within the tenant. Name and
occurrence ID must be non-blank strings of at most 255 characters. The payload
must be JSON serializable, including JSON null; non-finite numbers are rejected.
Supplied times must be timezone-aware and are normalized to UTC.

An identical occurrence ID, publisher, signal name, and payload returns the
original publication and its original recipients. Conflicting reuse raises
`ValidationError`. Zero recipients is successful publication. BPMN throws use
the same registry with internally generated execution identities and record
local delivery immediately. Other instances and Signal Starts require the
runner; publication does not execute them inline.

Import and initialization raise `ValidationError` naming the gateway when a
complex gateway that joins several sequence flows has no `activationCondition`, or
when that condition isn't a valid Python expression. See
[Complex gateways](bpmn-support.md#complex-gateways).

Import and initialization raise `ValidationError` naming the gateway when an
event-based gateway has `eventGatewayType="Parallel"`, has `instantiate="true"`
(or `"1"`), or has more than one timer catch branch. Separate gateways may each
have their own timer.

Exclusive event-based gateways support signal catches racing another signal,
a timer, or a catch targeted by a modeled message flow from another pool in the
same BPMN diagram. The flow selects its exact catch even when messages share a
display name. The first event consumed by the runtime
selects one branch, even if another event is already due. If timer processing is
delayed, a signal published after the timer deadline still wins when the runtime
consumes that signal first. If the runtime consumes the timer first, later signal
delivery cannot change the winner. Losing signal
subscriptions are retired and the gateway timer job is removed. Late events
cannot reopen that gateway activation after a restart. Signal delivery is
tenant-scoped. Publication time does not arbitrate queued deliveries against
timers.

In a single-process definition, a message catch after the gateway receives
external `CorrelateMessageCommand` delivery, racing a timer, a signal, or
another message. With several executable pools, the catch needs a modeled
Message Flow. Receive Tasks after an event-based gateway are rejected.

The runner serializes overlapping calls for a tenant through the caller's
transaction before selecting a bounded batch of due candidates. All
subscriptions for one occurrence in one recipient instance form an atomic group,
which can contain multiple returned receipts. Newly emitted occurrences are
left for a later runner call. Suspended recipients are held until resume.
Failed attempts before consumption remain pending and retry after 30 seconds;
post-consumption workflow errors are stored on the recipient without repeating
the signal. Ended targets are skipped. Receipts expose status, attempt count,
retry/delivery timestamps, error details, and resulting process instance ID.

These operations raise `NotFoundError` for a missing tenant or queried
occurrence, `AuthorizationError` for publisher membership/permission failures,
and `ValidationError` for invalid inputs or conflicting occurrence IDs. A
non-positive runner limit raises `ValidationError`. Individual recipient
execution failures are recorded on receipts and do not abort other recipients.

Signal queries, dispatched only through `execute_query`, are:

| Query | Fields | Returns |
|---|---|---|
| `GetSignalPublicationQuery` | `tenant_id: str`, `occurrence_id: str` | `SignalPublicationModel` |
| `ListSignalDeliveriesQuery` | `tenant_id: str`, `occurrence_id: str` | `list[SignalDeliveryModel]`, in receipt ID order |

Matching public functions are `publish_signal`, `run_signal_deliveries`,
`get_signal_publication`, and `list_signal_deliveries`. Each takes a `Session`
or `Connection` followed by the command/query fields as keyword arguments.
See [Publish signals](../how-to/publish-signals.md) for the embedding loop,
definition version policy, recovery, and payload examples, and the
[database reference](database-schema.md#signal-registry) for model columns.

`reconcile_signal_start_definitions(session_or_connection, *, tenant_id,
process_model_identifier, definition_ids, now=None)` activates the specified
definitions for one model in the caller's transaction. Pass an empty collection
to retire all of its starts. Retiring skips pending start deliveries and clears
unfinished parallel cycles. Unknown definitions and definitions outside the
given tenant and model raise `ValidationError`. This API is for a trusted host's
catalog lifecycle.

`signal_start_requires_event(source, *, bpmn_process_id=None)` reports whether a
selected single process has a Signal Start and lacks a None Start. A manual
start from such a definition raises `ValidationError` before creating an
instance. If both starts are present, a manual start uses the None Start path.

### `ImportBpmnProcessDefinitionCommand`

Stores BPMN XML, and optional DMN XML, as a process definition. One definition
can represent a BPMN collaboration with two or more executable participants.
A file whose collaboration has one executable participant is stored as a
single-process definition. Validation runs before anything is stored.

It takes the following fields:

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | `str` | Yes | |
| `bpmn_identifier` | `str` | Yes | Stable identifier for the process model |
| `user_id` | `int` | Yes | Needs the `process_definition.import` permission |
| `source_bpmn_xml` | `str \| bytes` | Yes | |
| `source_dmn_xml` | `str \| bytes \| None` | No | |
| `bpmn_name` | `str \| None` | No | |
| `properties_json` | `dict[str, Any] \| None` | No | Arbitrary metadata. The keys `lane_owners` and `initiator_lanes` control task assignment (see below) |
| `bpmn_version_control_type` | `str \| None` | No | For example, `"git"` |
| `bpmn_version_control_identifier` | `str \| None` | No | For example, a branch or commit |
| `process_xml_digest` | `str \| None` | No | Caller-owned deployment identity; defaults to SHA-256 of the BPMN source |
| `created_at` | `datetime \| None` | No | |
| `updated_at` | `datetime \| None` | No | |
| `activate_signal_starts` | `bool` | No | Default `True`. A host that reconciles its own deployments can pass `False` to defer activation |
| `decision_sources` | `Mapping[str, DecisionSource] \| None` | No | Decision id to source, for definitions whose Business Rule Tasks use more than one DMN document or more than one decision per document. When given, `source_dmn_xml` isn't loaded for validation. See [Decision sources](#decision-sources) |

Returns `BpmnProcessDefinitionModel`. Importing a definition with a timer start
event also creates or refreshes its scheduler jobs.

For collaborations, `bpmn_identifier` on the returned definition is the
collaboration's XML ID. The command's `bpmn_identifier` remains the stable
model identifier used for authorization. `source_bpmn_xml` retains the
submitted XML. `collaboration_metadata` is a dictionary with:

- `id` and `executable_process_ids`, in participant order.
- `participants`, with `id`, `name`, `process_ref`, and `is_executable`.
  A black-box participant has a null `process_ref`.
- `message_flows`, with `id`, `name`, `source_ref`, `target_ref`, optional
  `message_ref`, and resolved `source_process_id` and `target_process_id`.
  Routable flows also have `routed_message_ref` and a `target_kind` of
  `start` or `catch`. Descriptive flows have null routing fields.

Each collaboration deployment is identified by its tenant and
`process_xml_digest`. When the digest is omitted, it defaults to the SHA-256
of the submitted BPMN source. A host may supply a different deployment identity
to keep separate models or releases independent even when their BPMN is
identical, including releases that change only DMN or forms. Supply a new
identity for each such deployment; the library does not verify a caller-owned
identity against the source hash or rewrite the source XML.

An identical import for the same model and deployment identity reuses that
definition and its timer schedule. Reusing an identity with different BPMN,
conflicting model ownership, or conflicting supplied DMN raises
`ValidationError`. Omitting DMN on reimport retains the stored DMN. Changing
the source requires a new identity (computed automatically when no digest is
supplied). Single-process definitions return `None` for
`collaboration_metadata`.

Two `properties_json` keys decide who can work on the definition's human
tasks:

- `lane_owners`: a mapping from lane name to a list of user identifiers, for
  example `{"Manager": ["manager1", "reviewer"]}`. An identifier matches a
  tenant user's `username`, `email`, or `service_id`, or, if it contains `@`
  and matches nobody, the `username` before the `@`. Owners are resolved when
  a task runs and never join the tenant's lane group. Only the definition and
  its scripts can set it: `lane_owners` in `task_payload`, `task_data`,
  `submission_metadata`, `start_data`, facts, or process metadata is ignored.
  The value isn't validated: malformed entries are ignored, and identifiers that
  match no tenant user are skipped with a logged warning.
- `initiator_lanes`: a list of lane names whose tasks go to the user who
  started the instance. Absent, `null`, or empty means no lane is an
  initiator lane. Lane names are compared after trimming outer whitespace,
  ignoring case.

When `properties_json` is `None` and the BPMN matches a stored definition, the
stored properties are kept and validated against the imported BPMN.

Raises:

- `ValidationError` if the BPMN or DMN is malformed, the file lacks a single
  executable process or a supported collaboration, or a collaboration contains
  invalid references or conflicts with an existing version.
- `ValidationError` if `initiator_lanes` is not a list, contains an entry
  that isn't a non-empty string, names a lane that doesn't exist in the BPMN,
  or names a lane that also has a key in `lane_owners`. The message lists the
  offending lanes. Nothing is stored.
- `NotFoundError` if the user doesn't exist.
- `AuthorizationError` if the user is outside the tenant or lacks the
  permission.

### `InitializeProcessInstanceFromDefinitionCommand`

Creates a process instance from a stored definition and starts the workflow.

It takes the following fields:

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | `str` | Yes | |
| `bpmn_process_definition_id` | `int` | Yes | |
| `process_initiator_id` | `int` | Yes | Needs the `process.start` permission |
| `submission_metadata` | `dict[str, str] \| None` | No | Start values as text. Text that reads as a number, boolean, or other Python literal becomes that value in process data. Prefer `start_data` |
| `summary` | `str \| None` | No | |
| `process_version` | `int` | No | Default `1` |
| `started_at` | `datetime \| None` | No | |
| `bpmn_process_id` | `str \| None` | No | Required for a collaboration. Use the participant's process ID from `executable_process_ids` |
| `call_activity_resolver` | `CallActivityResolver \| None` | No | Resolves external `calledElement` references in the starting tenant |
| `collaboration_correlation_key` | `str \| None` | No | For a collaboration only. An exact, case-sensitive key of 1 to 255 characters containing at least one non-whitespace character. The library generates a unique key when omitted |
| `start_data` | `dict[str, Any] \| None` | No | Start values that enter process data unchanged. Must be JSON serializable. Wins over `submission_metadata` for the same key. See [How stored values reach process data](#how-stored-values-reach-process-data) |
| `business_key` | `str \| None` | No | The caller's own ID for this run, such as an order number. See [Business keys](#business-keys) |

Returns `ProcessInstanceModel`, already advanced to its first wait state or to
completion.

Explicit collaboration starts use the participant's none start event. Timer
and message starts use the specific modeled start event through the scheduler.
Use the same key on related instances to enable matching intermediate message
catches. Read the assigned key from
`ProcessInstanceModel.collaboration_correlation_key`. A message-started
instance inherits that key and the sending instance's tenant initiator.
Scheduler-started participants resolve call activities from the deployed XML.

Raises:

- `NotFoundError` if the definition or initiator doesn't exist.
- `AuthorizationError` if the initiator is outside the tenant or lacks the
  permission.
- `ValidationError` if the stored definition is unusable or the process ID is
  ambiguous, the collaboration correlation key is invalid, or `start_data`
  isn't JSON serializable.
- `NotFoundError` if a selected process ID is outside the executable participants.
- `InvalidStateError` if a collaboration participant has no matching explicit start.
- `DuplicateBusinessKeyError` if an instance of the same process model already
  holds the `business_key`. No instance is created and no task runs.
- `InvalidStateError` if the instance was terminated or cancelled while its
  first tasks were running. It stays ended.
- `StartConditionNotMetError` if every start event of the process is conditional
  and the start data meets none of the conditions. An unset variable
  counts as false. No instance is created. A condition that fails to evaluate
  for another reason raises `ValidationError`.
- `ServiceTaskExecutionError` if the workflow reaches a service task and the
  connector fails.
- `CallActivityResolutionError` if a called process is missing, ambiguous, or
  invalid. A BPMN model with a call activity requires a resolver unless that
  process is included in the same parser input.

`CallActivityResolver` is a callable that receives a `CallActivityContext`
containing the current `tenant_id`, the exact `called_element`, and the parent
process instance and definition IDs. It returns one `CallActivityDefinition`,
`None` when no matching definition exists in that tenant, or a sequence of
definitions. A sequence with more than one entry is reported as ambiguous.
Each definition contains `process_id`, `bpmn_xml`, optional `dmn_xml`, and
optional `decision_sources` (which replaces `dmn_xml` for that child; see
[Decision sources](#decision-sources));
`process_id` must exactly match `calledElement` and be an executable process in
the returned BPMN. The host must scope its lookup by `context.tenant_id`.
Resolving a called process that uses compensation raises
`CallActivityResolutionError`.

```python
def resolve_child(context: api.CallActivityContext):
    row = repository.find_process(
        tenant_id=context.tenant_id,
        process_id=context.called_element,
    )
    if row is None:
        return None
    return api.CallActivityDefinition(
        process_id=context.called_element,
        bpmn_xml=row.bpmn_xml,
        dmn_xml=row.dmn_xml,
    )


command = api.InitializeProcessInstanceFromDefinitionCommand(
    tenant_id=tenant_id,
    bpmn_process_definition_id=definition_id,
    process_initiator_id=user_id,
    call_activity_resolver=resolve_child,
)
instance = api.execute_command(session, command)
```

SpiffWorkflow runs the resolved child as a nested workflow. Its snapshot is
stored with the parent instance, including while the child waits for a human
task, so normal task completion resumes the parent without requiring the
resolver again. Standard BPMN `dataInputAssociation` and
`dataOutputAssociation` mappings on a call activity are applied independently:
when present, each direction transfers only associated values. The call
activity input/output names must each match exactly one called-process
`dataInput`/`dataOutput` name. Supported associations have one source and one
target. Parent endpoints may be process properties, data-object references, or
process-level `dataInput` items as input sources and `dataOutput` items as
output targets, provided they belong to the corresponding process I/O sets.
Process I/O values use their BPMN IDs as workflow data keys. Data-store
references, assignments, and transformations are rejected as unsupported.
Set-to-set references are
validated on the call activity and on called-process I/O specs used by mapped
directions; links must agree when both ends declare them. Selecting among
multiple alternative input or output sets is not supported when that direction
has explicit mappings.

For compatibility, a direction with no standard associations keeps the
existing implicit Spiff behavior. That behavior may use the called process's
input/output specifications to select values, or copy all task data when the
corresponding specification is absent. This is transitional behavior; moving
existing models to explicit mappings and strict no-mapping semantics is
deferred. It does not provide full Camunda 7 call-activity compatibility, and
Camunda extension elements such as `camunda:in`, `camunda:out`, binding, and
version tags aren't covered. A child failure fails the parent workflow, and
cancelling the call activity cancels its running child. Child human tasks
belong to the parent instance and use the parent definition's lane assignment
properties; separate child instance IDs and child-specific assignment
properties aren't modeled.

### Decision sources

By default a definition carries one DMN document, `source_dmn_xml`, and
SpiffWorkflow registers the first decision in it. A host that needs more
supplies *decision sources*: a mapping from each decision id to a
`DecisionSource(decision_id, dmn_xml, file_name=None, origin="model",
scope_key=None, library_version=None, version_tag=None)`. `dmn_xml` is the whole
document holding the decision; several sources can share one document. Core
uses only `decision_id`, `dmn_xml` and `file_name`; the other fields are for the
host's own records.

Sources reach a workflow build in two ways:

1. **At import**, as `ImportBpmnProcessDefinitionCommand.decision_sources`.
   Import then parses every process fully, so a missing decision or a broken
   decision table fails the import instead of the first start. Sources passed
   here aren't stored. When an import passes no `decision_sources` and its BPMN
   calls decisions, core asks the active resolver (with `process_definition_id`
   and `bpmn_identifier` set to `None`) and treats what it returns the same way.
2. **Later builds** (starts, timer, signal and conditional starts, collaboration
   participants) ask the active `DecisionSourceResolver`. It receives a
   `DecisionResolutionContext` with `tenant_id`, `process_definition_id`,
   `process_model_identifier`, `bpmn_identifier`, `bpmn_version_control_type`,
   `bpmn_version_control_identifier`, `called_decision_ids`, `bpmn_xml` and
   `session` (the definition's own session, not scoped to a tenant, so the
   resolver reads in the same transaction), and returns the
   mapping, or `None` to keep the single-document path. A definition imported
   with `decision_sources` can't take that path: if no resolver is installed, or
   the resolver returns `None`, its builds fail with `DecisionResolutionError`
   instead of running its Business Rule Tasks as no-ops. A re-import without
   decision sources keeps this. To return it to the single-document path,
   re-import it with `source_dmn_xml`, with no resolver installed. Core doesn't ask the resolver for a BPMN that calls no
   decisions. Install it once with
   `set_default_decision_source_resolver(resolver)` (pass `None` to remove it),
   or for one block with `decision_source_resolver_scope(resolver)`;
   `decision_source_resolver_scope(None)` turns the default off inside the
   block. Every process that starts or advances workflows must install it.
   `context.session` is the definition's SQLAlchemy session and isn't scoped
   to a tenant: filter the resolver's queries by `context.tenant_id`.

With sources, `source_dmn_xml` isn't loaded and every Business Rule Task gets a
real engine. As soon as any process in a build uses sources, every process that
can run must get each decision it calls from its own definition: from its
`decision_sources`, or from its own single DMN. A parent never runs a called
process's table, or the other way round, and a process that calls a decision but
supplies neither fails instead of doing nothing. Other processes in the same
BPMN file that are never called aren't checked by a build; an import checks the
whole file. These fail
with `DecisionResolutionError`: a called decision without a source, a decision
id defined twice in one document, a decision id
registered from two different documents (including between a parent and a
called process; the same document shared by several processes is registered
once), a decision that isn't in its document, a decision that requires other decisions (DRD), and
a decision that isn't a decision table. Exceptions raised by the resolver are
wrapped in `DecisionResolutionError`.

Decision tables are copied into the instance state when it starts, as before.
A running instance never changes when its sources change; only instances
started afterwards see new sources. `called_decision_ids(bpmn_xml)` returns the
decision ids a BPMN document calls.

```python
def resolve_decisions(context: api.DecisionResolutionContext):
    files = repository.release_dmn_files(
        tenant_id=context.tenant_id,
        model=context.process_model_identifier,
        release=context.bpmn_version_control_identifier,
    )
    if files is None:
        return None  # keep the single-DMN path
    return {
        decision_id: api.DecisionSource(decision_id, xml, file_name=name)
        for name, xml in files.items()
        for decision_id in decision_ids_in(xml)
        if decision_id in context.called_decision_ids
    }


api.set_default_decision_source_resolver(resolve_decisions)
```

### `InitializeProcessInstanceWorkflowCommand`

Starts the workflow runtime for a process instance that already exists.
Start collaboration participants with
`InitializeProcessInstanceFromDefinitionCommand` so execution and routing
share a stored version.

It takes the following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_instance_id` | `int` | Yes |
| `bpmn_xml` | `str \| bytes` | Yes |
| `bpmn_process_id` | `str \| None` | No |
| `started_at` | `datetime \| None` | No |
| `dmn_xml` | `str \| bytes \| None` | No |
| `call_activity_resolver` | `CallActivityResolver \| None` | No |
| `decision_sources` | `Mapping[str, DecisionSource] \| None` | No |

With neither `dmn_xml` nor `decision_sources`, an instance that belongs to a
stored definition gets that definition's sources the same way as any other
start: from the active resolver, failing if the definition was imported with
sources and none are found.

A `dmn_xml` you pass is always the one used, and the resolver isn't asked for
the instance's own definition. If that definition was imported with decision
sources, or you pass `decision_sources` too, the command fails with
`DecisionResolutionError` instead of ignoring one of them.

Returns `ProcessInstanceModel`.

Raises:

- `NotFoundError` if the process instance doesn't exist.
- `InvalidStateError` if the instance is terminal or already initialized.
- `DecisionResolutionError` if a decision source is missing, conflicting or
  invalid, the definition needs decision sources and none are supplied, or
  `dmn_xml` is passed where decision sources apply.
- `ValidationError` if the BPMN or DMN fails to parse or validate, or a start
  condition fails to evaluate.
- `StartConditionNotMetError` if every start event of the process is conditional
  and the instance's metadata meets none of the conditions. An unset variable
  counts as false. The instance row stays uninitialized; roll back to discard it.
- `ServiceTaskExecutionError` if the workflow reaches a service task and the
  connector fails.
- `CallActivityResolutionError` if a called process is missing, ambiguous, or
  invalid.

### `CreateProcessInstanceCommand`

Creates a process instance row without starting the workflow.

It takes the following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_model_identifier` | `str` | Yes |
| `process_model_display_name` | `str` | Yes |
| `process_initiator_id` | `int` | Yes |
| `bpmn_process_definition_id` | `int` | Yes |
| `bpmn_process_id` | `int` | Yes |
| `summary` | `str \| None` | No |
| `process_version` | `int` | No (default `1`) |
| `created_at` | `datetime \| None` | No |
| `updated_at` | `datetime \| None` | No |
| `business_key` | `str \| None` | No |

Returns `ProcessInstanceModel`.

Raises:

- `NotFoundError` if the initiator doesn't exist or the BPMN definition or
  process cannot be found in the requested tenant.
- `AuthorizationError` if the initiator isn't in the tenant.
- `DuplicateBusinessKeyError` if an instance of the same process model already
  holds the `business_key`.

### Business keys

A business key is the caller's own ID for one run of a process, such as an
order number. Pass it as `business_key` when you start the instance and read it
from `ProcessInstanceModel.business_key`. Without one, nothing changes.

- A key is text of 1 to 255 characters. Spaces around it are removed, and case
  matters. Anything else raises `ValidationError`. `normalize_business_key(value)`
  applies the same rules without starting anything.
- Only one instance per tenant and process model can hold a key, across all
  versions of the model. The instance holds it until its status is `complete`,
  `terminated`, or `cancelled`. An instance in `suspended`, `cancelling`, or
  `error` still holds it, so terminate an errored instance to use its key again.
- A second start raises `DuplicateBusinessKeyError`. Its
  `process_instance_id` and `status` name the instance that holds the key. A
  database index enforces this, so of several starts at the same moment one
  succeeds. A start can wait briefly for another transaction that is using the
  same key.
- The key can't be changed after the instance is created. Setting it on the
  model raises `InvalidStateError`, and a database trigger refuses any other
  update.
- Most starts save the instance before its first task runs. If your transaction
  rolls back or your application stops during the start, that instance stays in
  `not_started` or `error` and holds the key until you terminate it.
- A collaboration's participants share one process model, so two of them can't
  hold the same key at once. To link participants, use
  `collaboration_correlation_key`. A message-started participant doesn't inherit
  the business key.
- Keys need PostgreSQL or SQLite. On another database a start with a key raises
  `ValidationError`.

Script tasks, conditions, and service task parameters read the key as
`business_key`. For example, `business_key + '-ChargeCard'` gives a payment
service the same idempotency key each time the task is retried. A called
process reads the key of its instance. If the process has a variable of its own
called `business_key`, an instance started with a key reads the key instead, and
the variable keeps the value it had. A script can't change either one: what it
assigns to the name is dropped, so give a value that a script computes another
name. In an instance without a key the name is `None`,
unless the process sets it. In the condition of a start event it then counts as
an unset variable, so the condition is false.

### `ClaimTaskCommand`

Claims a pending work item for a user.

It takes the following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `work_item_id` | `int` | Yes |
| `user_id` | `int` | Yes |

Returns `WorkItemModel`. An existing potential owner can claim an unassigned
task. A successful transition sets `claimed_at` in UTC and records
`task_claimed` in instance history. The current owner can retry the same claim
without changing its time or creating another event.

Raises:

- `NotFoundError` if the user or work item doesn't exist.
- `AuthorizationError` if the user is outside the tenant, lacks the
  `task.claim` permission, or isn't a potential owner of the work item.
- `InvalidStateError` if the work item is already completed, claimed by another
  user, or changed by a competing claim.

### `UnclaimTaskCommand`, `ReassignTaskCommand`, and `TakeOverTaskCommand`

Each command accepts `tenant_id`, `work_item_id`, and the acting `user_id`,
and returns the updated `WorkItemModel`.

- `UnclaimTaskCommand` requires the current owner and the `task.unclaim`
  permission on the task. It clears ownership and `claimed_at` and returns the
  task to `READY` for its original candidates.
- `ReassignTaskCommand` also accepts `assignee_id` and an optional `comment`
  of at most 2,000 characters and always requires `task.reassign` on the task
  and tenant-scoped `task.override`. The current owner must release the task
  before reassignment, even when they hold both permissions.
  Reassigning to someone who is neither in the original lane group nor a named
  `lane_owners` user of the task also requires tenant-scoped
  `task.reassign_cross_group`. The basic `admin` role includes both
  `task.reassign` and `task.override`, but not `task.reassign_cross_group`.
  Grant that permission separately for each tenant.
- `TakeOverTaskCommand` assigns another user's claim to the caller with
  `task.override`. A caller who is neither in the lane group nor a named
  `lane_owners` user of the task also needs `task.reassign_cross_group`.

The actor and recipient must resolve to the task's tenant. Embedders with a
directory can scope authoritative membership using
`verified_tenant_members_scope(tenant_id, user_ids)` around the command. The
scope is for trusted callers only. Pass only users whose membership your
identity provider has verified. Only the listed `(tenant_id, user_id)` pairs
skip the stored-identity check. Other users and other tenants are still
checked, users must still exist, and the scope grants no task permissions.

Reassignment and takeover reset `claimed_at`. The original candidates and
group remain the queue after unclaim. Each transition records an event with
the actor, time, and previous and new owners in the caller's transaction.
Missing records raise `NotFoundError`. Permission or tenant failures raise
`AuthorizationError`. Tasks that are completed, unclaimed (for unclaim and
takeover), or changed by a competing write raise `InvalidStateError` when the requested transition cannot
proceed.

### `CompleteTaskCommand`

Completes a claimed work item, records `task_completed`, and advances the
workflow when stored workflow state is available.

It takes the following fields:

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | `str` | Yes | |
| `work_item_id` | `int` | Yes | |
| `user_id` | `int` | Yes | |
| `completed_at` | `datetime \| None` | No | |
| `task_payload` | `dict[str, str] \| None` | No | Submitted values as text, converted like `submission_metadata`. Prefer `task_data`. |
| `task_data` | `dict[str, Any] \| None` | No | Submitted values that enter process data unchanged. Must be JSON serializable. Wins over `task_payload` for the same key. |

Both are also stored as process metadata, one row per key. For a task inside a
multi-instance iteration, they are applied to that iteration only and not
stored.

Returns `WorkItemModel`.

Raises:

- `NotFoundError` if the user or work item doesn't exist.
- `AuthorizationError` if the user is outside the tenant, lacks `task.complete`
  on the task, or attempts to complete another user's claim. A supervisor must
  take over the task before completing it as its current owner.
- `InvalidStateError` if the work item is already completed or isn't claimed
  yet.
- `ValidationError` if `task_data` isn't JSON serializable.
- `ServiceTaskExecutionError` if the workflow advances into a service task and
  the connector fails.

### `UpsertProcessInstanceMetadataCommand`

Creates or updates one metadata key and value on a process instance.

It takes the following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_instance_id` | `int` | Yes |
| `key` | `str` | Yes |
| `value` | `str` | Yes |
| `updated_at` | `datetime` | Yes |
| `created_at` | `datetime \| None` | No |

Returns `ProcessInstanceMetadataModel`.

Raises `NotFoundError` if the process instance doesn't exist.

#### How stored values reach process data

Metadata is a text copy for lookup and reporting. Submitted values are cut to
255 characters there, and stay complete in process data.

An upserted value enters process data at the next task completion or
`RetryProcessInstanceCommand`, converted from text. Each stored value reaches a
branch once, so it doesn't overwrite what a later step of that branch wrote.
Upsert the key again to replace the value. Each write is a new version, so its
stored `updated_at` is at least one second after the previous one.

In a parallel section, a branch also receives values submitted in the other
branches when it completes its next task. If the branches hold different
versions of a value, the join keeps the newest one, with any change a script
made to it.

### `RecordProcessInstanceEventCommand`

Appends an event to a process instance's history.

It takes the following fields:

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | `str` | Yes | |
| `process_instance_id` | `int` | Yes | |
| `event_type` | `ProcessLifecycleEventType \| TaskEventType \| str` | Yes | Determines the event's category |
| `task_guid` | `str \| None` | No | |
| `user_id` | `int \| None` | No | Tenant membership is checked when set |
| `occurred_at` | `datetime \| None` | No | Defaults to the current time, to the microsecond |

Returns `ProcessInstanceEventModel`.

Raises:

- `NotFoundError` if the process instance doesn't exist, or `user_id` is set
  and the user doesn't exist.
- `AuthorizationError` if `user_id` is set and the user isn't in the tenant.
- `ValidationError` if `event_type` isn't one of the thirteen event types listed
  under [Enums](#enums). This includes the retired event type strings, unknown
  or wrongly cased strings, empty strings, and `None`. Nothing is persisted.

### Lifecycle commands

`SuspendProcessInstanceCommand`, `ResumeProcessInstanceCommand`,
`RetryProcessInstanceCommand`, `TerminateProcessInstanceCommand`, and
`CancelProcessInstanceCommand` share one shape:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_instance_id` | `int` | Yes |
| `user_id` | `int` | Yes |
| `suspended_at`, `resumed_at`, `retried_at`, `terminated_at`, or `cancelled_at` | `datetime \| None` | No |

Each returns `ProcessInstanceModel`. Each checks tenant membership and the
matching command permission before it checks the state transition:

| Command | Permission | Allowed transition | Raises `InvalidStateError` for |
|---|---|---|---|
| `SuspendProcessInstanceCommand` | `process.suspend` | Non-terminal → `suspended` | Terminal instances |
| `ResumeProcessInstanceCommand` | `process.resume` | `suspended` → `running` | Terminal or non-suspended instances |
| `RetryProcessInstanceCommand` | `process.retry` | `error` → `running` | Instances not in `error` |
| `TerminateProcessInstanceCommand` | `process.terminate` | Non-terminal or `error` → `terminated` | `complete` and `cancelled` instances |
| `CancelProcessInstanceCommand` | `process.cancel` | Active → `cancelling` → `cancelled` | `suspended`, `complete`, `error` and `terminated` instances |

`RetryProcessInstanceCommand` reruns failed Service Tasks and failed
[complex gateways](bpmn-support.md#complex-gateways), and resumes failed
compensation. Its optional `compensation_only: bool = False` field limits the
retry to failed compensation: with `True`, an instance with no failed
compensation handler raises `InvalidStateError` and nothing changes. For an isolated failed Script Task in a workflow without Data
Stores or managed messages, it raises `InvalidStateError`; use
`RetryFailedTaskCommand` with the failed task-run ID instead.
If that Script Task has `m8flow:manualRetries` set to `0`, or its retry
allowance is exhausted, the task retry is rejected too and the instance cannot
be recovered with a retry command; terminate it instead. See
[Retry one failed task](../how-to/retry-failed-task.md) for details.

All four also raise:

- `NotFoundError` if the process instance or user doesn't exist.
- `AuthorizationError` if the user is outside the tenant or lacks the
  permission.

`RetryProcessInstanceCommand` raises `InvalidStateError` if the instance was
terminated while the retry was running. The instance stays terminated.

`RetryProcessInstanceCommand` can also raise `ServiceTaskExecutionError` if
the retry reruns a failed service task and it fails again.

For a bounded manual retry of one failed Service Task or Script Task run, use
`RetryFailedTaskCommand` or `retry_failed_task`. It retries in the same process
instance from the checkpoint immediately before that task run. Pass the stable
Spiff task-run UUID from the matching `task_failed` process event as
`task_run_id`; a BPMN task ID alone is ambiguous for loop and multi-instance
executions.

`RetryFailedTaskCommand` and the `api.retry_failed_task` wrapper accept the
following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_instance_id` | `int` | Yes |
| `task_run_id` | `str` | Yes |
| `user_id` | `int` | Yes |
| `retried_at` | `datetime \| None` | No |
| `request_metadata` | `dict[str, Any] \| None` | No |
| `commit_attempt` | `bool` | No; defaults to `False` |

The command checks tenant membership and the distinct `task.retry` permission
on the process instance. M8Flow must apply its tenant-scoped RBAC before
dispatch; grant ordinary task retry separately from `process.retry`, which is
used to retry the process and its compensation orchestration. This command can
also retry an individual failed Service Task or Script Task inside a
compensation handler. Core checks that the instance is in `error`, the
selected current run is an errored Service Task or Script Task, and that the
run has retry allowance left.

The default is three additional attempts per task run. A task can override it
in the pinned BPMN definition with
`<m8flow:manualRetries>0</m8flow:manualRetries>` inside its
`bpmn:extensionElements`; zero disables manual retry. The value must be a
non-negative integer. The command returns the same `ProcessInstanceModel` after
it reaches the next wait or completion. A failed attempt leaves the instance
in `error` and stores its failure in `task_retry_attempt`; accepted attempts
consume allowance and record `process_instance_retried` even if the runtime
restore or task execution fails. A missing, malformed, unsupported, or
task-mismatched checkpoint is rejected before an attempt is reserved. The
caller owns the transaction and must commit to retain attempt history.
If the post-commit lock or eligibility recheck fails before the reserved
attempt runner is entered, core removes the attempt and its event; this does
not consume the retry allowance.

Set `commit_attempt=True` when the task can call an external system. The command
then commits the attempt and its `process_instance_retried` event before the task
runs, so a later rollback or a crash cannot restore the used allowance. This is
the only command option that commits the caller's `Session`:

- Any other pending work in that session is committed with the attempt.
- The retry result stays in the caller's transaction, which must still commit.
- If the command raises an unexpected error after the attempt runner starts, it
  rolls back the session, commits the attempt as `failed`, and raises the
  original error. An error during the lock or eligibility recheck before the
  runner starts removes the attempt and event. If the process stops, or the
  caller rolls back a returned result, the attempt stays `running` and still
  counts against the limit.
- If the instance changes before the task starts, so that the retry is no longer
  allowed, the attempt and event are removed and the typed rejection is raised.
- A `Connection`, a `Session` bound to one, or a session inside a savepoint
  raises `ValidationError`, because core cannot commit durably there.
- A session inside `with session.begin():` or `with session_factory.begin():`
  also raises `ValidationError`. Core must commit the reservation itself before
  running the task, and SQLAlchemy prohibits further session work after a
  commit inside those blocks.

Hosts that display retry availability should use `GetTaskRetryAvailabilityQuery`.
It checks the current workflow snapshot, including whether exactly one task run
is currently failed, its retryable type, checkpoint validity, and remaining
allowance. It also checks the caller's tenant membership and `task.retry`
permission. The retry command rechecks all conditions when submitted because
availability can change between rendering and clicking. Hosts that only need to
display the configured count can use
`manual_retry_limit_for_task(source_bpmn_xml, bpmn_task_id)`.
Unavailable results carry a `TaskRetryUnavailableReason`, such as
`multiple_failed_runs`, `unsupported_task_type`, or `retry_limit_reached`.
When the pinned task policy can be resolved, the result also includes
`attempt_limit`, `attempts_used`, and `attempts_remaining`, plus ordered
`TaskRetryAttemptSummary` records with attempt number, outcome, start and finish
times, and failure type. The summary omits request metadata and failure text.

Typed rejections are `RetryInstanceStateError`, `NonRetryableTaskError`,
`UnknownTaskRunError`, and `TaskRetryLimitExceededError`. The operation also
raises `NotFoundError` for a missing instance or user and `AuthorizationError`
for tenant membership or permission failures.

The lifecycle commands above are idempotent: suspending a suspended instance, resuming a
running one, terminating a terminated one, or cancelling a `cancelling` or
`cancelled` one returns the instance unchanged.

`CancelProcessInstanceCommand` undoes completed work before it ends the
instance; `TerminateProcessInstanceCommand` does not. Cancel records
`process_instance_cancel_requested` with the acting user, stops the main flow,
closes its open work items, and runs the compensation handlers of every
completed, uncompensated activity in the root scope and in subprocesses that
are still running, newest completion first. Without such handlers, the
instance is `cancelled` at once. Otherwise it is `cancelling` while handlers
wait for people or timers, and becomes `cancelled`, with a
`process_instance_cancelled` event that names the user who cancelled, once they
all finish. A handler failure
raises `CompensationExecutionError` or `ServiceTaskExecutionError` and puts the
instance in `error`, as for any compensation failure; `RetryProcessInstanceCommand`
resumes the undo, which still ends `cancelled`. Terminating a `cancelling`
instance stops the remaining undo. See
[Cancel a process instance](../how-to/run-compensation.md#cancel-a-process-instance).

### `ErrorProcessInstanceCommand`

Marks a process instance as `error`.

It takes the following fields:

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | `str` | Yes | |
| `process_instance_id` | `int` | Yes | |
| `user_id` | `int \| None` | No | Tenant membership is checked when set |
| `errored_at` | `datetime \| None` | No | |

Returns `ProcessInstanceModel`. Erroring an instance already in `error`
returns it unchanged. This command isn't permission-checked.

Raises:

- `NotFoundError` if the process instance doesn't exist, or `user_id` is set
  and the user doesn't exist.
- `AuthorizationError` if `user_id` is set and the user isn't in the tenant.
- `InvalidStateError` for `complete`, `terminated` and `cancelled` instances, and
  for one that is being cancelled. Terminate that one instead.

### `ScheduleProcessInstanceRetryCommand`

Stores a delayed retry job for a process instance in `error`.

It takes the following fields:

| Field | Type | Required |
|---|---|---|
| `tenant_id` | `str` | Yes |
| `process_instance_id` | `int` | Yes |
| `user_id` | `int` | Yes |
| `retry_at` | `datetime` | Yes |
| `scheduled_at` | `datetime \| None` | No |

Returns `SchedulerJobModel`. There's at most one retry job per instance:
scheduling another updates the existing job.

Raises:

- `NotFoundError` if the process instance or user doesn't exist.
- `AuthorizationError` if the user is outside the tenant or lacks the
  `process.retry` permission.
- `InvalidStateError` if the instance isn't in `error`, or if an isolated
  failed Script Task cannot be restarted by process retry. Use
  `RetryFailedTaskCommand` for that task run.

When `run_due_scheduler_jobs` reaches the job, it runs the normal retry on the
same instance, as described in
[About scheduling](../explanation/scheduling.md#scheduled-retry-lifecycle).

## Queries

All queries are read-only. The following table lists each one:

| Query | Fields | Returns | Raises |
|---|---|---|---|
| `GetTaskRetryAvailabilityQuery` | `tenant_id`, `process_instance_id`, `task_run_id`, `user_id` | `TaskRetryAvailability`; includes retry allowance and safe attempt history when the task policy is known | `NotFoundError` if the instance or user doesn't exist; `AuthorizationError` if the user isn't in the tenant or lacks `task.retry` |
| `GetProcessInstanceQuery` | `tenant_id`, `process_instance_id` | `ProcessInstanceModel` | `NotFoundError` if the instance doesn't exist |
| `GetPendingTasksQuery` | `tenant_id`, `user_id: int \| None` | `list[WorkItemModel]`, ordered by ID; only the user's work items when `user_id` is set | `NotFoundError` or `AuthorizationError` if `user_id` is set and the user doesn't exist or isn't in the tenant |
| `GetProcessInstanceCompensationsQuery` | `tenant_id`, `process_instance_id` | `list[CompensationRecordModel]`, ordered by completion sequence | `NotFoundError` if the instance does not exist in the tenant |
| `GetProcessInstanceEventsQuery` | `tenant_id`, `process_instance_id` | `list[ProcessInstanceEventModel]`, ordered by `occurred_at` and ID | `NotFoundError` if the instance doesn't exist |
| `GetProcessInstanceMetadataQuery` | `tenant_id`, `process_instance_id` | `list[ProcessInstanceMetadataModel]`, ordered by key and ID | `NotFoundError` if the instance doesn't exist |
| `ListProcessInstancesQuery` | `tenant_id`, `status: ProcessInstanceStatus \| str \| None` | `list[ProcessInstanceModel]`, ordered by ID | None |
| `ListErrorProcessInstancesQuery` | `tenant_id` | `list[ProcessInstanceModel]` in `error` | None |
| `ListSuspendedProcessInstancesQuery` | `tenant_id` | `list[ProcessInstanceModel]` in `suspended` | None |
| `ListTerminatedProcessInstancesQuery` | `tenant_id` | `list[ProcessInstanceModel]` in `terminated` | None |

There's no cross-tenant read path.

A `WorkItemModel` holds the claim state of one human task: `id`,
`process_instance_id`, `task_guid`, `lane_assignment_id`, `actual_owner_id`,
`completed_by_user_id`, `task_status`, and `completed`. It reads display
details from the underlying task through properties, such as `task_name`,
`task_title`, and `lane_name`.
[About the workflow data model](../explanation/workflow-data-model.md)
explains the split.

## Scheduler

The scheduler entry point has the following signature:

```python
api.run_due_scheduler_jobs(
    session_or_connection,
    *,
    now=None,
    limit=100,
    worker_id="inline",
    tenant_id=None,
    call_activity_resolver=None,
)
```

Runs due timer starts, intermediate and boundary timers, recurring timer
starts, scheduled retries, collaboration messages, conditional starts, and
fact source polls. It's a service
function, not a command, because your application calls it from a worker loop,
not on behalf of a user. It takes the following parameters:

A timer start first records a durable occurrence and advances its schedule.
A later poll creates the process instance from that occurrence. The returned
count includes each scheduling and execution job that was completed.

| Parameter | Description |
|---|---|
| `session_or_connection` | A `Session` or `Connection`, with the same transaction rules as the dispatchers |
| `now` | A timezone-aware `datetime` that overrides the current time when deciding what's due, for tests or external clocks |
| `limit` | The most jobs to run in one call. Must be greater than zero. |
| `worker_id` | A non-blank ID stored on each job while this call has it claimed |
| `tenant_id` | Runs only this tenant's jobs |
| `call_activity_resolver` | Optional tenant-aware resolver used when a scheduled Timer Start creates an instance that references external Call Activities |

Returns the number of due jobs processed. A collaboration message deferred
while it waits for a unique recipient is counted when delivered. A queued
message for a resolved event-based gateway activation is counted when the
scheduler discards it.

Raises:

- `ValidationError` if `limit` isn't positive or `worker_id` is blank.
- `BpmnCoreError` if one or more jobs fail. The call runs the whole batch
  first. If one job failed, it raises that job's error; if several failed, it
  raises one error that lists each failed job key.

[Run timers and scheduled retries](../how-to/run-timers-and-retries.md) shows
how to call it.

## Conditional starts and facts

Conditional start events start an instance when a condition over a process
model's facts turns from false to true. These are service functions, not
commands: each takes a `Session` or `Connection` and keyword arguments, and
leaves the transaction to the caller.
[Start processes when a condition becomes true](../how-to/start-processes-on-conditions.md)
shows how to use them.

| Function | Description |
|---|---|
| `reconcile_conditional_starts(session, *, tenant_id, process_model_identifier, active_definition_ids, timestamp=None)` | Activates the conditional starts of the given definitions and deactivates the model's others. On activation, every key whose condition is already true starts one instance. An empty list stops watching and drops pending starts. Returns one outcome per evaluated start and key. |
| `write_process_model_facts(session, *, tenant_id, process_model_identifier, values, source, source_ref, key=None, delivery_id=None, timestamp=None)` | Saves facts for one key and evaluates the active starts that read a changed fact and match the write's key mode. `source` is `push`, `workflow`, or `pull`. A repeated `delivery_id` returns the first write's result, also when the writes run concurrently. Returns `FactWriteResult`. |
| `list_process_model_facts(session, *, tenant_id, process_model_identifier, key=None)` | The current facts, optionally for one key |
| `list_process_model_fact_log(session, *, tenant_id, process_model_identifier, key=None, limit=50, offset=0)` | Fact changes with their start outcomes, newest first |
| `list_conditional_starts(session, *, tenant_id, process_model_identifier)` | Each active start as `{"start": ConditionalStartModel, "states": [ConditionalStartStateModel, ...]}`, with its memory per key |
| `save_fact_source(session, *, tenant_id, process_model_identifier, name, connector, parameters, value_path, interval_seconds, items_path=None, key_path=None, enabled=True, timestamp=None)` | Creates or replaces a scheduled connector read that fills the fact `name`. With `items_path` and `key_path`, each reply is a snapshot of every key: a key the source wrote before and no longer lists is dropped and its starts re-arm. |
| `list_fact_sources(session, *, tenant_id, process_model_identifier)` | The model's fact sources, by name |
| `delete_fact_source(session, *, tenant_id, process_model_identifier, name)` | Deletes a fact source and its poll job |
| `prune_process_model_fact_log(session, *, tenant_id, older_than)` | Deletes fact log entries recorded before `older_than`. Returns the count. |

`FactWriteResult` has `changed` (the fact names whose value changed), `starts`
(one outcome per evaluated start), and `replayed`. Each outcome is a dict with
`bpmnProcessId`, `startEventId`, `result`, `action`, and, for an evaluation
error, `error`. `action` is one of `queued`, `held`, `rearmed`, `none`,
`waiting_for_facts`, `error`, `skipped_active`, or `refused_loop`.

A queued start runs from `run_due_scheduler_jobs`. The instance receives every
fact of its key as variables, plus the key under the start's `key` name, and
the metadata `conditional_start_event`, `conditional_start_key`, and
`conditional_start_depth`. Script tasks can call
`set_fact(model, name, value, key=None)`; a chain of `MAX_START_DEPTH` (10)
starts that feed each other is refused as a loop.

Starting a definition by hand whose only start events are conditional needs
start data (`start_data` or `submission_metadata`) that meets one of the conditions. Without it,
`StartConditionNotMetError` is raised and no instance is created. A
collaboration participant whose only start events are conditional can't be
started by hand: that raises `ValidationError` with
`CONDITIONAL_START_ONLY_MESSAGE`. An invalid condition or
option fails `ImportBpmnProcessDefinitionCommand` with `ValidationError`.

## Service task hooks

The following names make up the service task extension point:

| Name | Kind | Description |
|---|---|---|
| `ServiceTaskConnector` | Protocol | `connector_key`, `list_commands()`, and `execute(request) -> ServiceTaskResult` |
| `ServiceTaskCommandDefinition` | Dataclass | One connector command: `connector_key`, `command_name`, `display_name`, `description`, `parameters`, `metadata` |
| `ServiceTaskParameterDefinition` | Dataclass | One command parameter: `name`, `parameter_type`, `required`, `description`, `metadata` |
| `ServiceTaskContext` | Dataclass | Where the call comes from: `tenant_id`, `process_instance_id`, `process_definition_id`, `task_guid`, `task_name`, `task_type`, `metadata` |
| `ServiceTaskRequest` | Dataclass | One invocation: `operation_id`, `parameters`, `context`, `task_data`, `callback_url`, `metadata` |
| `ServiceTaskResult` | Dataclass | The connector's answer: `payload`, which must be JSON-serializable, and `metadata` |
| `ServiceTaskRegistry` | Class | Maps connector keys to connectors: `register_connector`, `unregister_connector`, `get_connector`, `list_connectors`, `list_commands`, `get_command`, and `execute(request)` |
| `ServiceTaskRegistryFactory` | Type | A callable `() -> ServiceTaskRegistry` |
| `ConnectorProxyServiceTaskConnector` | Class | A connector that calls one connector key of `m8flow-connector-proxy` |
| `build_service_task_operation_id(connector_key, command_name)` | Function | Returns `<connector_key>/<command_name>` |
| `split_service_task_operation_id(operation_id)` | Function | Validates an operation ID and returns `(connector_key, command_name)` |
| `fetch_connector_proxy_command_definitions(...)` | Function | Reads the proxy's `/v1/commands` catalog as command definitions |
| `build_connector_proxy_service_task_connectors(...)` | Function | Groups the proxy catalog into one connector per connector key |
| `build_connector_proxy_service_task_registry(base_url, *, timeout_seconds=...)` | Function | Builds a registry from a proxy base URL. Raises `ValidationError` unless `base_url` is an absolute `http` or `https` URL |
| `service_task_registry_scope(registry_or_factory)` | Context manager | Installs a registry for a block of calls |
| `set_default_service_task_registry_factory(factory)` | Function | Installs a registry factory for the whole process |

`ServiceTaskContext.task_guid` identifies the runtime task run and remains
stable when that run is retried from a saved workflow checkpoint. Connectors
can use it as an idempotency key; retries can repeat external effects, so core
does not provide exactly-once execution for connector calls.

A connector failure reaches the caller as `ServiceTaskExecutionError`.
Give it an `error_code`, as in
`ServiceTaskExecutionError(message, error_code="HttpError404")`, to make the
failure a BPMN error: an error boundary or error event subprocess with that
code, or with no code, catches it, and the instance carries on instead of
failing. The connector proxy client sets `error_code` from the
`error.error_code` field of the proxy's reply, or to `ConnectorTimeout` when
the proxy doesn't answer in time. See [BPMN support](bpmn-support.md).

`response_body` holds what the remote service answered. It may contain private
data, so core keeps it out of the message. Show it only to users who may see
task data, and mask secrets in it before the error leaves your registry.

Core keeps why a task failed in the workflow snapshot, under `m8f_error` in the
task's `internal_data`. The boundary event or event subprocess that catches the
error gets the same details:

| Key | Value |
|---|---|
| `code` | The BPMN error code, or null for a failure no error event can catch |
| `message` | The script's or connector's failure message. For any other exception, only its type |
| `time` | When it failed, in UTC (ISO 8601) |
| `task_guid`, `task_id`, `task_name` | The task that failed: its GUID, BPMN element ID and name |
| `response_body` | The first 4,000 characters of the response body, when there is one |

A task's own details are removed when it runs again.

[About service task execution](../explanation/service-task-execution.md)
explains when a failure is saved even if the caller rolls back.

## Authorization hooks

The following names make up the authorization extension point:

| Name | Kind | Description |
|---|---|---|
| `AuthorizationPolicy` | Protocol | `authorize(session, request) -> AuthorizationDecision` |
| `AuthorizationPolicyFactory` | Type | A callable that returns an `AuthorizationPolicy` |
| `AuthorizationRequest` | Dataclass | `tenant_id`, `actor_user_id`, `command_key`, `permission`, `resource_type`, `resource_id`, `metadata` |
| `AuthorizationDecision` | Dataclass | `allowed: bool`, `reason: str \| None` |
| `DatabaseAuthorizationPolicy` | Class | The default policy, based on role grants stored in the database |
| `authorization_policy_scope(policy_or_factory)` | Context manager | Installs a policy for a block of calls |
| `set_default_authorization_policy_factory(factory)` | Function | Installs a policy factory for the whole process |

The command key constants, and the resource each command is checked against,
are the following:

| Constant | Value | Resource type | Resource ID |
|---|---|---|---|
| `PROCESS_DEFINITION_IMPORT_COMMAND` | `"process_definition.import"` | `process_definition` | The `bpmn_identifier` |
| `PROCESS_START_COMMAND` | `"process.start"` | `process_model` | The process model identifier |
| `PROCESS_SUSPEND_COMMAND` | `"process.suspend"` | `process_instance` | The instance ID |
| `PROCESS_RESUME_COMMAND` | `"process.resume"` | `process_instance` | The instance ID |
| `PROCESS_RETRY_COMMAND` | `"process.retry"` | `process_instance` | The instance ID |
| `PROCESS_TERMINATE_COMMAND` | `"process.terminate"` | `process_instance` | The instance ID |
| `PROCESS_CANCEL_COMMAND` | `"process.cancel"` | `process_instance` | The instance ID |
| `TASK_CLAIM_COMMAND` | `"task.claim"` | `task` | The task GUID |
| `TASK_COMPLETE_COMMAND` | `"task.complete"` | `task` | The task GUID |
| `TASK_UNCLAIM_COMMAND` | `"task.unclaim"` | `task` | The task GUID |
| `TASK_REASSIGN_COMMAND` | `"task.reassign"` | `task` | The task GUID |
| `TASK_OVERRIDE_COMMAND` | `"task.override"` | `tenant` | The tenant ID |
| `TASK_CROSS_GROUP_COMMAND` | `"task.reassign_cross_group"` | `tenant` | The tenant ID |
| `TASK_RETRY_COMMAND` | `"task.retry"` | `process_instance` | The instance ID |

For `process.start` and the task commands, the request also
carries `metadata`, such as the work item's lane and owner or the process
definition identifiers.

## Runtime helpers

Three lower-level helpers are exported for callers that need direct access to
the workflow runtime:

| Function | Description |
|---|---|
| `advance_process_instance_workflow(session, *, tenant_id, process_instance_id, completed_task_guid, completed_at=None, task_payload=None, task_data=None)` | Restores an initialized workflow, records `task_payload` and `task_data` (inside a multi-instance iteration, applies them to that iteration only), completes the given runtime task GUID, advances the process, and saves the new state Raises `ValidationError` if `task_data` isn't JSON serializable. |
| `validate_compensation_bpmn(source_bpmn_xml)` | Checks compensation bindings, embedded compensation event subprocesses, and Transaction Cancel Event placement in BPMN XML (`str` or `bytes`). Raises `ValidationError` for unsupported forms. Imports also check executable specs and optional DMN. |
| `resolve_lane_assignment_id(lane_name, tenant_id=None)` | Converts a lane name into the stable positive integer that m8flow uses as a lane group ID. With `tenant_id`, the group is qualified as `<tenant_id>:<lane_name>`, so equal lane names in different tenants never share a group. |
| `assign_pending_tasks_for_user(session, *, tenant_id, user_id)` | Adds the user, labelled `lane_assignment`, as a potential owner of every incomplete work item in the tenant whose lane group they currently belong to and that they don't already own, for example after you sync directory membership. Returns only the newly assigned work items, ordered by ID, or `[]` when there is nothing to add. It doesn't claim, change task status, consult `lane_owners`, or touch work items without a lane group. Raises `NotFoundError` if the user doesn't exist and `AuthorizationError` if the user isn't in the tenant; nothing is written in either case. |

## Enums

`ProcessInstanceStatus` has the following values: `cancelled`, `cancelling`,
`complete`, `error`, `not_started`, `running`, `suspended`, `terminated`,
`user_input_required`, and `waiting`.

The values fall into three groups. `cancelled`, `complete`, `error`, and
`terminated` are terminal: the instance doesn't advance on its own, although
`error` instances can still be retried. `cancelling`, `not_started`,
`running`, `user_input_required`, and `waiting` are active. `suspended` is neither terminal nor active.
`ProcessInstanceModel.has_terminal_status()` returns `True` when an instance is
in a terminal status and `False` otherwise, including when `status` isn't set
yet. `ProcessInstanceModel.active_statuses()` is a class method that returns
the five active values as strings, in no guaranteed order, and can be passed
directly to `ProcessInstanceModel.status.in_(...)`.

`ProcessLifecycleEventType` covers events that concern the whole process
instance. It has nine values:

- `process_instance_created`
- `process_instance_suspended`
- `process_instance_resumed`
- `process_instance_error`
- `process_instance_retried`
- `process_instance_completed`
- `process_instance_terminated`
- `process_instance_cancel_requested`
- `process_instance_cancelled`

`TaskEventType` covers task and compensation-handler outcomes. Its values are
`task_completed`, `task_failed`, `task_cancelled`, `compensation_started`,
`compensation_completed`, and `compensation_failed`.

The member order of either enum isn't part of the contract; compare values as
a set. Each member equals its stored string value.

The following event type strings aren't part of the vocabulary. Recording any
of them raises `ValidationError`. Rows that already hold one of them are
returned exactly as stored, with their stored `category`:

- `process_instance_force_run`
- `process_instance_migrated`
- `process_instance_rewound_to_task`
- `process_instance_suspended_for_error`
- `task_data_edited`
- `task_executed_manually`
- `task_skipped`

`ProcessInstanceEventCategory` has the values `process` and `task`. Every
stored event has one, derived from its type.

`WorkItemUserAddedBy` records why a user is a potential owner of a work item.
It has three values:

- `process_initiator`: the user started the instance, and the task has no
  lane or is in one of the definition's `initiator_lanes`.
- `lane_owner`: the user is named for the task's lane in `lane_owners`.
- `lane_assignment`: the user is a member of the task's lane group and isn't
  a named lane owner.

Assigning `WorkItemUserModel.added_by` accepts one of these values, a
`WorkItemUserAddedBy` member, or `None` ("origin not recorded"); anything else
raises `ValidationError`. Rows that already hold another string, such as
`guest` or `manual`, load and work as before and return the stored string.
The label never affects who can claim or complete a work item.

## Errors

If a compensation handler fails after core flushes the recovery checkpoint,
the raised error has `compensation_recovery_flushed=True`. Commit the caller's
transaction to retain the checkpoint for `RetryProcessInstanceCommand`.

Every public error is a subclass of `BpmnCoreError`. Each one also subclasses
a built-in exception, so you can catch either:

```text
BpmnCoreError
|- ValidationError            (also ValueError)
|  |- InvalidStateError       (also ValueError)
|  |  `- DuplicateBusinessKeyError (also ValueError)
|  |- StartConditionNotMetError (also ValueError)
|  `- CallActivityResolutionError (also ValueError)
|- AuthorizationError         (also PermissionError)
|- NotFoundError              (also LookupError)
|  `- UnknownTaskRunError     (also LookupError)
|- CompensationExecutionError (also RuntimeError)
`- ServiceTaskExecutionError  (also RuntimeError)
```

`RetryInstanceStateError`, `NonRetryableTaskError`, and
`TaskRetryLimitExceededError` are more specific `InvalidStateError` types.

The following table shows when each error is raised:

| Error | Raised when | Raised by |
|---|---|---|
| `ValidationError` | Input is malformed or contradictory, such as an ambiguous `bpmn_process_id`, an invalid `initiator_lanes` value, an invalid event type, an invalid `WorkItemUserModel.added_by` label, or invalid scheduler arguments | Import, initialize, event, and scheduler calls |
| `InvalidStateError` | The entity's state doesn't allow the operation, such as claiming a completed work item or suspending a terminated instance | Task and lifecycle commands |
| `DuplicateBusinessKeyError` | An instance of the same process model already holds the business key. Carries `process_model_identifier`, `business_key`, `process_instance_id`, and `status` | Create and initialize from a definition |
| `AuthorizationError` | The user isn't in the tenant, lacks the command permission, isn't a potential owner, or doesn't own the claim | Any call that takes a `user_id` |
| `NotFoundError` | The entity doesn't exist in the tenant | Any call that loads a user, work item, instance, or definition |
| `UnknownTaskRunError` | The supplied task-run ID is unknown or stale, or its checkpoint is missing, malformed, unsupported, or belongs to another task | `RetryFailedTaskCommand` |
| `RetryInstanceStateError` | The instance isn't in `error` | `RetryFailedTaskCommand` |
| `NonRetryableTaskError` | The selected run isn't the sole current failed Service Task or Script Task | `RetryFailedTaskCommand` |
| `TaskRetryLimitExceededError` | The run used all configured manual retries | `RetryFailedTaskCommand` |
| `StartConditionNotMetError` | A conditional-only process is started with data that meets none of its start conditions; no instance is created | Initialize from a definition, or initialize an existing instance's workflow |
| `CallActivityResolutionError` | A called process is missing, ambiguous, or invalid | Initialize a workflow containing a call activity |
| `CompensationExecutionError` | A non-connector undo handler failed | Initialize, complete-task, retry, and scheduler calls |
| `ServiceTaskExecutionError` | A BPMN service task failed in its connector | Initialize, complete-task, retry, and scheduler calls |

`examples/errors_demo.py` demonstrates validation, lookup, tenant, and state
errors through public calls. See
[Run the examples](../how-to/run-the-examples.md#run-the-sqlite-examples).

## Compensation

`GetProcessInstanceCompensationsQuery` is a frozen, slotted query with required
`tenant_id: str` first and `process_instance_id: int` second. The matching
service is `get_process_instance_compensations(session, *, tenant_id,
process_instance_id)`. It returns all registered occurrences, including those
not yet selected by a throw, ordered by ascending `completion_sequence`.

Stable `CompensationRecordModel` attributes are `id`, `process_instance_id`,
`source_task_guid`, `activity_id`, `scope_id`, `completion_sequence`,
`handler_id`, `handler_task_guid`, `run_id`, `throw_task_guid`, `status`,
`attempts`, `failure_details`, `created_at`, and `updated_at`. Handler/run/throw
identifiers are nullable before invocation. An implicit subprocess record has
no `handler_id`; its child handlers implement default compensation. A completed
subprocess with an inline compensation event subprocess instead records the
inline subprocess ID as `handler_id` and runs it with its completion snapshot.
Inline handler outputs remain isolated from main process data. Root-process
inline handlers and recursive compensation inside them remain unsupported.

`CompensationStatus` values are `available`, `queued`, `running`, `completed`,
`failed`, and `cancelled`. `TaskEventType` additionally accepts
`compensation_started`, `compensation_completed`, and `compensation_failed`;
these events have category `task` and identify the handler through `task_guid`.
A retry adds another started event and increments the record's `attempts`.

For service calls inside compensation, `ServiceTaskContext.metadata` includes
`compensation`, a mapping with `source_task_guid`, `scope_id`, `run_id`, and
`idempotency_key`. The key remains stable when retrying the same invocation.
Use it for connector-side deduplication of uncertain external operations.

`CompensationExecutionError(BpmnCoreError, RuntimeError)` reports a
non-connector handler execution failure. Connector failures keep their existing
`ServiceTaskExecutionError` type. Either failure stops compensation and marks
the instance `error`; existing retry commands resume it. Start, initialization,
task completion, retry, and scheduler operations can encounter these errors.
Malformed/unsupported compensation models raise `ValidationError` at import or
initialization. Continuing a legacy compensation instance without a completion
journal raises `InvalidStateError`. Completing a suspended compensation task
also raises `InvalidStateError` before changing its payload or completion state.

Compensation changes use the caller's transaction on every execution path.
Catch and commit a handler failure to retain it for retry; rollback discards
that transaction's compensation progress. This differs from the autonomous
failure recovery used by non-compensation service-task workflows. See
[Run compensation handlers](../how-to/run-compensation.md).


## Persistent BPMN Data Stores

Register a `DataStoreProvider` with
`set_default_data_store_provider_factory(factory)` or temporarily select one
with `data_store_provider_scope(provider)`. The factory returns an implementation
of `read(context) -> DataStoreSnapshot` and
`write(context, value, expected_version) -> DataStoreSnapshot`.
`DataStoreProviderFactory` names that callable type.

`DataStoreContext` is a frozen, slotted dataclass with fields, in order:
`tenant_id`, `store_key`, `session`, `process_instance_id=None`,
`process_definition_id=None`, `task_guid=None`. The session is the actual
executing SQLAlchemy session; the core supplies the owning tenant rather than
reading a tenant from script data. `DataStoreSnapshot` is frozen and slotted,
with fields `value` (a strict JSON document) and `version` (a non-negative
integer, excluding booleans). Provider reads are validated before recording a
revision or loading task data, including output-only observations. Write-response
revisions are validated inside the outputs' savepoint before updating observations
and must be strictly greater than the corresponding observed revision.
Malformed values or revisions raise `DataStoreExecutionError`; an invalid write
response rolls back all outputs from that task and leaves observations unchanged.
Missing stores return `{}` at revision `0`; a write returns an increased
revision, which may advance by more than one. Providers must enforce expected
revisions atomically.

Providers must perform reads and writes through `context.session`. Every write
must participate in that session's current transaction and the core's active
savepoint. Providers must not use independent sessions, connections, or external
stores, and must never commit or roll back. Multiple outputs from a task share
a `context.session.begin_nested()` savepoint; rollback of all outputs on a
conflict or invalid write response is guaranteed only when every provider write
uses that same transaction and savepoint. An independently persisted output
cannot be undone by the core's savepoint and violates the provider contract.

The BPMN dataStore ID identifies both the tenant-wide store and the script
variable. Input associations load it; output associations persist it. Output-only
tasks observe a revision before executing. Observations survive workflow
serialization, while provider instances and sessions are rebound on execution.

`validate_data_store_bpmn(source)` validates declarations and references without
calling provider read/write methods. A provider must be registered before
importing a definition with stores. Store keys match
`[A-Za-z_][A-Za-z0-9_.-]{0,254}`. Names are display labels, not implementation
class names. Non-JSON values raise `DataStoreExecutionError` (`BpmnCoreError`).
Stale writes raise `DataStoreConflictError` (`InvalidStateError`). No values are
included in these errors. Callers may commit the failed workflow state, then
explicitly retry with `RetryProcessInstanceCommand`; retry reloads store inputs
and revisions. Rollback undoes workflow and store changes together.

## Task variable search

Declare approved scalar values with `m8flow:searchVariable` inside BPMN
`extensionElements`. The namespace is `https://m8flow.io/schema/bpmn/1.0`.
Place a declaration on a process to make a process value searchable. Place it
on a user task to bind a value in that specific runtime task's scope. Use
`source` on a task declaration to give the local field a different name from
its task-data key, such as a parallel iteration's input item.

```xml
<bpmn:extensionElements xmlns:m8flow="https://m8flow.io/schema/bpmn/1.0">
  <m8flow:searchVariable name="amount" type="number" />
</bpmn:extensionElements>
```

Supported types are `string`, `number`, `boolean`, and `date`. Dates accept
ISO dates or offset timestamps and normalize to UTC. The query uses
`api.task_variable_search.list_fields`, `validate_search_field`, `conditions`,
`sort_value`, and `load_columns`. The host supplies tenant and candidate
predicates. Pass the caller's authorized task identities to `list_fields` for
discovery and pass authorized work items to `load_columns` for projection.
Operators are `eq`, `neq`, and `in` for all types, `gt`, `gteq`, `lt`, and
`lteq` for numbers and dates, and case-insensitive `like` and `not_like` for
strings. An absent value satisfies no comparison.

`configure_model` replaces the allowlist for a tenant/model across its versions.
Pass BPMN XML with declarations linked to existing process and user-task IDs.
Both `configure_model` and `configure_definition` raise `ValidationError` for
malformed XML or XML containing a document type, including stored BPMN source.
An empty model configuration disables model declarations. Configuration changes
withdraw removed variables immediately. The writer indexes only task-local
mapped values, including iteration items and values submitted to the declared
task. Completion captures both scopes in the caller's workflow transaction.

Call `backfill_page` inside a tenant-scoped transaction and persist its returned
cursor after committing. An optional model and upper instance ID bound a run.
An open item uses its saved workflow state. Historical backfill can use a
persisted completed task's explicit local mappings. Completed process-scope
values predating the projection can be missing because they lack a trustworthy
completion-time snapshot.
