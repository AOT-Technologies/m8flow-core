<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# BPMN support

This page lists the BPMN 2.0 and DMN elements that m8flow-core runs and
tests. The engine is [SpiffWorkflow](https://github.com/sartography/SpiffWorkflow),
so BPMN files use SpiffWorkflow's dialect, including its
`spiffworkflow` extension elements.

"Supported" means the element is covered by the tests or examples. Other
elements may parse and run through SpiffWorkflow, but they aren't tested and
the library doesn't guarantee them.

## Definitions

A definition must meet the following rules:

- Import one executable process or one collaboration with two or more
  distinct executable participants. Pass `bpmn_process_id` to start an
  executable participant from a collaboration.
- A definition can include one DMN file next to the BPMN, imported with
  `source_dmn_xml`. To use several DMN documents, or documents with several
  decisions, the host supplies
  [decision sources](api.md#decision-sources) instead.
- Collaborations with one participant and its lane set are supported.
- A cross-pool collaboration requires at least two executable participants.
  A file with one executable pool next to black-box or non-executable pools
  imports as a single-process definition. The message events, Receive Tasks and
  correlation subscriptions of its non-executable pools are ignored. A
  collaboration with no executable pool is rejected.

## Supported elements

The following elements are supported:

| Element | Notes |
|---|---|
| Start event (none) | |
| End event (none) | |
| Message Start Event | Starts a participant through a direct, modeled cross-pool Message Flow. |
| Receive Task | External delivery to a named `messageRef` in a single-process definition, optionally with BPMN correlation keys. The task must already be waiting; `instantiate="true"` and event-based gateway targets are unsupported. |
| Intermediate Message Catch Event | Waits for a modeled cross-pool message or [an external message](../how-to/correlate-messages.md). A modeled route can deliver to an unkeyed collaboration catch within the shared group. |
| Intermediate Message Throw Event and Message End Event | Queue a scheduler job for each modeled route to a supported event. |
| Signal intermediate/end throw | Publishes successfully with zero or more listeners; local delivery is immediate |
| Signal intermediate catch | Receives matching publications while waiting |
| Signal boundary event | Interrupting and repeatable non-interrupting handlers |
| Conditional start event, started by hand | A process whose only start events are conditional can be started by hand from its start data (`start_data` or `submission_metadata`), checked before the instance is created. An unset variable counts as false; data that meets no condition raises `StartConditionNotMetError` and creates nothing. With several conditional starts it starts when any holds and the others are cancelled; when several hold it still starts and runs once; a condition that fails to evaluate raises `ValidationError`. Whitespace around the condition text is ignored. This is separate from the condition watcher, which starts instances from facts (see the conditional start event row below). |
| Signal start event | Creates one instance per matching active start subscription and occurrence in a single-process definition |
| Multiple and Parallel Multiple signal start events | For a single-process definition, any signal starts a Multiple Start. A Parallel Multiple Start waits for each distinct modeled signal and then resets. |
| Signal event subprocess | Interrupting and repeatable non-interrupting starts, including nested scopes and human tasks |
| Sequence flow with condition expression | Python expressions evaluated against task data |
| User task | Becomes a human task that users claim and complete |
| Manual task | Becomes a human task, like a user task |
| Compensation boundary/throw/end events | Associations to task/subprocess handlers, `activityRef`, both `waitForCompletion` values, durable reverse completion order and nested default compensation. See [Run compensation handlers](../how-to/run-compensation.md). |
| Compensation event subprocesses | A regular embedded subprocess can contain one inline compensation handler with one compensation-only start event. After the embedded subprocess completes, a compensation throw in the enclosing scope can invoke the handler with that occurrence's completion data. See [Run compensation handlers](../how-to/run-compensation.md#use-a-compensation-event-subprocess). |
| Transaction and Cancel Events | A Cancel End directly inside a Transaction stops its active work and runs compensation before its attached Cancel Boundary Event. |
| Task (untyped) | Becomes a human task, like a user task |
| Script task | Python script run by the SpiffWorkflow script engine |
| Business rule task | Evaluates a DMN decision table from the definition's DMN file, or from the host's [decision sources](api.md#decision-sources). Decision tables only; decisions that require other decisions (DRDs) and literal-expression decisions aren't supported. Cells are Python expressions. |
| Service task | Runs through a registered connector, synchronously. Uses the `spiffworkflow:serviceTaskOperator` extension. See [Call external services](../how-to/call-external-services.md). |
| Manual retry extension | Failed Service Tasks and Script Tasks can be retried in the same instance. `m8flow:manualRetries` in `extensionElements` sets a non-negative per-task limit; when absent, the limit is three additional attempts. See [Retry one failed task](../how-to/retry-failed-task.md). |
| Exclusive gateway | Split and merge |
| Parallel gateway | Split and join |
| Complex gateway | Continues once when its `activationCondition` holds, such as after two of three parallel reviews. See [Complex gateways](#complex-gateways). |
| Exclusive event-based gateway | Races a signal against another signal, a timer, or a modeled message flow from another pool in the same collaboration diagram. In a single-process definition, also races [an external message](../how-to/correlate-messages.md#wait-for-a-message-or-another-event) against a timer, a signal, or another message. The runtime consumes one event and cancels the competing branches. At most one timer catch branch per gateway. |
| Lane and lane set | Drive task assignment, together with `lane_owners` and `initiator_lanes` |
| Timer start event | `timeDate`, an ISO 8601 recurring `timeCycle` such as `R3/PT20S`, or a Camunda-style six-field cron `timeCycle` with an optional year field. Cron supports lists, ranges, steps, month and weekday names, `?`, day-of-month `L`, `W`, and `LW`, and weekday `#`; weekday `L` is rejected. Cron schedules use UTC; each firing creates a new process instance. |
| Conditional start event | Placed directly in a process or pool. Starts an instance when its condition over the process model's facts turns from false to true, per key. Options `key`, `singleActive`, and `holdFor` on `m8flow:conditionalStart`. See [Start processes when a condition becomes true](../how-to/start-processes-on-conditions.md). |
| Timer intermediate catch event | The instance waits until the scheduler fires the timer |
| Interrupting timer boundary event | `timeDate` or `timeDuration`, such as `PT2M`. Cancels the attached task and continues on the timeout path. |
| Errors raised by task code | A script runs `raise BpmnError("CODE")`, or `raise BpmnError("CODE", "message")`, like Camunda's `BpmnError`. A connector raises `ServiceTaskExecutionError(..., error_code="CODE")`; the connector proxy client sets `error_code` from the proxy's reply, such as `HttpError404`, and uses `ConnectorTimeout` when the proxy doesn't answer in time. These errors follow the same rules as an error end event, described under Error and escalation events below. With no matching catcher, the task fails. Any other Python exception, including one from a parameter expression, is never caught as a BPMN error. |
| Call activity | Resolves `calledElement` through the host-supplied tenant-aware resolver. Standard single-source `dataInputAssociation` and `dataOutputAssociation` mappings are supported through the call activity's `ioSpecification` and matching called-process input/output names. Parent endpoints may be properties, data-object references, process `dataInput` sources, or process `dataOutput` targets that belong to their respective sets. Mapped directions transfer only mapped values; directions without associations retain transitional implicit pass-through. Data-store references, assignments, and transformations are rejected. Set links used by mappings are validated and must agree when both ends declare them; selection among multiple alternative sets is unsupported for mapped directions. The child runs in the parent snapshot and parent execution resumes on child completion. See the [resolver contract](api.md#initializeprocessinstancefromdefinitioncommand). |
| Multi-instance activity | Sequential or parallel, once per item of the collection in `loopDataInputRef` (bound to `inputDataItem`) or `loopCardinality` times. Each iteration sees `loopCounter` (zero-based), `nrOfInstances`, `nrOfActiveInstances` and `nrOfCompletedInstances`; those names and the input and output items stay in the iteration. `loopDataOutputRef` collects each `outputDataItem` in input order, and a later activation starts a new collection. `completionCondition` is evaluated after each iteration and, in a parallel loop, cancels the iterations still running. |
| Timer event subprocess | A `subProcess` with `triggeredByEvent="true"` and a timer start event (`timeDate` or `timeDuration`, counted from when its scope starts). The scheduler fires it inside the running instance. An interrupting one (`isInterrupting` is `true` by default) cancels the rest of its scope; one with `isInterrupting="false"` runs beside the main path, once per scope. Needs SpiffWorkflow 3.2.0 or later. |
| Conditional event subprocess | A start event with a `conditionalEventDefinition`. The condition is a Python expression over the scope's current data, checked after every step; it starts the handler each time it changes from false to true while the scope runs. A variable that isn't set yet counts as false; any other evaluation error is raised as a `WorkflowTaskException` on the start event. Interrupting and non-interrupting. |
| Multiple and Parallel Multiple event subprocess | A start event with several definitions: signals, at most one timer and at most one condition. A Multiple start fires on the first of them; with `parallelMultiple="true"` it fires once all of them have occurred, and what it has seen so far is kept with the instance. Interrupting and non-interrupting. A non-interrupting one is armed again after each start, but its timer fires once per scope. |
| Error and escalation events | Error end events and escalation throw and end events, caught by boundary events or by event subprocesses with an error or escalation start event. The nearest matching catcher handles the event, starting at the activity that threw it and moving out: boundary events on an activity it runs inside (a sub-process, multi-instance activity or call activity), then the event subprocesses of each scope. A boundary on a parallel activity never catches. A catcher with no code catches any event of its type. An error always interrupts the caught activity or scope, even with `cancelActivity="false"` or `isInterrupting="false"`. An interrupting escalation handler does too; one with either attribute set to `false` runs beside the main path. A handler that throws again passes the event outward, never to itself. The `spiffworkflow:variableName` extension on the `bpmn:error` receives `{"code", "message"}`, or the `payloadExpression` value when an error end event sets one. An uncaught escalation is ignored. An uncaught error end event puts the instance into error. |

Event subprocesses that listen inside an active scope run with that scope's
current data, including form values submitted after the scope started. When the
scope's own flow finishes, it withdraws waiting handlers and completes after
any running handlers finish (BPMN 2.0, section 13.4.4).

Signals need a host-run delivery loop for recipients outside the throwing
instance. See [Publish and deliver BPMN signals](../how-to/publish-signals.md).

Timers need a scheduler loop. See
[Run timers and scheduled retries](../how-to/run-timers-and-retries.md).

Collaboration message delivery also uses the scheduler. Draw the flow directly
between top-level Message Events in different executable pools. Give each
event one inline `messageEventDefinition` with the same `messageRef`.
A flow's optional `messageRef` must agree with
the events. Other valid flow shapes, including flows attached to a pool
boundary, are preserved as metadata.

## Complex gateways

- The `activationCondition` is a Python expression over the merged data of the
  branches that have arrived, checked each time a branch arrives. It can use
  `activationCount`, the number of branches that have arrived:
  `activationCount >= 2` continues after any two. Process data named
  `activationCount` isn't visible to the condition. Set variables that a branch
  may not have written yet, for example to `None`, before the split.
- When the condition holds, the gateway merges the arrived branches and continues
  once. The other branches stay open, and so do their user tasks. A branch that
  arrives later ends at the gateway without continuing the process again, and the
  instance completes only after every branch has ended.
- What a late branch changed is passed to the work still open behind the gateway
  and to the final process data. A value that this work has already changed
  itself is kept.
- In a loop, the gateway starts a new round only after the open branches of the
  previous round have arrived or can no longer arrive.
- If the condition is false and no other branch can still arrive, the instance
  goes into `error`. The same happens when the condition can't be evaluated.
- `RetryProcessInstanceCommand` evaluates a failed gateway again. To correct a
  value that the condition uses, upsert it as metadata first. If the condition
  still can't be evaluated but another branch can arrive, the instance continues,
  and the gateway decides when that branch arrives.
- Outgoing flows without a condition are always taken; flows with a condition are
  taken when it holds. The default flow is taken when nothing else is.
- Import raises `ValidationError` when a complex gateway that joins several flows
  has no `activationCondition`, or when the condition isn't valid Python. A
  gateway with one incoming flow needs no condition.

## Exclusive event-based gateway acceptance criteria

- An exclusive event-based gateway with signal and timer catch branches deploys
  when it has at most one timer catch branch.
- A signal catch can also race another signal catch or an Intermediate Message
  Catch Event targeted by a modeled message flow from another pool in the same
  BPMN diagram. The message flow targets the exact catch even when multiple
  messages have the same display name.
- The first event consumed by the runtime wins. Competing branches are cancelled
  and their signal subscriptions and timer waits are retired. The scheduler
  discards queued messages for a resolved activation.
- Late signals, timers, and modeled messages cannot reopen the resolved gateway,
  including when a process loops back to it after a restart. An early modeled
  message can wait for the first activation. A fresh message can target a later
  activation once it is waiting. Signals from another tenant cannot affect the race.
- If timer processing is delayed, a signal published after the timer's due time
  can still win when consumed first. Once the timer is consumed, a later signal
  cannot change the selected branch. Occurrence timestamps do not select the
  winner.
- A gateway with more than one timer catch branch is rejected with
  `ValidationError` naming the gateway. This restriction applies during import,
  initialization and restoration of unsupported stored gateway specs.
- Import and initialization reject parallel and instantiating event-based
  gateways with `ValidationError` naming the gateway.
- Separate gateways may each have a timer, including when they are active
  concurrently in one instance. Resolving one gateway preserves another
  gateway's pending timer and signal subscription across restarts. Independent
  timer catches remain supported.
- In a single-process definition, `CorrelateMessageCommand` delivers to a message
  catch after the gateway and selects its branch. The message's correlation key
  must match. A message that loses the race raises `NotFoundError`.
- Receive Tasks are outside the supported gateway branch types. With several
  executable pools, a message catch after the gateway needs a modeled message
  flow.

## Task assignment

A human task becomes a work item. Its potential owners, the users who can
claim it, depend on the task's lane. Lane names are compared after trimming
outer whitespace, ignoring case. A lane element with no `name`, or a name that
is empty or only whitespace, counts as no lane.

1. **No lane.** The user who started the instance is the only potential
   owner, labelled `process_initiator`.
2. **Initiator lane.** A lane listed in
   `properties_json["initiator_lanes"]` behaves like no lane: the initiator
   only, labelled `process_initiator`. `lane_owners` and the lane group are not
   consulted. A lane is never an initiator lane because of its name.
3. **Named lane owners.** For any other lane, the users listed for it in
   `lane_owners` are potential owners, labelled `lane_owner`. The mapping
   comes from `properties_json["lane_owners"]`, unless the task's data has a
   `lane_owners` mapping (for example, set by an earlier script task), which
   replaces all of it: a lane that mapping leaves out has no named owners.
   A `lane_owners` value submitted with a form, start data, facts, or process
   metadata is ignored, so people can't choose who works on later tasks.
   Identifiers that match no user in the tenant are skipped with a logged
   warning.
4. **Named owners don't join the lane group.** Being named makes a user an
   owner of that task only, not of other tasks in the lane. A script's
   `lane_owners` stays in the process data, so later tasks of the same
   instance use it too. To go back to the definition's owners, set
   `lane_owners = None` in a later script. Setting `lane_owners = {}` instead
   removes every named owner, including the definition's, so later tasks go to
   the lane group only.
5. **Lane group members.** Each tenant has one group per lane. Every other
   tenant member of the lane group is a potential owner, labelled
   `lane_assignment`.
6. **One row per user.** A user appears once per work item. A named owner who
   is also a group member is labelled `lane_owner`.
7. **No owners.** A work item with no potential owners waits as `READY` until
   your application adds some, for example with
   `assign_pending_tasks_for_user`.

When a task is materialized again, for example after a resume or retry, users
who now qualify are added. Existing potential owners are never removed.

Instances started by a timer start event have the tenant's scheduler system
user as initiator, so put their human tasks in a lane.

`initiator_lanes` is validated at import: it must be a list of non-empty lane
names that exist in the BPMN, and none of them may also be a key in
`lane_owners`.

## Not supported yet

The following elements and behaviors aren't covered:

- Message routing beyond the supported collaboration event pairs
- External message delivery that creates participant instances through top-level starts
- Signal starts for collaboration participants
- Event subprocesses, other than the documented timer, conditional, signal,
  Multiple, Parallel Multiple, error, escalation and embedded compensation forms
- Non-interrupting boundary events other than signals
- Multiple/Parallel Multiple events outside the supported top-level
  signal starts and event subprocess starts
- Parallel or instantiating event-based gateways
- Asynchronous service tasks that complete through a callback
- Conversations and Choreographies, which are ignored; correlation keys must
  sit directly on the collaboration

[Limitations](limitations.md#advanced-bpmn-coverage) describes each of them.

## Related pages

- [Limitations](limitations.md)
- [Run the examples](../how-to/run-the-examples.md): the examples cover most
  supported elements
- [About scheduling](../explanation/scheduling.md)

### Compensation boundaries

Handlers marked `isForCompensation` remain outside normal sequence flow.
Human handlers, including those nested in handler subprocesses, become normal
work items. Completed subprocesses retain their scope data; explicit handlers
replace default recursive compensation. Parent throws exclude active
subprocesses. Inline compensation event subprocesses use the completed parent
occurrence's data and replace default child compensation. Validation rejects
mixed event definitions on a compensation start, root-process inline handlers,
recursive compensation inside inline handlers, and a competing compensation
handler on the same embedded subprocess. It also rejects other event-subprocess
combinations, loop or multi-instance characteristics, call activities, and BPMN
error handling in compensation models. Standard timer date/duration literals
and existing Spiff timer expressions are accepted in compensation models.

## Collaboration correlation expressions

Collaboration receivers support complete BPMN correlation keys, properties,
subscriptions and bindings alongside the shared collaboration grouping key.
Relative paths and explicitly marked or inherited Python expressions are
supported. See [message correlation](../how-to/correlate-messages.md#correlation-in-collaborations).
This does not expand conversation/choreography routing or external message-start
instantiation. Existing supported collaboration message destinations remain the
boundary of this feature.

## Persistent Data Store references

BPMN `dataStore`, `dataStoreReference`, input associations and output associations
are supported with a registered `DataStoreProvider`. One strictly JSON-compatible
document is shared by key within a tenant across definitions and instances.
The key is the declaration ID; its name and a reference ID are display/modeling
metadata. An unwritten store reads as `{}`. Stale writes fail rather than losing
another instance's update. See the public API reference and
`examples/persistent_data_store.bpmn`.
