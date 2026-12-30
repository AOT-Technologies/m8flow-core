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

- Complex gateways continue once when their `activationCondition` holds, such as
  after two of three parallel reviews. The condition can use `activationCount`,
  the number of branches that have arrived. The remaining branches stay open and
  end at the gateway. Import rejects a joining complex gateway without a valid
  condition.
