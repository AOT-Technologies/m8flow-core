<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Database schema

This page lists the tables that m8flow-core's ORM models define. The library
ships the models in `m8flow_core.models` and, in `alembic/versions/`, an immutable
Alembic baseline plus additive revisions. The baseline, `k2l3m4n5o6p7`, has
no parent and builds the 1.0 schema on an empty database. The signal revision
`l3m4n5o6p7q8` and compensation revision `compensation_journal` form one
branch. The merge revision `m8f_merge_runtime` joins it with the collaboration
revision `m8f_collaboration_01`. The following revisions,
`m8f_instance_definition_tenant` and `m8f_instance_process_tenant`, enforce
tenant ownership of an instance's definition and BPMN process. The
`message_correlation` revision adds external message correlation, and
`signal_start_progress` records progress for Parallel Multiple Signal Starts.
`conditional_start_watcher` adds conditional starts and `task_retry_attempts`
stores accepted manual task retry attempts. `m8f_merge_retry_heads` joins
these branches. The `task_assignment` revision adds claim timestamps and
assignment audit details. `merge_task_assignment_retry` joins the assignment
and retry migration histories. The `task_search_variables` revision adds the
task search configuration and variable index tables. The current head,
`process_instance_business_key`, adds the business key column and its unique
index. See
[Upgrade to 1.0](../how-to/upgrade-to-1.0.md) for existing databases.

Table and column names are part of the compatibility contract, because host
applications such as m8flow share the database. Renaming or removing one is a
breaking change and ships only in a new major version; see the
[versioning policy](versioning.md). Don't write to these tables directly; use the
[public API](api.md).

## Conventions

Every table follows these conventions:

- Timestamps are timezone-aware `DateTime` columns that hold UTC values, named
  `created_at`, `updated_at`, `started_at`, `ended_at`, `run_at`, or
  `occurred_at`. No column stores epoch seconds.
- Tenant-owned tables have an `m8f_tenant_id` column, a foreign key to
  `m8flow_tenant.id`. Every library read and write filters on it.
- Constraint and index names use the `m8f_` prefix.

## Tables

The library defines the following tables:

| Table | Model | Tenant-owned | Holds |
|---|---|---|---|
| `m8flow_tenant` | `M8flowTenantModel` | No | Tenants: ID, name, slug, and status |
| `user` | `UserModel` | No | Users, with `service`, `service_id`, and the identity fields `realm_identifier`, `external_org_id`, and `external_user_id` |
| `m8f_group` | `GroupModel` | No | Groups, scoped to a tenant by a `<tenant>:<name>` identifier |
| `user_group_assignment` | `UserGroupAssignmentModel` | No | Group membership |
| `principal` | `PrincipalModel` | No | The user or group that a permission is granted to |
| `permission_target` | `PermissionTargetModel` | No | A command and a resource: `command`, `resource_type`, and an optional `resource_id` |
| `permission_assignment` | `PermissionAssignmentModel` | No | A grant of a target to a principal, with a permission and `permit` or `deny` |
| `bpmn_process_definition` | `BpmnProcessDefinitionModel` | Yes | Imported BPMN and DMN source and properties, such as `lane_owners` and `initiator_lanes` |
| `process_model_bpmn_version` | `ProcessModelBpmnVersionModel` | Yes | Versions of a process model's BPMN |
| `process_instance` | `ProcessInstanceModel` | Yes | Process instances: status, initiator, timestamps, `workflow_engine_version`, and nullable `collaboration_correlation_key` and `business_key` |
| `bpmn_process` | `BpmnProcessModel` | Yes | The serialized workflow of a process instance |
| `task_definition` | `TaskDefinitionModel` | Yes | BPMN task specifications |
| `task` | `TaskModel` | Yes | Runtime task state, using SpiffWorkflow state names such as `READY` and `COMPLETED` |
| `work_item` | `WorkItemModel` | Yes | Claim state of a human task: lane, owner, nullable UTC `claimed_at`, completing user, status, and `completed` |
| `work_item_user` | `WorkItemUserModel` | Yes | The potential owners of a work item. The library writes `added_by` as `process_initiator`, `lane_owner`, or `lane_assignment`; hosts may also write `NULL`. Other values already stored, such as `guest` or `manual`, are read back as-is |
| `json_data` | `JsonDataModel` | Yes | Process and task data payloads, keyed by `(m8f_tenant_id, hash)` |
| `process_instance_event` | `ProcessInstanceEventModel` | Yes | Event history: `event_type`, `category`, `occurred_at`, the acting user, and optional `assignment` JSON describing a work item, previous and new owners, and the reassignment comment |
| `process_instance_metadata` | `ProcessInstanceMetadataModel` | Yes | Key and value pairs, including task payload values |
| `task_retry_attempt` | `TaskRetryAttemptModel` | Yes | Accepted manual retries per task run, including actor, attempt number, timestamps, outcome, request metadata, and failure details |
| `scheduler_job` | `SchedulerJobModel` | Yes | Due timers, retries, and collaboration messages. [About scheduling](../explanation/scheduling.md#the-scheduler-job-table) lists its columns. |
| `future_task` | `FutureTaskModel` | Yes | Runtime tasks waiting to run, with `run_at` and `queued_to_run_at` |
| `conditional_start` | `ConditionalStartModel` | Yes | Conditional start events of each definition. See [Conditional starts and facts](#conditional-starts-and-facts). |
| `conditional_start_state` | `ConditionalStartStateModel` | Yes | Each conditional start's memory per key |
| `process_model_fact` | `ProcessModelFactModel` | Yes | The latest value of each fact, per process model and key |
| `process_model_fact_log` | `ProcessModelFactLogModel` | Yes | Every fact change and what it started |
| `process_model_fact_source` | `ProcessModelFactSourceModel` | Yes | Scheduled connector reads that fill a fact |

## External message correlation

| Table | Stable columns |
|---|---|
| `message_subscription` | `m8f_tenant_id`, `process_instance_id`, `task_guid`, `process_definition_id`, `message_name`, `property_paths`, `correlation_digest` |
| `message_delivery_receipt` | `m8f_tenant_id`, `delivery_id`, `request_digest`, `process_instance_id`, `task_guid`, `outcome`, `delivered_at` |

A subscription identifies a waiting task within a tenant and instance. An
event-based gateway has one subscription per external message branch, each with
its own `task_guid`.
`property_paths` holds the message retrieval paths by BPMN property ID.
`correlation_digest` indexes the canonical, typed key. The subscription
references its instance and definition through tenant-qualified foreign keys.
Receipts use `(m8f_tenant_id, delivery_id)` as their primary key and retain
the original target IDs so replay still works after an instance is purged.

## Collaboration correlation

Collaboration definitions store their participant and Message Flow registry in
`bpmn_process_definition.properties_json`, exposed as `collaboration_metadata`.
The `m8f_collaboration_01` migration adds the nullable, 255-character
`process_instance.collaboration_correlation_key` and an index over tenant,
definition, BPMN version, and key. Existing instances have a null key.

## Business keys

The `process_instance_business_key` migration adds the nullable, 255-character
`process_instance.business_key`. The partial unique index
`uq_process_instance_active_business_key` covers tenant, process model
identifier, and key, for rows that have a key and whose status isn't
`complete`, `terminated`, or `cancelled`. The trigger
`process_instance_business_key_fixed` refuses an update that changes a key.
Existing instances have a null key.
See [Business keys](api.md#business-keys).

### Correlation expression persistence

`message_subscription.property_paths` retains its existing text/JSON encoding.
Legacy values are relative-path strings; Python expressions are represented as
`{"language":"python","body":"..."}` values. Workflow snapshots carry the same
retrieval and binding profiles. Collaboration scheduler jobs additionally store
`message_payload` and `correlation_digest`; old unkeyed jobs default to an empty
payload. These additions reuse existing columns and require no schema migration.

## Process instance references

The nullable `bpmn_process_definition_id` and `bpmn_process_id` each form a
composite foreign key with `m8f_tenant_id`. Each key matches
`(m8f_tenant_id, id)` on its parent table, which has a unique index on those
columns. If either migration finds an invalid reference, correct the reported
instance's reference before retrying.

## Signal registry

The signal tables have tenant-qualified ownership and remain in the
caller's transaction. Publications and receipts retain audit history when
subscriptions retire. Foreign keys from receipts to publications/subscriptions
include `m8f_tenant_id`, preventing cross-tenant associations. Subscription
references to definitions and instances, publication references to source
instances, and receipt references to resulting instances also use tenant-qualified
foreign keys. External publications may omit the source instance. The migration
adds composite unique indexes on `(m8f_tenant_id, id)` to the process instance
and definition tables.

| Table | Stable columns |
|---|---|
| `signal_registry_state` | `m8f_tenant_id` (primary key), `version` |
| `signal_publication` | `id`, `m8f_tenant_id`, `occurrence_id`, `signal_name`, `payload_json`, `source_process_instance_id`, `source_task_guid`, `published_by_user_id`, `published_at` |
| `signal_subscription` | `id`, `m8f_tenant_id`, `subscription_key`, `signal_name`, `kind`, `process_instance_id`, `definition_id`, `scope_id`, `task_guid`, `task_spec_name`, `process_model_identifier`, `repeatable`, `active`, `reserved`, `created_at` |
| `signal_delivery` | `id`, `m8f_tenant_id`, `publication_id`, `subscription_id`, `status`, `attempts`, `retry_at`, `delivered_at`, `last_error`, `process_instance_id` |
| `signal_start_progress` | `m8f_tenant_id`, `subscription_id`, `publication_id` |

Parallel Multiple progress records the first received publication for each
required subscription. Both references are tenant-qualified. Completion and
release retirement remove the progress rows in the same transaction.

Occurrence IDs are unique per tenant. Subscription keys identify an activation
or persistent handler within the tenant. Receipt uniqueness is
`(m8f_tenant_id, publication_id, subscription_id)`. Subscription `kind` is
`start`, `catch`, `boundary`, or `event_subprocess`. A `start` requires a
definition and no instance. The other kinds require an instance. Receipt
`status` is
`pending`, `delivered`, or `skipped`. All timestamps use UTC datetimes.
`payload_json` accepts JSON null and arbitrary JSON values. Source identifiers
are retained audit references; they are not cascading foreign keys.

## Conditional starts and facts

Revision `conditional_start_watcher` adds five tenant-owned tables. Each has
`id` and `m8f_tenant_id`. Facts and memory are kept per process model, not per
definition, so a new version keeps the previous one's results.

| Table | Stable columns |
|---|---|
| `conditional_start` | `definition_id`, `process_model_identifier`, `bpmn_process_id`, `start_event_id`, `condition_expression`, `fact_names`, `key_name`, `single_active`, `hold_for_seconds`, `active`, `created_at` |
| `conditional_start_state` | `process_model_identifier`, `bpmn_process_id`, `start_event_id`, `fact_key`, `last_result`, `true_since`, `last_fired_at`, `last_process_instance_id`, `last_error`, `evaluated_at` |
| `process_model_fact` | `process_model_identifier`, `fact_key`, `name`, `value_json`, `updated_at`, `updated_by` |
| `process_model_fact_log` | `process_model_identifier`, `fact_key`, `changes_json`, `source`, `source_ref`, `delivery_id`, `outcome_json`, `recorded_at` |
| `process_model_fact_source` | `process_model_identifier`, `name`, `connector`, `parameters_json`, `items_path`, `key_path`, `value_path`, `interval_seconds`, `enabled`, `failure_count`, `last_run_at`, `last_success_at`, `last_error`, `created_at`, `updated_at` |

`conditional_start` is unique per definition, process, and start event, and
references its definition. `conditional_start_state` is unique per process
model, process, start event, and key. `process_model_fact` is unique per
process model, key, and name. `fact_key` is an empty string for unkeyed facts.
`process_model_fact_log.source` is `push`, `workflow`, or `pull`, and
`delivery_id` is unique per process model. Each `changes_json` entry is
`{"old": ..., "new": ...}`; a key dropped by a fact source snapshot adds
`"removed": true`. `process_model_fact_source` is unique per process model and
name.

## Tenant-scoped JSON payloads

The `task_search_configuration` table stores the tenant/model allowlist.
The `task_search_variable` table projects its scalar values for work items. Its
key includes the tenant, process instance, scope, runtime task GUID, and
variable name. A live process-scoped row uses an empty task GUID. Completion
snapshots use the completed task GUID for both scopes. The instance foreign
key cascades deletion of live and historical values. Configuration versions
keep retired projections out of query results.

The projection uses typed string, numeric, boolean, and UTC date columns.
String equality checks an indexed digest and the full value. Pattern matching
uses case-folded text. This projection is independent of the runtime data
used to resume or retry a workflow.

`json_data` has the composite primary key `(m8f_tenant_id, hash)`, so equal
payloads in two tenants are two rows. Three columns refer to it by hash:

| Table | Column |
|---|---|
| `bpmn_process` | `json_data_hash` |
| `task` | `json_data_hash` |
| `task` | `python_env_data_hash` |

These references have no database foreign key. The library always resolves
them with the referencing row's tenant and the hash together.

## Related pages

- [Upgrade to 1.0](../how-to/upgrade-to-1.0.md): what changed from 0.x
- [About the workflow data model](../explanation/workflow-data-model.md)
- [Public API reference](api.md)

## Compensation journal

Revision `compensation_journal` adds three tenant-owned tables. Each has `id`,
`m8f_tenant_id`, `process_instance_id`, `created_at`, and `updated_at`.

| Table | Model | Additional columns |
|---|---|---|
| `compensation_scope` | `CompensationScopeModel` | `scope_id`, nullable `parent_scope_id`, `activity_id`, `completed`, `data_hash` |
| `compensation_run` | `CompensationRunModel` | `run_id`, `throw_task_guid`, `scope_id`, `wait_for_completion`, `status` |
| `compensation_record` | `CompensationRecordModel` | `source_task_guid`, `activity_id`, `scope_id`, `completion_sequence`, nullable `handler_id`, `handler_task_guid`, `run_id`, `throw_task_guid`, `failure_details`, `workflow_state_hash`; required `status`, `attempts`, `data_hash` |

Scope IDs identify runtime occurrences. Completion sequences are strictly
increasing within an instance and determine reverse compensation order.
Uniqueness constraints cover tenant/instance/scope, tenant/instance/throw,
tenant/instance/source occurrence, and tenant/instance/completion sequence.
All three tables reference the tenant and the process instance. The foreign key
on `(m8f_tenant_id, process_instance_id)` must match
`(process_instance.m8f_tenant_id, process_instance.id)`. Each journal table
also indexes the tenant and process-instance columns. Timestamps are
timezone-aware UTC values.

`data_hash` and `workflow_state_hash` refer to `json_data` using both tenant
and hash, without hash-only foreign keys. The owning workflow snapshot carries
the complete recovery image, including private handler specifications, active
handler trees, scopes, and journal state. Journal tables provide its queryable
projection. Snapshot, projection, work items, and events are persisted together
in the caller's transaction; restarting uses committed progress.

## Host-provided Data Store persistence

The Data Store extension adds no core-owned tables or migrations. The host
implements `DataStoreProvider` and owns its document/revision schema, tenant
foreign keys, isolation policies, and migrations. Provider reads and writes must
use `context.session`. Every write must participate in its current transaction
and the core's active output savepoint, without provider-owned commits or
rollbacks. Independent sessions, connections, and external stores violate this
contract: their writes cannot be rolled back by the core when a later task
output fails.
