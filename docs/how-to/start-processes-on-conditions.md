<!--
SPDX-FileCopyrightText: 2026 AOT Technologies

SPDX-License-Identifier: Apache-2.0
-->

# Start processes when a condition becomes true

A conditional start event starts an instance when its condition turns from
false to true. The condition reads **facts**: named JSON values that your
application stores per process model, and optionally per key such as a product
code. Only a fact write re-evaluates conditions; the library doesn't watch
instance data or external systems on its own.

## Model the start event

Place the start event directly in a process, or in a collaboration pool:

```xml
<bpmn:startEvent id="StockLow">
  <bpmn:extensionElements>
    <m8flow:conditionalStart key="sku" singleActive="true" holdFor="PT10M" />
  </bpmn:extensionElements>
  <bpmn:conditionalEventDefinition>
    <bpmn:condition xsi:type="bpmn:tFormalExpression">stock_level &lt; 50</bpmn:condition>
  </bpmn:conditionalEventDefinition>
</bpmn:startEvent>
```

The `m8flow` prefix is `https://m8flow.io/schema/bpmn/1.0`. Every option is
optional:

| Option | Meaning |
|---|---|
| `key` | Names the item the facts describe. Facts and start decisions are tracked per key, and the instance receives the key as a variable of this name. |
| `singleActive="true"` | Skips a start while the previous instance for the key is still open. |
| `holdFor` | An ISO 8601 duration the condition must stay true before the start. It's rounded up to whole seconds. |

The condition is a Python expression. Every name it reads, other than the key
and Python builtins, is a fact name. An expression that reads no facts, an
invalid key name, or an invalid `holdFor` fails the import with
`ValidationError`. A Multiple start event can include a condition too.

## Publish the definition

Importing a definition records its conditional starts as inactive. Activate
them with `reconcile_conditional_starts`, passing every definition the release
publishes:

```python
from m8flow_core import api

api.reconcile_conditional_starts(
    session,
    tenant_id=tenant_id,
    process_model_identifier="inventory/reorder",
    active_definition_ids=[definition.id],
)
```

Every key whose condition is already true starts one instance. Memory is kept
per process model, so publishing a new version whose condition is still true
starts nothing new. Pass an empty list to stop watching; pending starts are
dropped. A process whose only start events are conditional can't be started by
hand: the start command raises `ValidationError` with
`CONDITIONAL_START_ONLY_MESSAGE`.

## Write facts

```python
result = api.write_process_model_facts(
    session,
    tenant_id=tenant_id,
    process_model_identifier="inventory/reorder",
    values={"stock_level": 40, "supplier": "Acme"},
    key="A1",
    source="push",
    source_ref="erp-webhook",
    delivery_id="erp-event-981",
)
```

Values written together are evaluated together. Unchanged values do nothing.
A write with a key evaluates only keyed starts, and a write without one only
unkeyed starts. Repeating a `delivery_id` returns the first write's result with
`replayed=True`, even when the two writes run concurrently or the model's key
setup changed in between.

`result.starts` has one entry per start event evaluated, with `action` set to
`queued`, `held`, `rearmed`, `none`, `waiting_for_facts` (a fact the condition
reads isn't set yet), `error`, `skipped_active`, or `refused_loop`.

A queued start runs on the next `run_due_scheduler_jobs` call. The instance
receives every fact of its key as variables, plus the key itself, and the
metadata `conditional_start_event`, `conditional_start_key`, and
`conditional_start_depth`. It starts again only after the condition has been
false.

## Write facts from a script

A script task can call `set_fact(model, name, value, key=None)` to write a fact
of any process model in the same tenant. A chain of ten starts that feed each
other is refused as a loop, with the reason kept on the start's state.

## Poll a connector for facts

`save_fact_source` schedules a connector read that fills one fact:

```python
api.save_fact_source(
    session,
    tenant_id=tenant_id,
    process_model_identifier="inventory/reorder",
    name="stock_level",
    connector="erp/Stock",
    parameters={},
    items_path="items",
    key_path="sku",
    value_path="qty",
    interval_seconds=300,
)
```

Paths are dotted and can include list indexes. Without `items_path` and
`key_path`, `value_path` reads one unkeyed value. With them, each reply is a
snapshot of every key: a key the source wrote before and no longer lists is
dropped, and its starts re-arm. A value written by someone else since is left
alone. A failed read, including any exception the connector raises, increments
`failure_count`, records `last_error`, and doubles the interval, up to an hour.
A database error is not recorded on the source: the poll job fails and retries.

## Read and prune

`list_process_model_facts`, `list_process_model_fact_log`,
`list_conditional_starts`, and `list_fact_sources` read the current state. The
fact log keeps every change with its outcome; delete old entries with
`prune_process_model_fact_log(session, tenant_id=..., older_than=...)`.

See the [public API reference](../reference/api.md#conditional-starts-and-facts)
for signatures and the [database schema](../reference/database-schema.md#conditional-starts-and-facts)
for the tables.
