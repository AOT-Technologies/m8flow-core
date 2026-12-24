#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Start instances when a process model's facts make a start condition true.

A process model keeps facts: the latest value of each name, per key. Writing
facts re-evaluates the model's active conditional start events for that key.
Only a change from false to true starts an instance, and the start runs from
a scheduler job, so a slow or failing workflow never blocks the write.

The caller owns the transaction. Writes for one process model serialize on
its conditional start rows.
"""

from __future__ import annotations

import ast
import builtins
import hashlib
import json
import math
from collections.abc import Callable, Collection, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from defusedxml import ElementTree
from SpiffWorkflow.bpmn.specs.event_definitions.timer import TimerEventDefinition
from sqlalchemy import CursorResult, delete, insert, select
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from m8flow_core.errors import ValidationError
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.conditional_starts import (
    FACT_SOURCES,
    ConditionalStartModel,
    ConditionalStartStateModel,
    ProcessModelFactLogModel,
    ProcessModelFactModel,
    ProcessModelFactSourceModel,
)
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.scheduler_job import SchedulerJobModel, SchedulerJobType
from m8flow_core.services.scheduler_jobs import (
    delete_scheduler_job,
    upsert_scheduler_job,
)

BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
M8FLOW_NAMESPACE = "https://m8flow.io/schema/bpmn/1.0"
M8FLOW = "{" + M8FLOW_NAMESPACE + "}"

# A start queued by a workflow that was itself started by a condition is one
# level deeper. Past this depth, workflows are feeding each other in a loop.
MAX_START_DEPTH = 10
# Facts of a model without a key are stored under the empty key.
NO_KEY = ""
METADATA_START_EVENT = "conditional_start_event"
METADATA_KEY = "conditional_start_key"
METADATA_DEPTH = "conditional_start_depth"
# Depth of the conditional start now running. Its instance runs its scripts
# before its depth metadata exists, so their fact writes read it from here.
_STARTING_DEPTH: ContextVar[int] = ContextVar("conditional_start_depth", default=0)
_MAX_TEXT = 255
_SCRIPT_GLOBALS = {"BpmnError", "set_fact"}


@dataclass(frozen=True)
class ParsedConditionalStart:
    bpmn_process_id: str
    start_event_id: str
    expression: str
    fact_names: tuple[str, ...]
    key_name: str | None
    single_active: bool
    hold_for_seconds: int | None


@dataclass
class FactWriteResult:
    changed: list[str]
    starts: list[dict[str, Any]] = field(default_factory=list)
    replayed: bool = False


# ---------------------------------------------------------------------------
# Parsing


def parse_conditional_starts(bpmn_xml: str | bytes) -> list[ParsedConditionalStart]:
    """Read every conditional start event placed directly in a process.

    Conditional starts of event subprocesses run inside a live instance and
    are left to the workflow engine. A non-executable process never starts.
    """
    source = bpmn_xml.encode() if isinstance(bpmn_xml, str) else bpmn_xml
    root = ElementTree.fromstring(source)
    parsed: list[ParsedConditionalStart] = []
    for process in root.iter(f"{BPMN}process"):
        if process.get("isExecutable") in {"false", "0"}:
            continue
        for start in process.findall(f"{BPMN}startEvent"):
            condition = start.find(f"{BPMN}conditionalEventDefinition")
            if condition is None:
                continue
            parsed.append(_parse_start(process.get("id") or "", start, condition))
    return parsed


def starts_only_on_conditions(
    bpmn_xml: str | bytes, bpmn_process_id: str | None
) -> bool:
    """Whether the process to start has no start event but pure conditional ones.

    Checked before an instance row exists, so a refused manual start leaves
    nothing behind. With no process id, only a single executable process counts.
    """
    source = bpmn_xml.encode() if isinstance(bpmn_xml, str) else bpmn_xml
    processes = [
        process
        for process in ElementTree.fromstring(source).iter(f"{BPMN}process")
        if (
            process.get("id") == bpmn_process_id
            if bpmn_process_id is not None
            else process.get("isExecutable") == "true"
        )
    ]
    if len(processes) != 1:
        return False
    starts = processes[0].findall(f"{BPMN}startEvent")
    return bool(starts) and all(
        [child.tag for child in start if child.tag.endswith("EventDefinition")]
        == [f"{BPMN}conditionalEventDefinition"]
        for start in starts
    )


def _parse_start(
    process_id: str, start: Any, definition: Any
) -> ParsedConditionalStart:
    start_id = start.get("id") or ""
    label = f"Conditional start event '{start_id}' of process '{process_id}'"
    if start.get("parallelMultiple") == "true":
        raise ValidationError(
            f"{label} is a Parallel Multiple start. A condition can only be "
            "combined with other triggers as alternatives."
        )
    expression = (definition.findtext(f"{BPMN}condition") or "").strip()
    if not expression:
        raise ValidationError(f"{label} has no condition")
    options = start.find(f"{BPMN}extensionElements/{M8FLOW}conditionalStart")
    attributes = {} if options is None else options.attrib
    key_name = (attributes.get("key") or "").strip() or None
    if key_name is not None and not key_name.isidentifier():
        raise ValidationError(f"{label} has an invalid key name {key_name!r}")
    single_active = attributes.get("singleActive", "false").strip().lower()
    if single_active not in {"true", "false"}:
        raise ValidationError(f"{label}: singleActive must be true or false")
    return ParsedConditionalStart(
        bpmn_process_id=process_id,
        start_event_id=start_id,
        expression=expression,
        fact_names=_fact_names(expression, key_name, label),
        key_name=key_name,
        single_active=single_active == "true",
        hold_for_seconds=_hold_for_seconds(attributes.get("holdFor"), label),
    )


def _fact_names(expression: str, key_name: str | None, label: str) -> tuple[str, ...]:
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise ValidationError(f"{label} has an invalid condition: {exc.msg}") from exc
    bound = {
        node.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    }
    ignored = set(dir(builtins)) | _SCRIPT_GLOBALS | bound | {key_name}
    names = sorted(
        {
            node.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Name)
            and isinstance(node.ctx, ast.Load)
            and node.id not in ignored
        }
    )
    if not names:
        raise ValidationError(
            f"{label} reads no facts, so its condition could never change"
        )
    return tuple(names)


def _hold_for_seconds(value: str | None, label: str) -> int | None:
    if value is None or not value.strip():
        return None
    try:
        parsed = TimerEventDefinition.parse_iso_duration(value.strip())
        start = datetime(2000, 1, 1, tzinfo=UTC)
        seconds = TimerEventDefinition.get_timedelta_from_start(
            parsed, start
        ).total_seconds()
    except Exception as exc:
        raise ValidationError(f"{label}: holdFor must be an ISO 8601 duration") from exc
    if seconds <= 0:
        raise ValidationError(f"{label}: holdFor must be longer than zero")
    # Holds are kept in whole seconds: round up, so a hold is never shorter
    # than asked and a fractional one never becomes no hold at all.
    return math.ceil(float(seconds))


# ---------------------------------------------------------------------------
# Definitions and publication


def sync_definition_conditional_starts(
    session: Session,
    definition: BpmnProcessDefinitionModel,
    timestamp: datetime,
) -> None:
    """Record a definition's conditional starts, inactive until published."""
    if definition.source_bpmn_xml is None:
        return
    existing = {
        (row.bpmn_process_id, row.start_event_id): row
        for row in session.scalars(
            select(ConditionalStartModel).where(
                ConditionalStartModel.m8f_tenant_id == definition.m8f_tenant_id,
                ConditionalStartModel.definition_id == definition.id,
            )
        )
    }
    model = _model_identifier(definition)
    for item in parse_conditional_starts(definition.source_bpmn_xml):
        row = existing.pop((item.bpmn_process_id, item.start_event_id), None)
        if row is None:
            row = ConditionalStartModel(
                m8f_tenant_id=definition.m8f_tenant_id,
                definition_id=definition.id,
                bpmn_process_id=item.bpmn_process_id,
                start_event_id=item.start_event_id,
                active=False,
                created_at=timestamp,
            )
            session.add(row)
        row.process_model_identifier = model
        row.condition_expression = item.expression
        row.fact_names = list(item.fact_names)
        row.key_name = item.key_name
        row.single_active = item.single_active
        row.hold_for_seconds = item.hold_for_seconds
    for stale in existing.values():
        session.delete(stale)
    session.flush()


def reconcile_conditional_starts(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    active_definition_ids: Collection[int],
    timestamp: datetime | None = None,
) -> list[dict[str, Any]]:
    """Make only the published definitions' conditional starts watch facts.

    A release can hold several BPMN files, so pass every definition it
    publishes. Pass none when the model is not published: every start stops
    watching and pending starts are dropped. On activation every key that already has
    facts is evaluated, so a condition that is already true starts one
    instance per key. Memory is kept per model, so a new version whose
    condition is still true starts nothing new.
    """
    timestamp = _timestamp(timestamp)
    rows = list(
        session.scalars(
            select(ConditionalStartModel)
            .where(
                ConditionalStartModel.m8f_tenant_id == tenant_id,
                ConditionalStartModel.process_model_identifier
                == process_model_identifier,
            )
            .order_by(ConditionalStartModel.id)
            .with_for_update()
        )
    )
    for row in rows:
        row.active = row.definition_id in active_definition_ids
    active = [row for row in rows if row.active]
    if not active:
        _delete_pending_jobs(session, tenant_id, process_model_identifier)
        session.flush()
        return []

    events = {(row.bpmn_process_id, row.start_event_id) for row in active}
    for state in _states(session, tenant_id, process_model_identifier):
        if (state.bpmn_process_id, state.start_event_id) not in events:
            session.delete(state)
    session.flush()

    outcomes: list[dict[str, Any]] = []
    facts_by_key = _facts_by_key(session, tenant_id, process_model_identifier)
    for fact_key, facts in facts_by_key.items():
        for row in active:
            if (row.key_name is None) != (fact_key == NO_KEY):
                continue
            outcome = _evaluate_and_transition(
                session, row, fact_key, facts, timestamp, depth=0
            )
            outcomes.append({**outcome, "key": fact_key})
    session.flush()
    return outcomes


# ---------------------------------------------------------------------------
# Writing facts


def write_process_model_facts(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    values: Mapping[str, Any],
    source: str,
    source_ref: str,
    key: str | None = None,
    delivery_id: str | None = None,
    timestamp: datetime | None = None,
    depth: int = 0,
) -> FactWriteResult:
    """Save facts for one key and start what their change makes true.

    Values written together are evaluated together, so a condition over two
    facts never fires on a half-written pair. Unchanged values do nothing.
    Only starts whose key mode matches the write are evaluated: a keyed write
    never fires an unkeyed start, nor the reverse. Repeating a ``delivery_id``
    returns the first write's result, also when the two run concurrently or
    the model's key setup changed in between.
    """
    timestamp = _timestamp(timestamp)
    if source not in FACT_SOURCES:
        raise ValidationError(f"Unknown fact source {source!r}")
    model = _text(process_model_identifier, "Process model identifier")
    fact_key = NO_KEY if key is None else _text(key, "Fact key")
    names = _fact_values(values)
    if delivery_id is not None:
        delivery_id = _text(delivery_id, "Delivery id")

    active = _active_starts(session, tenant_id, model, lock=True)
    if delivery_id is not None:
        # A repeat replays even if the model's key setup changed since.
        replay = _replay(session, tenant_id, model, delivery_id)
        if replay is not None:
            return replay
    _check_key(active, fact_key)
    entry: dict[str, Any] = {
        "m8f_tenant_id": tenant_id,
        "process_model_identifier": model,
        "fact_key": fact_key,
        "changes_json": {},
        "source": source,
        "source_ref": _text(str(source_ref), "Fact source reference"),
        "delivery_id": delivery_id,
        "outcome_json": [],
        "recorded_at": timestamp,
    }
    if delivery_id is None:
        log = ProcessModelFactLogModel(**entry)
    else:
        claim = _claim_delivery(session, entry)
        if isinstance(claim, FactWriteResult):
            return claim
        log = claim

    stored = {
        fact.name: fact
        for fact in session.scalars(
            select(ProcessModelFactModel).where(
                ProcessModelFactModel.m8f_tenant_id == tenant_id,
                ProcessModelFactModel.process_model_identifier == model,
                ProcessModelFactModel.fact_key == fact_key,
            )
        )
    }
    changes: dict[str, dict[str, Any]] = {}
    updated_by = f"{source}:{source_ref}"
    for name, value in names.items():
        fact = stored.get(name)
        if fact is not None and _same(fact.value_json, value):
            continue
        changes[name] = {"old": None if fact is None else fact.value_json, "new": value}
        if fact is None:
            fact = ProcessModelFactModel(
                m8f_tenant_id=tenant_id,
                process_model_identifier=model,
                fact_key=fact_key,
                name=name,
            )
            session.add(fact)
            stored[name] = fact
        fact.value_json = value
        fact.updated_at = timestamp
        fact.updated_by = updated_by[:_MAX_TEXT]
    if not changes:
        # A claimed delivery keeps its empty entry, so a repeat replays this.
        return FactWriteResult(changed=[])
    session.flush()

    facts = {name: fact.value_json for name, fact in stored.items()}
    outcomes = [
        _evaluate_and_transition(session, row, fact_key, facts, timestamp, depth)
        for row in active
        if set(row.fact_names) & set(changes)
        and (row.key_name is None) == (fact_key == NO_KEY)
    ]
    log.changes_json = changes
    log.outcome_json = outcomes
    session.add(log)
    session.flush()
    return FactWriteResult(changed=sorted(changes), starts=outcomes)


def _claim_delivery(
    session: Session, entry: Mapping[str, Any]
) -> ProcessModelFactLogModel | FactWriteResult:
    """Claim the delivery id, or return the result of the write that holds it.

    The claim is the log entry itself. A concurrent repeat waits on its unique
    constraint, then replays the first write instead of applying. Postgres and
    SQLite skip the conflict without a savepoint: on SQLite, releasing the
    outermost savepoint would commit the claim before the write is done.
    """
    model = ProcessModelFactLogModel
    dialect = session.get_bind().dialect.name
    claimed: int | None
    if dialect in {"postgresql", "sqlite"}:
        dialect_insert = postgresql_insert if dialect == "postgresql" else sqlite_insert
        claimed = session.scalar(
            dialect_insert(model)
            .values(**entry)
            .on_conflict_do_nothing(
                index_elements=[
                    model.m8f_tenant_id,
                    model.process_model_identifier,
                    model.delivery_id,
                ]
            )
            .returning(model.id)
        )
    else:
        try:
            with session.begin_nested():
                result = cast(
                    CursorResult[Any], session.execute(insert(model).values(**entry))
                )
                key = result.inserted_primary_key
                claimed = None if key is None else key[0]
        except IntegrityError:
            claimed = None
    if claimed is not None:
        return session.get_one(model, claimed)
    replay = _replay(
        session,
        entry["m8f_tenant_id"],
        entry["process_model_identifier"],
        entry["delivery_id"],
    )
    if replay is None:
        raise ValidationError(f"Delivery {entry['delivery_id']!r} could not be claimed")
    return replay


def _replay(
    session: Session, tenant_id: str, model: str, delivery_id: str
) -> FactWriteResult | None:
    """The result of the write that holds this delivery id, if any."""
    log = ProcessModelFactLogModel
    replay = session.scalar(
        select(log).where(
            log.m8f_tenant_id == tenant_id,
            log.process_model_identifier == model,
            log.delivery_id == delivery_id,
        )
    )
    if replay is None:
        return None
    return FactWriteResult(
        changed=sorted(replay.changes_json),
        starts=list(replay.outcome_json),
        replayed=True,
    )


def bind_fact_runtime(
    session: Session,
    instance: ProcessInstanceModel,
    workflow: Any,
    timestamp: datetime,
) -> None:
    """Let the instance's scripts write facts with ``set_fact``."""
    from m8flow_core.models.process_instance_metadata import (
        ProcessInstanceMetadataModel,
    )

    def write(model: str, name: str, value: object, key: str | None) -> None:
        depth = session.scalar(
            select(ProcessInstanceMetadataModel.value).where(
                ProcessInstanceMetadataModel.m8f_tenant_id == instance.m8f_tenant_id,
                ProcessInstanceMetadataModel.process_instance_id == instance.id,
                ProcessInstanceMetadataModel.key == METADATA_DEPTH,
            )
        )
        write_process_model_facts(
            session,
            tenant_id=instance.m8f_tenant_id,
            process_model_identifier=model,
            values={name: value},
            key=key,
            source="workflow",
            source_ref=str(instance.id),
            timestamp=timestamp,
            depth=int(depth) if depth and depth.isdigit() else _STARTING_DEPTH.get(),
        )

    workflow._m8f_fact_writer = write


def _fact_values(values: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(values, Mapping) or not values:
        raise ValidationError("Facts must be a non-empty object of names to values")
    checked: dict[str, Any] = {}
    for name, value in values.items():
        if not isinstance(name, str) or not name.isidentifier() or len(name) > 255:
            raise ValidationError(f"Fact name {name!r} must be a Python identifier")
        try:
            json.dumps(value)
        except (TypeError, ValueError) as exc:
            raise ValidationError(f"Fact {name!r} must be a JSON value") from exc
        checked[name] = value
    return checked


def _check_key(active: list[ConditionalStartModel], fact_key: str) -> None:
    if not active:
        return
    keyed = {row.key_name is not None for row in active}
    if fact_key == NO_KEY and keyed == {True}:
        raise ValidationError("This process model tracks facts per key; send a key")
    if fact_key != NO_KEY and keyed == {False}:
        raise ValidationError("This process model has no key; send facts without one")


# ---------------------------------------------------------------------------
# Evaluation and firing


def _evaluate_and_transition(
    session: Session,
    row: ConditionalStartModel,
    fact_key: str,
    facts: Mapping[str, Any],
    timestamp: datetime,
    depth: int,
) -> dict[str, Any]:
    state = _state(session, row, fact_key, timestamp)
    state.evaluated_at = timestamp
    outcome: dict[str, Any] = {
        "bpmnProcessId": row.bpmn_process_id,
        "startEventId": row.start_event_id,
    }
    result, error = evaluate_condition(row, fact_key, facts)
    if error is not None:
        state.last_error = error[:2000]
        return {**outcome, "result": None, "action": "error", "error": error}
    state.last_error = None
    if result is None:
        return {**outcome, "result": None, "action": "waiting_for_facts"}
    if not result:
        was_true = state.last_result is True
        state.last_result = False
        state.true_since = None
        _delete_job(session, row.m8f_tenant_id, _hold_job_key(state))
        return {**outcome, "result": False, "action": "rearmed" if was_true else "none"}
    if state.last_result is True:
        return {**outcome, "result": True, "action": "none"}
    state.last_result = True
    if row.hold_for_seconds:
        state.true_since = timestamp
        _queue_hold(session, row, state, timestamp, depth)
        return {**outcome, "result": True, "action": "held"}
    action = _queue_start(session, row, state, fact_key, facts, timestamp, depth)
    return {**outcome, "result": True, "action": action}


def evaluate_condition(
    row: ConditionalStartModel, fact_key: str, facts: Mapping[str, Any]
) -> tuple[bool | None, str | None]:
    """Return (result, error). A missing fact gives (None, None)."""
    if any(name not in facts for name in row.fact_names):
        return None, None
    from m8flow_core.services.workflow_engine import _script_environment

    context = {name: facts[name] for name in row.fact_names}
    if row.key_name is not None:
        context[row.key_name] = fact_key
    try:
        return bool(
            _script_environment().evaluate(row.condition_expression, context)
        ), None
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"


def _queue_start(
    session: Session,
    row: ConditionalStartModel,
    state: ConditionalStartStateModel,
    fact_key: str,
    facts: Mapping[str, Any],
    timestamp: datetime,
    depth: int,
) -> str:
    if depth >= MAX_START_DEPTH:
        state.last_error = (
            f"Not started: {MAX_START_DEPTH} conditional starts in a row fed "
            "each other, which looks like a loop"
        )
        return "refused_loop"
    if row.single_active and _has_open_instance(session, state):
        return "skipped_active"
    state.last_fired_at = timestamp
    # Every fact of the key, not only the condition's: the process may need more.
    snapshot = dict(facts)
    upsert_scheduler_job(
        session,
        tenant_id=row.m8f_tenant_id,
        job_key=_job_key("conditional_start_occurrence", state, timestamp),
        job_type=SchedulerJobType.conditional_start_occurrence,
        bpmn_process_definition_id=row.definition_id,
        run_at=timestamp,
        payload_json={
            "conditional_start_id": row.id,
            "state_id": state.id,
            "key": fact_key,
            "facts": snapshot,
            "depth": depth + 1,
        },
        updated_at=timestamp,
        created_at=timestamp,
    )
    return "queued"


def _queue_hold(
    session: Session,
    row: ConditionalStartModel,
    state: ConditionalStartStateModel,
    timestamp: datetime,
    depth: int,
) -> None:
    upsert_scheduler_job(
        session,
        tenant_id=row.m8f_tenant_id,
        job_key=_hold_job_key(state),
        job_type=SchedulerJobType.conditional_start_hold,
        bpmn_process_definition_id=row.definition_id,
        run_at=timestamp + timedelta(seconds=row.hold_for_seconds or 0),
        payload_json={
            "conditional_start_id": row.id,
            "state_id": state.id,
            "depth": depth,
        },
        updated_at=timestamp,
        created_at=timestamp,
    )


def _has_open_instance(session: Session, state: ConditionalStartStateModel) -> bool:
    if state.last_process_instance_id is None:
        return False
    instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == state.m8f_tenant_id,
            ProcessInstanceModel.id == state.last_process_instance_id,
        )
    )
    return instance is not None and not instance.has_terminal_status()


# ---------------------------------------------------------------------------
# Scheduler jobs


def execute_conditional_start_occurrence(
    session: Session,
    *,
    job: SchedulerJobModel,
    occurred_at: datetime,
    system_user_id: Callable[[str], int],
    start_instance: Callable[..., ProcessInstanceModel],
) -> None:
    """Start the instance a condition queued, from the facts it saw.

    ``start_instance`` is the runtime's conditional start entry point, passed
    in so this module does not import the workflow runtime.
    """
    payload = job.payload_json if isinstance(job.payload_json, Mapping) else {}
    row, state = _job_rows(session, job, payload)
    # Delete first: the new instance may queue a start with this same key.
    delete_scheduler_job(session, tenant_id=job.m8f_tenant_id, job_key=job.job_key)
    if row is None or state is None or not row.active:
        return
    from m8flow_core.services.process_instances import upsert_process_instance_metadata

    fact_key = str(payload.get("key", NO_KEY))
    data = dict(payload.get("facts") or {})
    if row.key_name is not None:
        data[row.key_name] = fact_key
    depth = int(payload.get("depth", 1))
    depth_token = _STARTING_DEPTH.set(depth)
    # Cleared first, so an error the new instance's own fact writes record
    # (such as a refused loop) is kept.
    state.last_error = None
    try:
        with session.begin_nested():
            instance = start_instance(
                session,
                tenant_id=row.m8f_tenant_id,
                process_definition_id=row.definition_id,
                process_initiator_id=system_user_id(row.m8f_tenant_id),
                start_event_id=row.start_event_id,
                bpmn_process_id=row.bpmn_process_id,
                data=data,
                started_at=occurred_at,
            )
            for name, value in (
                (METADATA_START_EVENT, row.start_event_id),
                (METADATA_KEY, fact_key),
                (METADATA_DEPTH, str(depth)),
            ):
                upsert_process_instance_metadata(
                    session,
                    tenant_id=row.m8f_tenant_id,
                    process_instance_id=instance.id,
                    key=name,
                    value=value,
                    updated_at=occurred_at,
                    created_at=occurred_at,
                )
    except ValidationError as exc:
        state.last_error = str(exc)[:2000]
    else:
        state.last_process_instance_id = instance.id
    finally:
        _STARTING_DEPTH.reset(depth_token)
    session.flush()


def execute_conditional_start_hold(
    session: Session, *, job: SchedulerJobModel, occurred_at: datetime
) -> None:
    """Start once a condition has stayed true for its hold time."""
    payload = job.payload_json if isinstance(job.payload_json, Mapping) else {}
    row, state = _job_rows(session, job, payload)
    delete_scheduler_job(session, tenant_id=job.m8f_tenant_id, job_key=job.job_key)
    if row is None or state is None or not row.active or state.true_since is None:
        return
    facts = _facts_by_key(session, row.m8f_tenant_id, row.process_model_identifier).get(
        state.fact_key, {}
    )
    result, error = evaluate_condition(row, state.fact_key, facts)
    state.evaluated_at = occurred_at
    if error is not None or not result:
        state.last_error = error[:2000] if error else None
        return
    state.true_since = None
    _queue_start(
        session,
        row,
        state,
        state.fact_key,
        facts,
        occurred_at,
        int(payload.get("depth", 0)),
    )


def _job_rows(
    session: Session, job: SchedulerJobModel, payload: Mapping[str, Any]
) -> tuple[ConditionalStartModel | None, ConditionalStartStateModel | None]:
    row = session.scalar(
        select(ConditionalStartModel).where(
            ConditionalStartModel.m8f_tenant_id == job.m8f_tenant_id,
            ConditionalStartModel.id == payload.get("conditional_start_id"),
        )
    )
    state = session.scalar(
        select(ConditionalStartStateModel).where(
            ConditionalStartStateModel.m8f_tenant_id == job.m8f_tenant_id,
            ConditionalStartStateModel.id == payload.get("state_id"),
        )
    )
    return row, state


# ---------------------------------------------------------------------------
# Fact sources (pull)


def save_fact_source(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    name: str,
    connector: str,
    parameters: Mapping[str, Any],
    value_path: str,
    interval_seconds: int,
    items_path: str | None = None,
    key_path: str | None = None,
    enabled: bool = True,
    timestamp: datetime | None = None,
) -> ProcessModelFactSourceModel:
    """Create or replace the scheduled connector read that fills one fact.

    With ``items_path``, each reply is a snapshot of every key: a key the
    source wrote before and no longer lists is dropped from the facts.
    """
    from m8flow_core.services.service_tasks import split_service_task_operation_id

    timestamp = _timestamp(timestamp)
    model = _text(process_model_identifier, "Process model identifier")
    _fact_values({name: None})
    split_service_task_operation_id(connector)
    if not isinstance(parameters, Mapping):
        raise ValidationError("Fact source parameters must be an object")
    if (items_path is None) != (key_path is None):
        raise ValidationError("A keyed fact source needs both items_path and key_path")
    if not isinstance(interval_seconds, int) or interval_seconds < 60:
        raise ValidationError("A fact source runs at most once a minute")
    source = session.scalar(
        select(ProcessModelFactSourceModel).where(
            ProcessModelFactSourceModel.m8f_tenant_id == tenant_id,
            ProcessModelFactSourceModel.process_model_identifier == model,
            ProcessModelFactSourceModel.name == name,
        )
    )
    if source is None:
        source = ProcessModelFactSourceModel(
            m8f_tenant_id=tenant_id,
            process_model_identifier=model,
            name=name,
            failure_count=0,
            created_at=timestamp,
        )
        session.add(source)
    source.connector = connector
    source.parameters_json = dict(parameters)
    source.items_path = items_path
    source.key_path = key_path
    source.value_path = _text(value_path, "Value path")
    source.interval_seconds = interval_seconds
    source.enabled = enabled
    source.updated_at = timestamp
    session.flush()
    _schedule_poll(session, source, timestamp)
    return source


def delete_fact_source(
    session: Session, *, tenant_id: str, process_model_identifier: str, name: str
) -> None:
    source = session.scalar(
        select(ProcessModelFactSourceModel).where(
            ProcessModelFactSourceModel.m8f_tenant_id == tenant_id,
            ProcessModelFactSourceModel.process_model_identifier
            == process_model_identifier,
            ProcessModelFactSourceModel.name == name,
        )
    )
    if source is None:
        return
    _delete_job(session, tenant_id, _poll_job_key(source))
    session.delete(source)
    session.flush()


def execute_fact_source_poll(
    session: Session, *, job: SchedulerJobModel, occurred_at: datetime
) -> None:
    """Read a fact source through its connector and write what changed."""
    from m8flow_core.services.service_tasks import (
        ServiceTaskContext,
        ServiceTaskRequest,
        resolve_service_task_registry,
    )

    payload = job.payload_json if isinstance(job.payload_json, Mapping) else {}
    source = session.scalar(
        select(ProcessModelFactSourceModel).where(
            ProcessModelFactSourceModel.m8f_tenant_id == job.m8f_tenant_id,
            ProcessModelFactSourceModel.id == payload.get("fact_source_id"),
        )
    )
    if source is None or not source.enabled:
        delete_scheduler_job(session, tenant_id=job.m8f_tenant_id, job_key=job.job_key)
        return
    source.last_run_at = occurred_at
    try:
        result = resolve_service_task_registry().execute(
            ServiceTaskRequest(
                operation_id=source.connector,
                parameters=source.parameters_json,
                context=ServiceTaskContext(
                    tenant_id=source.m8f_tenant_id,
                    task_name=f"fact source {source.name}",
                    task_type="FactSource",
                ),
                task_data={},
            )
        )
        readings = _readings(source, result.payload)
        with session.begin_nested():
            for fact_key, value in readings.items():
                write_process_model_facts(
                    session,
                    tenant_id=source.m8f_tenant_id,
                    process_model_identifier=source.process_model_identifier,
                    values={source.name: value},
                    key=None if fact_key == NO_KEY else fact_key,
                    source="pull",
                    source_ref=str(source.id),
                    timestamp=occurred_at,
                )
            if source.items_path is not None:
                _forget_unlisted_keys(session, source, readings, occurred_at)
    except SQLAlchemyError:
        raise  # A database failure is not the source's; the job fails and retries.
    except Exception as exc:  # A connector can raise anything; record it.
        source.failure_count += 1
        source.last_error = f"{type(exc).__name__}: {exc}"[:2000]
    else:
        source.failure_count = 0
        source.last_error = None
        source.last_success_at = occurred_at
    _schedule_poll(session, source, occurred_at)


def _forget_unlisted_keys(
    session: Session,
    source: ProcessModelFactSourceModel,
    readings: Mapping[str, Any],
    timestamp: datetime,
) -> None:
    """A keyed reply is a snapshot: a key it no longer lists is gone.

    Drop the fact this source last wrote for that key and re-arm the starts
    that read it, so the key starts again if it comes back with its condition
    true. A value someone else wrote since is not the source's to drop.
    """
    tenant_id = source.m8f_tenant_id
    model = source.process_model_identifier
    gone = session.scalars(
        select(ProcessModelFactModel).where(
            ProcessModelFactModel.m8f_tenant_id == tenant_id,
            ProcessModelFactModel.process_model_identifier == model,
            ProcessModelFactModel.name == source.name,
            ProcessModelFactModel.updated_by == f"pull:{source.id}",
            ProcessModelFactModel.fact_key.not_in(list(readings)),
        )
    ).all()
    if not gone:
        return
    active = [
        row
        for row in _active_starts(session, tenant_id, model, lock=True)
        if row.key_name is not None and source.name in row.fact_names
    ]
    for fact in gone:
        outcomes = []
        for row in active:
            state = _state(session, row, fact.fact_key, timestamp)
            was_true = state.last_result is True
            state.last_result = None
            state.true_since = None
            _delete_job(session, tenant_id, _hold_job_key(state))
            outcomes.append(
                {
                    "bpmnProcessId": row.bpmn_process_id,
                    "startEventId": row.start_event_id,
                    "result": None,
                    "action": "rearmed" if was_true else "none",
                }
            )
        session.add(
            ProcessModelFactLogModel(
                m8f_tenant_id=tenant_id,
                process_model_identifier=model,
                fact_key=fact.fact_key,
                changes_json={
                    source.name: {"old": fact.value_json, "new": None, "removed": True}
                },
                source="pull",
                source_ref=str(source.id),
                outcome_json=outcomes,
                recorded_at=timestamp,
            )
        )
        session.delete(fact)
    session.flush()


def _readings(source: ProcessModelFactSourceModel, payload: object) -> dict[str, Any]:
    # A connector proxy wraps the reply; paths start at the connector's body.
    if isinstance(payload, Mapping) and isinstance(
        payload.get("command_response"), Mapping
    ):
        error = payload.get("error")
        if error:
            message = error.get("message") if isinstance(error, Mapping) else error
            raise ValueError(f"Connector failed: {message}")
        payload = payload["command_response"].get("body")
    if source.items_path is None:
        return {NO_KEY: _path(payload, source.value_path)}
    items = _path(payload, source.items_path)
    if not isinstance(items, list):
        raise ValueError(f"{source.items_path!r} is not a list in the response")
    readings: dict[str, Any] = {}
    for item in items:
        readings[str(_path(item, source.key_path or ""))] = _path(
            item, source.value_path
        )
    return readings


def _path(value: object, path: str) -> Any:
    """Follow a dotted path through objects and list indexes."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            pass  # Not JSON: a plain text reading is used as it is.
    for part in [part for part in path.split(".") if part]:
        if isinstance(value, list) and part.isdigit():
            value = value[int(part)]
        elif isinstance(value, Mapping):
            value = value[part]
        else:
            raise KeyError(f"{path!r} not found in the response")
    return value


def _schedule_poll(
    session: Session, source: ProcessModelFactSourceModel, timestamp: datetime
) -> None:
    if not source.enabled:
        _delete_job(session, source.m8f_tenant_id, _poll_job_key(source))
        return
    # Back off on failures: double the interval per failure, up to an hour.
    backoff = min(
        2 ** min(source.failure_count, 6), max(1, 3600 // source.interval_seconds)
    )
    upsert_scheduler_job(
        session,
        tenant_id=source.m8f_tenant_id,
        job_key=_poll_job_key(source),
        job_type=SchedulerJobType.fact_source_poll,
        run_at=timestamp + timedelta(seconds=source.interval_seconds * backoff),
        payload_json={"fact_source_id": source.id},
        updated_at=timestamp,
        created_at=timestamp,
    )


# ---------------------------------------------------------------------------
# Reading


def list_process_model_facts(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    key: str | None = None,
) -> list[ProcessModelFactModel]:
    query = select(ProcessModelFactModel).where(
        ProcessModelFactModel.m8f_tenant_id == tenant_id,
        ProcessModelFactModel.process_model_identifier == process_model_identifier,
    )
    if key is not None:
        query = query.where(ProcessModelFactModel.fact_key == key)
    return list(
        session.scalars(
            query.order_by(ProcessModelFactModel.fact_key, ProcessModelFactModel.name)
        )
    )


def list_process_model_fact_log(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    key: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[ProcessModelFactLogModel]:
    query = select(ProcessModelFactLogModel).where(
        ProcessModelFactLogModel.m8f_tenant_id == tenant_id,
        ProcessModelFactLogModel.process_model_identifier == process_model_identifier,
    )
    if key is not None:
        query = query.where(ProcessModelFactLogModel.fact_key == key)
    return list(
        session.scalars(
            query.order_by(ProcessModelFactLogModel.id.desc())
            .limit(max(1, min(limit, 500)))
            .offset(max(0, offset))
        )
    )


def list_conditional_starts(
    session: Session, *, tenant_id: str, process_model_identifier: str
) -> list[dict[str, Any]]:
    """Active conditional starts of a model and their memory per key."""
    states = _states(session, tenant_id, process_model_identifier)
    return [
        {
            "start": row,
            "states": [
                state
                for state in states
                if (state.bpmn_process_id, state.start_event_id)
                == (row.bpmn_process_id, row.start_event_id)
            ],
        }
        for row in _active_starts(session, tenant_id, process_model_identifier)
    ]


def list_fact_sources(
    session: Session, *, tenant_id: str, process_model_identifier: str
) -> list[ProcessModelFactSourceModel]:
    return list(
        session.scalars(
            select(ProcessModelFactSourceModel)
            .where(
                ProcessModelFactSourceModel.m8f_tenant_id == tenant_id,
                ProcessModelFactSourceModel.process_model_identifier
                == process_model_identifier,
            )
            .order_by(ProcessModelFactSourceModel.name)
        )
    )


def prune_process_model_fact_log(
    session: Session, *, tenant_id: str, older_than: datetime
) -> int:
    """Delete fact log rows recorded before ``older_than``."""
    result = cast(
        CursorResult[Any],
        session.execute(
            delete(ProcessModelFactLogModel).where(
                ProcessModelFactLogModel.m8f_tenant_id == tenant_id,
                ProcessModelFactLogModel.recorded_at < _timestamp(older_than),
            )
        ),
    )
    return int(result.rowcount or 0)


# ---------------------------------------------------------------------------
# Helpers


def _active_starts(
    session: Session, tenant_id: str, model: str, *, lock: bool = False
) -> list[ConditionalStartModel]:
    query = (
        select(ConditionalStartModel)
        .where(
            ConditionalStartModel.m8f_tenant_id == tenant_id,
            ConditionalStartModel.process_model_identifier == model,
            ConditionalStartModel.active.is_(True),
        )
        .order_by(ConditionalStartModel.id)
    )
    return list(session.scalars(query.with_for_update() if lock else query))


def _states(
    session: Session, tenant_id: str, model: str
) -> list[ConditionalStartStateModel]:
    return list(
        session.scalars(
            select(ConditionalStartStateModel)
            .where(
                ConditionalStartStateModel.m8f_tenant_id == tenant_id,
                ConditionalStartStateModel.process_model_identifier == model,
            )
            .order_by(ConditionalStartStateModel.id)
        )
    )


def _state(
    session: Session, row: ConditionalStartModel, fact_key: str, timestamp: datetime
) -> ConditionalStartStateModel:
    state = session.scalar(
        select(ConditionalStartStateModel).where(
            ConditionalStartStateModel.m8f_tenant_id == row.m8f_tenant_id,
            ConditionalStartStateModel.process_model_identifier
            == row.process_model_identifier,
            ConditionalStartStateModel.bpmn_process_id == row.bpmn_process_id,
            ConditionalStartStateModel.start_event_id == row.start_event_id,
            ConditionalStartStateModel.fact_key == fact_key,
        )
    )
    if state is None:
        state = ConditionalStartStateModel(
            m8f_tenant_id=row.m8f_tenant_id,
            process_model_identifier=row.process_model_identifier,
            bpmn_process_id=row.bpmn_process_id,
            start_event_id=row.start_event_id,
            fact_key=fact_key,
            evaluated_at=timestamp,
        )
        session.add(state)
        session.flush()
    return state


def _facts_by_key(
    session: Session, tenant_id: str, model: str
) -> dict[str, dict[str, Any]]:
    facts: dict[str, dict[str, Any]] = {}
    for fact in list_process_model_facts(
        session, tenant_id=tenant_id, process_model_identifier=model
    ):
        facts.setdefault(fact.fact_key, {})[fact.name] = fact.value_json
    return facts


def _delete_pending_jobs(session: Session, tenant_id: str, model: str) -> None:
    state_ids = [state.id for state in _states(session, tenant_id, model)]
    if not state_ids:
        return
    for job in session.scalars(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant_id,
            SchedulerJobModel.job_type.in_(
                [
                    SchedulerJobType.conditional_start_occurrence.value,
                    SchedulerJobType.conditional_start_hold.value,
                ]
            ),
        )
    ):
        if isinstance(job.payload_json, Mapping) and (
            job.payload_json.get("state_id") in state_ids
        ):
            session.delete(job)


def _delete_job(session: Session, tenant_id: str, job_key: str) -> None:
    delete_scheduler_job(session, tenant_id=tenant_id, job_key=job_key)


def _job_key(
    prefix: str, state: ConditionalStartStateModel, timestamp: datetime
) -> str:
    digest = hashlib.sha256(f"{state.id}|{timestamp.isoformat()}".encode()).hexdigest()
    return f"{prefix}|s:{state.id}|q:{digest[:32]}"


def _hold_job_key(state: ConditionalStartStateModel) -> str:
    return f"conditional_start_hold|s:{state.id}"


def _poll_job_key(source: ProcessModelFactSourceModel) -> str:
    return f"fact_source_poll|f:{source.id}"


def _model_identifier(definition: BpmnProcessDefinitionModel) -> str:
    return definition.process_model_identifier or str(definition.id)


def _same(left: Any, right: Any) -> bool:
    return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)


def _text(value: str, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > _MAX_TEXT:
        raise ValidationError(f"{label} must be 1 to {_MAX_TEXT} characters")
    if "\x00" in value:
        raise ValidationError(f"{label} must not contain NUL characters")
    return value


def _timestamp(value: datetime | None) -> datetime:
    value = value or datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValidationError("Timestamps must be timezone-aware")
    return value.astimezone(UTC)
