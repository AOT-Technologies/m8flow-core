# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Maintain indexed scalar values for authorized task queries."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException
from sqlalchemy import and_, case, delete, exists, func, or_, select, update

from m8flow_core.errors import ValidationError
from m8flow_core.models.bpmn_process_definition import (
    PROCESS_MODEL_IDENTIFIER_PROPERTY_KEY,
    SOURCE_BPMN_XML_PROPERTY_KEY,
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.task import TaskModel
from m8flow_core.models.task_search_variable import (
    TaskSearchConfigurationModel as Configuration,
)
from m8flow_core.models.task_search_variable import TaskSearchVariableModel as Variable
from m8flow_core.models.work_item import WorkItemModel

if TYPE_CHECKING:
    from sqlalchemy.orm import InstrumentedAttribute, Session
    from sqlalchemy.sql import ColumnElement, Select
    from sqlalchemy.sql.selectable import ScalarSelect

FIELDS = "__m8f_searchable_task_variables"
PROCESS_WRITES = "__m8f_searchable_process_writes"
BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
DECLARATION = "{https://m8flow.io/schema/bpmn/1.0}searchVariable"
VALUE_TYPES = ("string", "number", "boolean", "date")
BPMN_VERSION = "bpmn"


def read_declarations(xml: str) -> list[dict[str, str]]:
    if "searchVariable" not in xml:
        return []
    root = ElementTree.fromstring(xml.encode("utf-8"))
    fields = []
    keys = set()
    for element in root.iter():
        if element.tag not in {f"{BPMN}process", f"{BPMN}userTask"}:
            continue
        for node in element.findall(f"{BPMN}extensionElements/{DECLARATION}"):
            name = node.get("name", "")
            value_type = node.get("type", "")
            source = node.get("source", name)
            if (
                not name
                or len(name) > 255
                or name.startswith("__m8f")
                or name == "data_objects"
            ):
                raise ValidationError("Invalid searchable variable name")
            if (
                value_type not in VALUE_TYPES
                or not source
                or source.startswith("__m8f")
                or source == "data_objects"
            ):
                raise ValidationError(
                    f"Invalid type or source for searchable variable {name!r}"
                )
            scope = "process" if element.tag == f"{BPMN}process" else "task"
            task_id = element.get("id", "") if scope == "task" else ""
            process_id = element.get("id", "") if scope == "process" else ""
            key = (scope, task_id, process_id, name)
            if key in keys or (scope == "process" and source != name):
                raise ValidationError(
                    f"Duplicate or invalid declaration for searchable variable {name!r}"
                )
            fields.append(
                dict(
                    scope=scope,
                    name=name,
                    type=value_type,
                    source=source,
                    task_id=task_id,
                    process_id=process_id,
                )
            )
            keys.add(key)
    return fields


def configure_definition(
    session: Session, *, tenant_id: str, definition_id: int, declarations_xml: str
) -> None:
    """Set approved fields on an existing definition before reindexing its tasks."""
    definition = session.scalar(
        select(BpmnProcessDefinitionModel)
        .where(
            BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
            BpmnProcessDefinitionModel.id == definition_id,
        )
        .with_for_update()
    )
    if definition is None or definition.source_bpmn_xml is None:
        raise ValidationError(
            "BPMN definition not found for task variable configuration"
        )
    fields = read_declarations(declarations_xml)
    _validate_declarations(definition, fields)
    definition.properties_json = {**definition.properties_json, FIELDS: fields}
    session.flush([definition])
    session.execute(
        delete(Variable).where(
            Variable.m8f_tenant_id == tenant_id,
            Variable.process_instance_id.in_(
                select(ProcessInstanceModel.id).where(
                    ProcessInstanceModel.m8f_tenant_id == tenant_id,
                    ProcessInstanceModel.bpmn_process_definition_id == definition_id,
                )
            ),
        )
    )


def _validate_declarations(
    definition: BpmnProcessDefinitionModel, fields: Sequence[dict[str, str]]
) -> None:
    original_bpmn = definition.source_bpmn_xml
    if original_bpmn is None:
        raise ValidationError("The process definition is missing its BPMN source")
    original = ElementTree.fromstring(original_bpmn.encode("utf-8"))
    processes = {element.get("id") for element in original.iter(f"{BPMN}process")}
    tasks = {element.get("id") for element in original.iter(f"{BPMN}userTask")}
    if any(
        field["process_id"] not in processes
        if field["scope"] == "process"
        else field["task_id"] not in tasks
        for field in fields
    ):
        raise ValidationError(
            "Searchable variables must refer to existing BPMN elements"
        )


def _model_identifier() -> ColumnElement[str]:
    definition = BpmnProcessDefinitionModel
    return func.coalesce(
        definition.properties_json[PROCESS_MODEL_IDENTIFIER_PROPERTY_KEY].as_string(),
        definition.bpmn_identifier,
    )


def _field_key(field: Mapping[str, str]) -> str:
    return _digest(
        "\0".join(
            field[k]
            for k in ("scope", "process_id", "task_id", "name", "type", "source")
        )
    )


def configure_model(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    declarations_xml: str,
) -> None:
    """Replace searchable fields for every existing and future version of a model."""
    try:
        declarations = ElementTree.fromstring(declarations_xml.encode("utf-8"))
    except (ElementTree.ParseError, DefusedXmlException) as exc:
        raise ValidationError(
            "Expected valid BPMN XML for the model allowlist"
        ) from exc
    process_ids = {node.get("id") for node in declarations.iter(f"{BPMN}process")}
    if declarations.tag != f"{BPMN}definitions" or not process_ids:
        raise ValidationError("Expected BPMN XML containing at least one process")
    fields = read_declarations(declarations_xml)
    definitions = list(
        session.scalars(
            select(BpmnProcessDefinitionModel).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
                _model_identifier() == process_model_identifier,
                BpmnProcessDefinitionModel.properties_json[SOURCE_BPMN_XML_PROPERTY_KEY]
                .as_string()
                .is_not(None),
            )
        )
    )
    if not definitions:
        raise ValidationError("Process model has no imported definitions")
    known_processes = {
        node.get("id")
        for definition in definitions
        for node in ElementTree.fromstring(definition.source_bpmn_xml or "").iter(
            f"{BPMN}process"
        )
    }
    if not process_ids.intersection(known_processes):
        raise ValidationError("The allowlist does not describe this model")
    for field in fields:
        if not any(
            _applies_to_definition(definition, field) for definition in definitions
        ):
            raise ValidationError(
                "Searchable variables must refer to existing BPMN elements"
            )

    current = session.scalar(
        select(Configuration)
        .where(
            Configuration.m8f_tenant_id == tenant_id,
            Configuration.process_model_identifier == process_model_identifier,
        )
        .with_for_update()
    )
    if current is not None and current.fields == fields:
        return
    version = uuid4().hex
    old_version = BPMN_VERSION if current is None else current.version
    if current is None:
        current = Configuration(
            m8f_tenant_id=tenant_id, process_model_identifier=process_model_identifier
        )
        session.add(current)
    current.version = version
    current.fields = fields
    session.flush()
    rows = (
        Variable.m8f_tenant_id == tenant_id,
        Variable.process_model_identifier == process_model_identifier,
        Variable.configuration_version == old_version,
    )
    keys = [_field_key(field) for field in fields]
    session.execute(
        update(Variable)
        .where(*rows, Variable.field_key.in_(keys))
        .values(configuration_version=version)
    )
    session.execute(
        delete(Variable).where(
            Variable.m8f_tenant_id == tenant_id,
            Variable.process_model_identifier == process_model_identifier,
            Variable.configuration_version != version,
        )
    )


def _applies_to_definition(
    definition: BpmnProcessDefinitionModel, field: dict[str, str]
) -> bool:
    try:
        _validate_declarations(definition, (field,))
    except ValidationError:
        return False
    return True


def configuration(
    session: Session,
    definition: BpmnProcessDefinitionModel | None,
    tenant_id: str,
    model_id: str,
) -> tuple[str, Sequence[dict[str, str]]]:
    current = session.get(Configuration, (tenant_id, model_id), populate_existing=True)
    if current is not None:
        return current.version, current.fields
    declared = (
        definition.properties_json.get(FIELDS, ()) if definition is not None else ()
    )
    return BPMN_VERSION, declared


def bind_configuration(
    workflow: Any, session: Session | None, tenant_id: str, definition_id: int | None
) -> None:
    if session is None or definition_id is None:
        return
    definition = session.get(BpmnProcessDefinitionModel, definition_id)
    if definition is not None and definition.m8f_tenant_id == tenant_id:
        _, declarations = configuration(
            session, definition, tenant_id, definition.process_model_identifier
        )
        if declarations:
            if workflow.data.get(FIELDS) != declarations:
                names = {
                    field["name"]
                    for field in declarations
                    if field["scope"] == "process"
                }
                workflow.data[PROCESS_WRITES] = {
                    name: value
                    for name, value in workflow.data.get(PROCESS_WRITES, {}).items()
                    if name in names
                }
                _recover_process_writes(workflow, declarations)
            workflow.data[FIELDS] = declarations
        else:
            workflow.data.pop(FIELDS, None)
            workflow.data.pop(PROCESS_WRITES, None)


def list_fields(
    session: Session, *, tenant_id: str, authorized_tasks: Select[Any] | None = None
) -> list[dict[str, str]]:
    definition = BpmnProcessDefinitionModel
    model = _model_identifier()
    statement: Select[Any]
    if authorized_tasks is not None:
        allowed = authorized_tasks.subquery()
        definition_id, model, task_id = list(allowed.c)
        statement = (
            select(model, definition_id, definition.properties_json[FIELDS], task_id)
            .select_from(allowed)
            .outerjoin(
                definition,
                and_(
                    definition.id == definition_id,
                    definition.m8f_tenant_id == tenant_id,
                ),
            )
        )
    else:
        statement = select(
            model, definition.id, definition.properties_json[FIELDS], func.nullif(1, 1)
        ).where(
            definition.m8f_tenant_id == tenant_id,
        )
    configurations = {
        row.process_model_identifier: row.fields
        for row in session.scalars(
            select(Configuration).where(Configuration.m8f_tenant_id == tenant_id)
        )
    }
    fields = {
        (model_id, entry["scope"], entry["name"], entry["type"], entry["task_id"])
        for model_id, _, entries, task_id in session.execute(statement)
        for entry in configurations.get(model_id, entries or ())
        if entry["scope"] == "process"
        or authorized_tasks is None
        or entry["task_id"] == task_id
    }
    result = []
    for model_id, scope, name, value_type, task in sorted(fields):
        item = dict(process_model=model_id, scope=scope, name=name, type=value_type)
        if task:
            item["task_identifier"] = task
        result.append(item)
    return result


def _value_type(value: Any) -> str | None:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            return None
        return None if "\x00" in value else "string"
    if isinstance(value, int) or isinstance(value, float) and isfinite(value):
        return "number"
    return None


def _normalize(value: Any, value_type: str | None) -> Any:
    if value_type == "date":
        try:
            if isinstance(value, str) and len(value) == 10:
                value = date.fromisoformat(value)
            elif isinstance(value, str) and "T" in value:
                value = datetime.fromisoformat(value)
            if isinstance(value, datetime):
                if value.tzinfo is not None and value.utcoffset() is not None:
                    return (
                        value.astimezone(UTC)
                        .isoformat(timespec="microseconds")
                        .replace("+00:00", "Z")
                    )
            elif isinstance(value, date):
                return (
                    datetime.combine(value, datetime.min.time(), UTC)
                    .isoformat(timespec="microseconds")
                    .replace("+00:00", "Z")
                )
        except (ValueError, OverflowError):
            pass
        return None
    if _value_type(value) != value_type:
        return None
    if value_type == "number":
        # Keep numbers within SQLite's and PostgreSQL's common safe range.
        return Decimal(str(value)) if abs(value) <= 9_007_199_254_740_991 else None
    return value


def validate_search_field(
    item: Mapping[str, Any], fields: Sequence[Mapping[str, str]], *, predicate: bool
) -> None:
    scope, name = item.get("scope"), item.get("name")
    value_type = item.get("type")
    if not any(
        field["scope"] == scope
        and field["name"] == name
        and (value_type is None or field["type"] == value_type)
        for field in fields
    ):
        raise ValidationError("Unknown searchable variable or incompatible type")
    if not predicate:
        return
    operator, value = item.get("operator"), item.get("value")
    if not (
        operator in {"eq", "neq", "in"}
        or value_type in {"number", "date"}
        and operator in {"gt", "gteq", "lt", "lteq"}
        or value_type == "string"
        and operator in {"like", "not_like"}
    ):
        raise ValidationError("Operator is incompatible with the variable type")
    values = value if operator == "in" else [value]
    if (
        not isinstance(values, list)
        or not 1 <= len(values) <= 100
        or any(_normalize(element, value_type) is None for element in values)
    ):
        raise ValidationError("Invalid value for the declared variable type")
    if (
        operator in {"like", "not_like"}
        and isinstance(value, str)
        and (len(value) - len(value.rstrip("\\"))) % 2
    ):
        raise ValidationError("Invalid escape at the end of the pattern")


def validate_fields(
    session: Session,
    *,
    tenant_id: str,
    predicates: Sequence[Mapping[str, Any]],
    columns: Sequence[Mapping[str, str]],
) -> None:
    fields = list_fields(session, tenant_id=tenant_id)
    for column in columns:
        validate_search_field(column, fields, predicate=False)
    for predicate in predicates:
        validate_search_field(
            {"type": _value_type(predicate["value"]), **predicate},
            fields,
            predicate=True,
        )


def _digest(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


def _column(value_type: str) -> InstrumentedAttribute[Any]:
    return {
        "string": Variable.string_value,
        "number": Variable.number_value,
        "boolean": Variable.boolean_value,
        "date": Variable.date_value,
    }[value_type]


def _active() -> ColumnElement[bool]:
    version = (
        select(Configuration.version)
        .where(
            Configuration.m8f_tenant_id == Variable.m8f_tenant_id,
            Configuration.process_model_identifier == Variable.process_model_identifier,
        )
        .correlate(Variable)
        .scalar_subquery()
    )
    return Variable.configuration_version == func.coalesce(version, BPMN_VERSION)


def _correlate(scope: str, name: str) -> tuple[ColumnElement[bool], ...]:
    task_guid: ColumnElement[str | None] | InstrumentedAttribute[str | None] = (
        WorkItemModel.task_guid
    )
    if scope == "process":
        task_guid = case(
            (WorkItemModel.completed.is_(True), WorkItemModel.task_guid), else_=""
        )
    return (
        Variable.m8f_tenant_id == WorkItemModel.m8f_tenant_id,
        Variable.process_instance_id == WorkItemModel.process_instance_id,
        Variable.task_guid == task_guid,
        Variable.snapshot == WorkItemModel.completed,
        Variable.scope == scope,
        Variable.name == name,
        _active(),
    )


def conditions(
    predicates: Sequence[Mapping[str, Any]],
) -> Iterator[ColumnElement[bool]]:
    """Correlate ANDed predicates with the caller's already authorized work items."""
    for predicate in predicates:
        scope, name, operator, value = (
            predicate[key] for key in ("scope", "name", "operator", "value")
        )
        value_type = predicate.get("type", _value_type(value))
        if value_type is None:
            raise ValidationError("Missing searchable variable type")
        column = _column(value_type)
        if operator in {"eq", "in"}:
            values = [
                _normalize(v, value_type)
                for v in (value if operator == "in" else [value])
            ]
            if value_type == "string":
                match = and_(
                    Variable.string_digest.in_([_digest(v) for v in values]),
                    column.in_(values),
                )
            else:
                match = column.in_(values)
        elif operator in {"like", "not_like"}:
            match = Variable.folded_value.like(value.casefold(), escape="\\")
            if operator == "not_like":
                match = ~match
        else:
            operand = _normalize(value, value_type)
            match = column.op(
                {
                    "neq": "!=",
                    "gt": ">",
                    "gteq": ">=",
                    "gte": ">=",
                    "lt": "<",
                    "lteq": "<=",
                    "lte": "<=",
                }[operator]
            )(operand)
        yield exists().where(*_correlate(scope, name), match)


def sort_value(field: Mapping[str, str]) -> ScalarSelect[Any]:
    return (
        select(_column(field["type"]))
        .where(*_correlate(field["scope"], field["name"]))
        .correlate(WorkItemModel)
        .scalar_subquery()
    )


def load_columns(
    session: Session,
    *,
    tenant_id: str,
    tasks: Sequence[WorkItemModel],
    columns: Sequence[Mapping[str, str]],
) -> dict[int, dict[str, Any]]:
    if not tasks or not columns:
        return {}
    statements = []
    for item in columns:
        conditions = [Variable.scope == item["scope"], Variable.name == item["name"]]
        if "type" in item:
            conditions.append(_column(item["type"]).is_not(None))
        statements.append(and_(*conditions))
    rows = session.scalars(
        select(Variable).where(
            Variable.m8f_tenant_id == tenant_id,
            Variable.process_instance_id.in_(
                {task.process_instance_id for task in tasks}
            ),
            Variable.task_guid.in_(
                {"", *(task.task_guid for task in tasks if task.task_guid)}
            ),
            or_(*statements),
            _active(),
        )
    )
    values: dict[tuple[int, str, str, bool], dict[str, Any]] = {}
    for row in rows:
        value: Any = row.string_value
        if row.boolean_value is not None:
            value = row.boolean_value
        elif row.number_value is not None:
            number = row.number_value
            value = (
                int(number) if number == number.to_integral_value() else float(number)
            )
        elif row.date_value is not None:
            value = row.date_value
        values.setdefault(
            (row.process_instance_id, row.scope, row.task_guid, row.snapshot), {}
        )[row.name] = value
    result: dict[int, dict[str, Any]] = {}
    for task in tasks:
        if task.m8f_tenant_id != tenant_id:
            continue
        for scope, guid in (
            ("process", task.task_guid if task.completed else ""),
            ("task", task.task_guid),
        ):
            if guid is None:
                continue
            row_values = values.get(
                (task.process_instance_id, scope, guid, task.completed)
            )
            if row_values is not None:
                result.setdefault(task.id, {})[scope] = row_values
    return result


def record_process_changes(
    task: Any, previous: Mapping[str, Any], current: Mapping[str, Any]
) -> None:
    """Track root-scope runtime writes without changing workflow variable evaluation."""
    workflow = task.workflow
    config = workflow.data.get(FIELDS, ())
    if not config:
        return
    from m8flow_core.services.multi_instance_runtime import in_iteration

    if in_iteration(task):
        return
    task_id = getattr(task.task_spec, "bpmn_id", None)
    local_sources = {
        field["source"]
        for field in config
        if field["scope"] == "task" and field["task_id"] == task_id
    }
    written = workflow.data.setdefault(PROCESS_WRITES, {})
    for field in config:
        name = field["name"]
        if (
            field["scope"] != "process"
            or field["process_id"] != workflow.spec.name
            or name in local_sources
        ):
            continue
        if (
            (name in previous) != (name in current)
            or type(previous.get(name)) is not type(current.get(name))
            or previous.get(name) != current.get(name)
        ):
            value = current.get(name)
            written[name] = (
                value if _value_type(value) is not None else _normalize(value, "date")
            )


def _process_data(workflow: Any) -> dict[str, Any]:
    return {
        **workflow.task_tree.data,
        **workflow.data,
        **workflow.data.get(PROCESS_WRITES, {}),
    }


def local_source_names(task: Any) -> set[str]:
    task_spec = task.task_spec
    io = getattr(task_spec, "io_specification", None)
    loop = getattr(task.parent, "task_spec", None)
    refs = [
        *(getattr(io, "data_inputs", None) or ()),
        *(getattr(io, "data_outputs", None) or ()),
        *getattr(task_spec, "data_input_associations", ()),
        *getattr(task_spec, "data_output_associations", ()),
    ]
    if getattr(loop, "task_spec", None) == task_spec.name:
        refs.extend(
            (getattr(loop, "input_item", None), getattr(loop, "output_item", None))
        )
    return {ref.bpmn_id for ref in refs if getattr(ref, "bpmn_id", None)}


def _task_fields(
    task: Any, fields: Sequence[dict[str, str]]
) -> Iterator[dict[str, str]]:
    task_id = getattr(task.task_spec, "bpmn_id", None)
    return (
        field
        for field in fields
        if field["scope"] == "task" and field["task_id"] == task_id
    )


def _select_instance_rows(instance: ProcessInstanceModel) -> Select[tuple[Variable]]:
    return select(Variable).where(
        Variable.m8f_tenant_id == instance.m8f_tenant_id,
        Variable.process_instance_id == instance.id,
    )


def sync_projection(
    session: Session,
    instance: ProcessInstanceModel,
    workflow: Any,
    ready_tasks: Sequence[Any],
) -> None:
    version, fields = configuration(
        session,
        instance.bpmn_process_definition,
        instance.m8f_tenant_id,
        instance.process_model_identifier,
    )
    if not fields:
        return
    remaining = {
        (row.scope, row.task_guid, row.name): row
        for row in session.scalars(
            _select_instance_rows(instance).where(Variable.snapshot.is_(False))
        )
    }
    if ready_tasks:
        process_data = _process_data(workflow)
        for field in fields:
            if (
                field["scope"] == "process"
                and field["process_id"] == workflow.spec.name
            ):
                _put(
                    session,
                    instance,
                    remaining,
                    field,
                    "",
                    version,
                    process_data.get(field["source"]),
                )
        for task in ready_tasks:
            local_names = local_source_names(task)
            for field in _task_fields(task, fields):
                if field["source"] in local_names:
                    _put(
                        session,
                        instance,
                        remaining,
                        field,
                        str(task.id),
                        version,
                        task.data.get(field["source"]),
                    )
    for row in remaining.values():
        session.delete(row)


def snapshot_completion(
    session: Session,
    instance: ProcessInstanceModel,
    workflow: Any,
    task: Any,
    task_values: Mapping[str, Any],
    submitted_names: set[str],
) -> None:
    version, fields = configuration(
        session,
        instance.bpmn_process_definition,
        instance.m8f_tenant_id,
        instance.process_model_identifier,
    )
    if not fields:
        return
    task_guid = str(task.id)
    local_names = local_source_names(task) | submitted_names
    previous = {
        (row.scope, row.task_guid, row.name): row
        for row in session.scalars(
            _select_instance_rows(instance).where(Variable.task_guid == task_guid)
        )
    }
    process_data = _process_data(workflow)
    for field in fields:
        if field["scope"] == "process" and field["process_id"] == workflow.spec.name:
            _put(
                session,
                instance,
                previous,
                field,
                task_guid,
                version,
                process_data.get(field["source"]),
                snapshot=True,
            )
    for field in _task_fields(task, fields):
        if field["source"] in local_names:
            _put(
                session,
                instance,
                previous,
                field,
                task_guid,
                version,
                task_values.get(field["source"]),
                snapshot=True,
            )
    for row in previous.values():
        session.delete(row)
    session.flush()


def clear_projection(session: Session, instance: ProcessInstanceModel) -> None:
    """Remove live rows when a process is terminated, preserving completed work."""
    session.execute(
        delete(Variable).where(
            Variable.m8f_tenant_id == instance.m8f_tenant_id,
            Variable.process_instance_id == instance.id,
            Variable.snapshot.is_(False),
        )
    )


def backfill_page(
    session: Session,
    *,
    tenant_id: str,
    after_id: int = 0,
    limit: int = 100,
    process_model_identifier: str | None = None,
    through_id: int | None = None,
) -> int | None:
    """Rebuild a locked page. Commit each transaction before advancing its cursor."""
    from SpiffWorkflow.util.task import TaskState

    from m8flow_core.services.compensation_runtime import runtime_tasks
    from m8flow_core.services.workflow_engine import _restore_workflow

    statement = select(ProcessInstanceModel).where(
        ProcessInstanceModel.m8f_tenant_id == tenant_id,
        ProcessInstanceModel.id > after_id,
        exists().where(
            WorkItemModel.m8f_tenant_id == tenant_id,
            WorkItemModel.process_instance_id == ProcessInstanceModel.id,
            or_(
                WorkItemModel.completed.is_(False),
                WorkItemModel.task_status == "COMPLETED",
            ),
        ),
    )
    if process_model_identifier is not None:
        statement = statement.where(
            ProcessInstanceModel.process_model_identifier == process_model_identifier
        )
    if through_id is not None:
        statement = statement.where(ProcessInstanceModel.id <= through_id)
    instances = session.scalars(
        statement.order_by(ProcessInstanceModel.id)
        .limit(max(1, min(limit, 500)))
        .with_for_update(of=ProcessInstanceModel)
    ).all()
    for instance in instances:
        version, fields = configuration(
            session,
            instance.bpmn_process_definition,
            tenant_id,
            instance.process_model_identifier,
        )
        session.execute(
            delete(Variable).where(
                Variable.m8f_tenant_id == tenant_id,
                Variable.process_instance_id == instance.id,
                Variable.configuration_version != version,
            )
        )
        state = instance.workflow_state_json
        if not fields or state is None:
            continue
        workflow = _restore_workflow(state)
        _recover_process_writes(workflow, fields)
        open_tasks = runtime_tasks(workflow, state=TaskState.READY, manual=True)
        sync_projection(session, instance, workflow, open_tasks)
        local_fields = [field for field in fields if field["scope"] == "task"]
        if local_fields:
            _backfill_completed_local_values(
                session, instance, workflow, local_fields, version
            )
    return instances[-1].id if instances else None


def _recover_process_writes(workflow: Any, fields: Sequence[dict[str, str]]) -> None:
    """Recover declared root writes from completed script/service task snapshots."""
    from SpiffWorkflow.util.task import TaskState

    names = {
        field["source"]
        for field in fields
        if field["scope"] == "process" and field["process_id"] == workflow.spec.name
    }
    previous = workflow.data.get(PROCESS_WRITES, {})
    names.difference_update(previous)
    names.difference_update(workflow.data)
    if not names:
        return
    recovered: dict[str, Any] = {}
    completed = sorted(
        workflow.get_tasks(state=TaskState.COMPLETED),
        key=lambda task: task.last_state_change,
    )
    for task in completed:
        if task.workflow is not workflow or task.parent is None:
            continue
        spec = task.task_spec
        if hasattr(spec, "script"):
            candidates = names & (task.data.keys() | task.parent.data.keys())
        elif (result := getattr(spec, "result_variable", None)) in names:
            candidates = {result}
        else:
            continue
        for name in candidates:
            value = task.data.get(name)
            parent = task.parent.data.get(name)
            if (
                (name in task.data) != (name in task.parent.data)
                or type(value) is not type(parent)
                or value != parent
            ):
                recovered[name] = value
    workflow.data[PROCESS_WRITES] = {**recovered, **previous}


def _backfill_completed_local_values(
    session: Session,
    instance: ProcessInstanceModel,
    workflow: Any,
    fields: Sequence[dict[str, str]],
    version: str,
) -> None:
    from SpiffWorkflow.util.task import TaskState

    from m8flow_core.services.compensation_runtime import runtime_tasks

    runtime = {
        str(task.id): task
        for task in runtime_tasks(workflow, state=TaskState.COMPLETED, manual=True)
    }
    task_rows = session.execute(
        select(TaskModel.guid, JsonDataModel.data)
        .join(
            WorkItemModel,
            and_(
                WorkItemModel.task_guid == TaskModel.guid,
                WorkItemModel.m8f_tenant_id == TaskModel.m8f_tenant_id,
            ),
        )
        .join(
            JsonDataModel,
            and_(
                JsonDataModel.m8f_tenant_id == TaskModel.m8f_tenant_id,
                JsonDataModel.hash == TaskModel.json_data_hash,
            ),
        )
        .where(
            WorkItemModel.m8f_tenant_id == instance.m8f_tenant_id,
            WorkItemModel.process_instance_id == instance.id,
            WorkItemModel.completed.is_(True),
            WorkItemModel.task_status == "COMPLETED",
        )
    )
    existing = {
        (row.scope, row.task_guid, row.name): row
        for row in session.scalars(
            _select_instance_rows(instance).where(Variable.snapshot.is_(True))
        )
    }
    for guid, values in task_rows:
        if (task := runtime.get(guid)) is None:
            continue
        local_names = local_source_names(task)
        for field in _task_fields(task, fields):
            key = ("task", guid, field["name"])
            if field["source"] in local_names and key not in existing:
                _put(
                    session,
                    instance,
                    existing,
                    field,
                    guid,
                    version,
                    values.get(field["source"]),
                    snapshot=True,
                )


def _put(
    session: Session,
    instance: ProcessInstanceModel,
    remaining: dict[tuple[str, str, str], Variable],
    field: dict[str, str],
    task_guid: str,
    version: str,
    value: Any,
    *,
    snapshot: bool = False,
) -> None:
    scope, name, value_type = (field[key] for key in ("scope", "name", "type"))
    value = _normalize(value, value_type)
    if value is None:
        return
    row = remaining.pop((scope, task_guid, name), None)
    if row is None:
        row = Variable(
            m8f_tenant_id=instance.m8f_tenant_id,
            process_instance_id=instance.id,
            scope=scope,
            task_guid=task_guid,
            name=name,
            process_model_identifier=instance.process_model_identifier,
        )
        session.add(row)
    row.configuration_version = version
    row.field_key = _field_key(field)
    row.snapshot = snapshot
    row.string_value = value if value_type == "string" else None
    row.string_digest = _digest(value) if value_type == "string" else None
    row.folded_value = value.casefold() if value_type == "string" else None
    row.number_value = value if value_type == "number" else None
    row.boolean_value = value if value_type == "boolean" else None
    row.date_value = value if value_type == "date" else None
