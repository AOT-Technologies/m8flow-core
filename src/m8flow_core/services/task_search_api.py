# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Public task search and maintenance that needs workflow restoration."""

from __future__ import annotations

from typing import TYPE_CHECKING

from SpiffWorkflow.util.task import TaskState
from sqlalchemy import delete, exists, or_, select

from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.task_search_variable import TaskSearchVariableModel as Variable
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.compensation_runtime import runtime_tasks
from m8flow_core.services.task_variable_search import (
    BPMN,
    BPMN_VERSION,
    DECLARATION,
    FIELDS,
    PROCESS_WRITES,
    VALUE_TYPES,
    _backfill_completed_local_values,
    _recover_process_writes,
    bind_configuration,
    clear_projection,
    conditions,
    configuration,
    configure_definition,
    configure_model,
    list_fields,
    load_columns,
    local_source_names,
    read_declarations,
    record_process_changes,
    snapshot_completion,
    sort_value,
    sync_projection,
    validate_fields,
    validate_search_field,
)
from m8flow_core.services.workflow_engine import _restore_workflow

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

__all__ = [
    "BPMN",
    "BPMN_VERSION",
    "DECLARATION",
    "FIELDS",
    "PROCESS_WRITES",
    "VALUE_TYPES",
    "backfill_page",
    "bind_configuration",
    "clear_projection",
    "conditions",
    "configuration",
    "configure_definition",
    "configure_model",
    "list_fields",
    "load_columns",
    "local_source_names",
    "read_declarations",
    "record_process_changes",
    "snapshot_completion",
    "sort_value",
    "sync_projection",
    "validate_fields",
    "validate_search_field",
]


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
