#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Workflow snapshot persistence without execution or lifecycle dependencies."""

from __future__ import annotations

import json
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from typing import Any

from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core.errors import ValidationError
from m8flow_core.models.bpmn_process import (
    BPMN_PROCESS_IDENTIFIER_KEY,
    BpmnProcessModel,
)
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import (
    WORKFLOW_STATE_JSON_DATA_KEY,
    ProcessInstanceModel,
)
from m8flow_core.services.compensation_runtime import coordinator
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _WORKFLOW_STATE_SERIALIZER_VERSION,
)

_TASK_RETRY_CHECKPOINT_VERSION_KEY = "m8f_task_retry_checkpoint_version"
_TASK_RETRY_CHECKPOINT_VERSION = 2
_MANUAL_RETRY_LIMITS_BY_SCOPE_KEY = "m8f_manual_retry_limits_by_scope"


class TaskRetryCheckpointError(ValueError):
    """A stored manual-retry checkpoint is malformed or unsupported."""


@dataclass(frozen=True, slots=True)
class _TaskRetryCheckpointState:
    task_run_id: str
    bpmn_task_id: str
    data: dict[str, Any]
    internal_data: dict[str, Any]


def _serialize_task_retry_checkpoint(task: Any) -> str:
    """Save only a task run's pre-execution data instead of its whole workflow."""
    task_run_id = getattr(task, "id", None)
    task_spec = getattr(task, "task_spec", None)
    bpmn_task_id = getattr(task_spec, "bpmn_id", None)
    if task_run_id is None or not isinstance(bpmn_task_id, str) or not bpmn_task_id:
        raise TaskRetryCheckpointError(
            "Task retry checkpoint requires task-run and BPMN task IDs"
        )
    serialized: str = _WORKFLOW_SERIALIZER.serialize_json(
        {
            _TASK_RETRY_CHECKPOINT_VERSION_KEY: _TASK_RETRY_CHECKPOINT_VERSION,
            "task_run_id": str(task_run_id),
            "bpmn_task_id": bpmn_task_id,
            "data": deepcopy(task.data),
            "internal_data": deepcopy(task.internal_data),
        }
    )
    return serialized


def _decode_task_retry_checkpoint(
    task: Any, checkpoint: str
) -> _TaskRetryCheckpointState:
    """Decode and validate task-local retry data without mutating the task."""
    try:
        payload = json.loads(
            checkpoint,
            cls=_WORKFLOW_SERIALIZER.json_decoder_cls,
        )
    except (TypeError, ValueError) as exc:
        raise TaskRetryCheckpointError(
            "Task retry checkpoint is not valid serialized data"
        ) from exc
    if (
        not isinstance(payload, dict)
        or payload.get(_TASK_RETRY_CHECKPOINT_VERSION_KEY)
        != _TASK_RETRY_CHECKPOINT_VERSION
    ):
        raise TaskRetryCheckpointError("Unsupported task retry checkpoint format")
    task_run_id = getattr(task, "id", None)
    task_spec = getattr(task, "task_spec", None)
    bpmn_task_id = getattr(task_spec, "bpmn_id", None)
    if (
        task_run_id is None
        or payload.get("task_run_id") != str(task_run_id)
        or not isinstance(bpmn_task_id, str)
        or payload.get("bpmn_task_id") != bpmn_task_id
    ):
        raise TaskRetryCheckpointError(
            "Task retry checkpoint does not match the selected task run"
        )
    try:
        restored = _WORKFLOW_SERIALIZER.from_dict(payload)
    except (KeyError, TypeError, ValueError) as exc:
        raise TaskRetryCheckpointError(
            "Task retry checkpoint has invalid serialized state"
        ) from exc
    if (
        not isinstance(restored, dict)
        or not isinstance(restored.get("data"), dict)
        or not isinstance(restored.get("internal_data"), dict)
    ):
        raise TaskRetryCheckpointError("Task retry checkpoint has invalid task state")
    return _TaskRetryCheckpointState(
        task_run_id=str(task_run_id),
        bpmn_task_id=bpmn_task_id,
        data=restored["data"],
        internal_data=restored["internal_data"],
    )


def _apply_task_retry_checkpoint(task: Any, state: _TaskRetryCheckpointState) -> None:
    """Apply previously decoded task state to its matching task run."""
    task_run_id = getattr(task, "id", None)
    task_spec = getattr(task, "task_spec", None)
    bpmn_task_id = getattr(task_spec, "bpmn_id", None)
    if (
        task_run_id is None
        or str(task_run_id) != state.task_run_id
        or bpmn_task_id != state.bpmn_task_id
    ):
        raise TaskRetryCheckpointError(
            "Task retry checkpoint does not match the selected task run"
        )
    task.data = state.data
    task.internal_data = state.internal_data


def _persist_workflow_recovery_state(
    session: Session,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
) -> None:
    searchable = _lock_searchable_instance(session, process_instance)
    serialized_state = _serialize_runtime_workflow(workflow)
    process_instance.workflow_engine_version = _WORKFLOW_STATE_SERIALIZER_VERSION
    serialized_workflow = _serialize_workflow_dict(workflow)
    _sync_bpmn_process_from_workflow(
        session,
        process_instance=process_instance,
        serialized_workflow=serialized_workflow,
        serialized_state=serialized_state,
    )
    if searchable:
        _sync_searchable_variables(session, process_instance, workflow)


def _lock_searchable_instance(session: Session, instance: ProcessInstanceModel) -> bool:
    """Serialize variable projection and its source snapshot with the backfill."""
    from m8flow_core.services.task_variable_search import configuration

    _, fields = configuration(
        session,
        instance.bpmn_process_definition,
        instance.m8f_tenant_id,
        instance.process_model_identifier,
    )
    if fields:
        with session.no_autoflush:
            session.execute(
                select(ProcessInstanceModel.id)
                .where(
                    ProcessInstanceModel.id == instance.id,
                    ProcessInstanceModel.m8f_tenant_id == instance.m8f_tenant_id,
                )
                .with_for_update()
            )
    return bool(fields)


def _sync_searchable_variables(
    session: Session,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
) -> None:
    from SpiffWorkflow.util.task import TaskState

    from m8flow_core.services.compensation_runtime import runtime_tasks
    from m8flow_core.services.task_variable_search import sync_projection

    sync_projection(
        session,
        process_instance,
        workflow,
        runtime_tasks(workflow, state=TaskState.READY, manual=True),
    )


def _serialize_runtime_workflow(workflow: BpmnWorkflow) -> str:
    serialized: str = _WORKFLOW_SERIALIZER.serialize_json(workflow)
    comp = coordinator(workflow)
    retry_limits_by_scope = getattr(workflow, "_m8f_manual_retry_limits_by_scope", None)
    if comp is None and not retry_limits_by_scope:
        return serialized
    payload = json.loads(serialized)
    if comp is not None:
        payload["m8f_compensation"] = comp.snapshot()
    if retry_limits_by_scope:
        payload[_MANUAL_RETRY_LIMITS_BY_SCOPE_KEY] = retry_limits_by_scope
    return json.dumps(payload)


def _serialize_workflow_dict(workflow: BpmnWorkflow) -> dict[str, Any]:
    serialized_workflow: dict[str, Any] = _WORKFLOW_SERIALIZER.to_dict(workflow)
    if not isinstance(serialized_workflow, dict):
        raise ValidationError("Workflow serializer did not produce a dictionary")
    if comp := coordinator(workflow):
        # Project detached handlers as subprocesses so both use scoped task rows.
        subprocess_specs = serialized_workflow["subprocess_specs"]
        subprocesses = serialized_workflow["subprocesses"]
        for handler in comp.handlers.values():
            payload = _WORKFLOW_SERIALIZER.to_dict(handler)
            spec = payload["spec"]
            subprocess_specs[spec["name"]] = spec
            subprocess_specs.update(payload["subprocess_specs"])
            payload["spec"] = spec["name"]
            subprocesses[str(handler.task_tree.id)] = payload
        serialized_workflow = comp.encode_payload(serialized_workflow)
    if serialized_workflow.get("serializer_version") is None:
        serialized_workflow["serializer_version"] = _WORKFLOW_STATE_SERIALIZER_VERSION
    return serialized_workflow


def _sync_bpmn_process_from_workflow(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    serialized_workflow: Mapping[str, Any],
    serialized_state: str,
) -> None:
    bpmn_process = process_instance.bpmn_process
    if bpmn_process is None and process_instance.bpmn_process_id is not None:
        bpmn_process = session.scalar(
            select(BpmnProcessModel).where(
                BpmnProcessModel.m8f_tenant_id == process_instance.m8f_tenant_id,
                BpmnProcessModel.id == process_instance.bpmn_process_id,
            )
        )
    if bpmn_process is None:
        return

    process_payload = {
        key: value
        for key, value in serialized_workflow.items()
        if key
        not in {
            "serializer_version",
            "spec",
            "subprocess_specs",
            "subprocesses",
            "tasks",
            "data",
        }
    }
    serialized_spec = serialized_workflow.get("spec")
    if isinstance(serialized_spec, Mapping):
        process_identifier = serialized_spec.get("name")
        if isinstance(process_identifier, str):
            process_payload[BPMN_PROCESS_IDENTIFIER_KEY] = process_identifier
    bpmn_process.properties_json = process_payload

    serialized_data = serialized_workflow.get("data")
    persisted_workflow_data = (
        dict(serialized_data) if isinstance(serialized_data, Mapping) else {}
    )
    persisted_workflow_data[WORKFLOW_STATE_JSON_DATA_KEY] = serialized_state
    bpmn_process.json_data_hash = JsonDataModel.create_or_update_from_payload(
        session,
        process_instance.m8f_tenant_id,
        persisted_workflow_data,
    )
