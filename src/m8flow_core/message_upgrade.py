#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Reindex already-waiting message catches when upgrading from older snapshots."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from typing import Any

from SpiffWorkflow.bpmn.specs.mixins.events.event_types import CatchingEvent
from SpiffWorkflow.bpmn.specs.mixins.subworkflow_task import (
    CallActivity,
    SubWorkflowTask,
)
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core.db import build_engine
from m8flow_core.errors import ValidationError
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.process_model_bpmn_version import ProcessModelBpmnVersionModel
from m8flow_core.services.call_activities import (
    CallActivityContext,
    CallActivityDefinition,
    CallActivityResolver,
)
from m8flow_core.services.message_model import MessageCatch, read_message_catches
from m8flow_core.services.message_registry import sync_instance_messages
from m8flow_core.services.message_runtime import RuntimeMessageDefinition
from m8flow_core.services.workflow_engine import _restore_workflow
from m8flow_core.services.workflow_state import _persist_workflow_recovery_state

_LOGGER = logging.getLogger(__name__)


def _legacy_catches(workflow: BpmnWorkflow) -> dict[str, list[Any]]:
    """Group native catch specs by their BPMN process, including embedded scopes."""
    pending = [(workflow.spec, workflow.spec.name)]
    seen: set[str] = set()
    catches: dict[str, list[Any]] = {}
    while pending:
        spec, process_id = pending.pop()
        if spec.name in seen:
            continue
        seen.add(spec.name)
        for task in spec.task_specs.values():
            if isinstance(task, SubWorkflowTask):
                child = workflow.subprocess_specs.get(task.spec)
                if child is not None:
                    owner = child.name if isinstance(task, CallActivity) else process_id
                    pending.append((child, owner))
            if (
                isinstance(task, CatchingEvent)
                and type(task.event_definition) is MessageEventDefinition
            ):
                catches.setdefault(process_id, []).append(task)
    return catches


def _called_message_catches(
    resolver: CallActivityResolver | None,
    context: CallActivityContext,
) -> dict[tuple[str, str], MessageCatch]:
    if resolver is None:
        return {}
    result = resolver(context)
    if isinstance(result, Sequence) and not isinstance(result, (str, bytes)):
        result = result[0] if len(result) == 1 else None
    if (
        not isinstance(result, CallActivityDefinition)
        or result.process_id != context.called_element
    ):
        return {}
    return read_message_catches(result.bpmn_xml)


def reindex_message_subscriptions(
    session: Session,
    tenant_id: str,
    *,
    call_activity_resolver: CallActivityResolver | None = None,
) -> int:
    """Update compatible waits and warn about waits missing their original BPMN."""
    session.flush()
    instance_model = ProcessInstanceModel
    definition_model = BpmnProcessDefinitionModel
    version_model = ProcessModelBpmnVersionModel
    source_column = version_model.bpmn_xml_file_contents
    candidates = session.execute(
        select(instance_model, source_column)
        .select_from(instance_model)
        .join(
            definition_model,
            (definition_model.id == instance_model.bpmn_process_definition_id)
            & (definition_model.m8f_tenant_id == instance_model.m8f_tenant_id),
        )
        .outerjoin(
            version_model,
            (version_model.id == instance_model.bpmn_version_id)
            & (version_model.m8f_tenant_id == instance_model.m8f_tenant_id),
        )
        .where(
            instance_model.m8f_tenant_id == tenant_id,
            instance_model.status.in_(
                ("waiting", "user_input_required", "running", "suspended")
            ),
            version_model.id.is_(None)
            | source_column.contains("messageEventDefinition")
            | source_column.contains("receiveTask")
            | source_column.contains("callActivity"),
        )
        .order_by(instance_model.id)
        .with_for_update(of=instance_model)
        .execution_options(populate_existing=True)
    ).all()
    count = 0
    for instance, source in candidates:
        definition = instance.bpmn_process_definition
        if definition is None or definition.collaboration_metadata is not None:
            continue
        if instance.bpmn_process is not None:
            session.refresh(instance.bpmn_process)
        state = instance.workflow_state_json
        if not state:
            continue
        if source is None:
            if "MessageEventDefinition" in state and any(
                task.state == TaskState.WAITING
                and type(task.task_spec.event_definition) is MessageEventDefinition
                for task in _restore_workflow(state).event_manager.tasks.values()
            ):
                _LOGGER.warning(
                    "Skipped legacy message waits for tenant %r and instance %s "
                    "because historical BPMN is unavailable (bpmn_version_id=%s)",
                    tenant_id,
                    instance.id,
                    instance.bpmn_version_id,
                )
            continue
        if (
            "RuntimeMessageDefinition" not in state
            and "MessageEventDefinition" not in state
        ):
            continue
        try:
            catches = read_message_catches(source)
        except ValidationError:
            continue
        workflow = _restore_workflow(state)
        changed = False
        for process_id, task_specs in _legacy_catches(workflow).items():
            process_catches = catches
            if process_id != workflow.spec.name and not any(
                (process_id, task.name) in catches for task in task_specs
            ):
                try:
                    process_catches = _called_message_catches(
                        call_activity_resolver,
                        CallActivityContext(
                            tenant_id, process_id, instance.id, definition.id
                        ),
                    )
                except ValidationError:
                    process_catches = {}
            for task_spec in task_specs:
                catch = process_catches.get((process_id, task_spec.name))
                if catch is not None and catch.name == task_spec.event_definition.name:
                    task_spec.event_definition = RuntimeMessageDefinition.from_catch(
                        catch
                    )
                    changed = True
                elif process_id != workflow.spec.name:
                    _LOGGER.warning(
                        "No matching original BPMN message declaration for task %r in "
                        "called process %r of instance %s",
                        task_spec.name,
                        process_id,
                        instance.id,
                    )
        if changed:
            _persist_workflow_recovery_state(session, instance, workflow)
            count += 1
        sync_instance_messages(session, instance, workflow)
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tenant_id", help="Stored tenant ID to reindex")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    engine = build_engine()
    try:
        with Session(engine) as session, session.begin():
            count = reindex_message_subscriptions(session, args.tenant_id)
    finally:
        engine.dispose()
    print(f"Upgraded message waits in {count} stored workflow snapshots")


if __name__ == "__main__":
    main()
