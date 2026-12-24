#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import ast
import copy
import hashlib
import json
import logging
import math
from collections.abc import Mapping, MutableMapping, Sequence
from datetime import UTC, datetime, timedelta
from threading import Thread
from typing import Any, NoReturn, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from defusedxml import ElementTree
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from SpiffWorkflow.bpmn.specs.control import StartEventSplit
from SpiffWorkflow.bpmn.specs.event_definitions.conditional import (
    ConditionalEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.multiple import MultipleEventDefinition
from SpiffWorkflow.bpmn.specs.event_definitions.simple import NoneEventDefinition
from SpiffWorkflow.bpmn.specs.event_definitions.timer import (
    CycleTimerEventDefinition,
    DurationTimerEventDefinition,
    TimeDateEventDefinition,
    TimerEventDefinition,
)
from SpiffWorkflow.bpmn.specs.mixins.events.start_event import StartEvent
from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition
from SpiffWorkflow.task import Task
from SpiffWorkflow.util.task import TaskFilter, TaskState
from sqlalchemy import delete, exists, select, update
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection, CursorResult, Engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, object_session

from m8flow_core.application.results import ProcessInstanceStartResult
from m8flow_core.errors import (
    CompensationExecutionError,
    DataStoreConflictError,
    DataStoreExecutionError,
    InvalidStateError,
    NotFoundError,
    ServiceTaskExecutionError,
    StartConditionNotMetError,
    StartKeyConflictError,
    ValidationError,
)
from m8flow_core.models.bpmn_process import (
    BPMN_PROCESS_IDENTIFIER_KEY,
    BpmnProcessModel,
)
from m8flow_core.models.bpmn_process_definition import (
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.future_task import FutureTaskModel
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessInstanceEventModel,
    ProcessLifecycleEventType,
    TaskEventType,
)
from m8flow_core.models.process_model_bpmn_version import (
    ProcessModelBpmnVersionModel,
)
from m8flow_core.models.scheduler_job import (
    SchedulerJobModel,
    SchedulerJobType,
)
from m8flow_core.models.task import M8F_TERMINATED_TASK_STATE, TaskModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services import cron_timers
from m8flow_core.services.authorization import (
    PROCESS_START_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.call_activities import (
    CallActivityContext,
    CallActivityResolver,
)
from m8flow_core.services.call_activity_mappings import BPMN
from m8flow_core.services.collaboration_events import (
    CollaborationThrowDefinition,
)
from m8flow_core.services.collaboration_recipients import capture_gateway_activations
from m8flow_core.services.collaborations import (
    collaboration_gateway_targets,
    collaboration_parser_source,
    lock_collaboration_definition,
    lock_collaboration_instance,
)
from m8flow_core.services.compensation_journal import persist_compensation
from m8flow_core.services.compensation_runtime import (
    coordinator,
    execution_workflows,
    runtime_completed,
    runtime_task,
    runtime_tasks,
)
from m8flow_core.services.data_stores import has_data_stores, refresh_data_store_task
from m8flow_core.services.error_escalation_runtime import (
    ERROR_DETAILS_KEY,
    clear_own_error_details,
    record_error_details,
    throw_error_from_task_code,
)
from m8flow_core.services.event_subprocess_runtime import (
    advance_event_subprocesses,
    pending_timer,
)
from m8flow_core.services.lane_assignment import (
    LANE_OWNERS_KEY,
    assign_work_item_potential_owners,
)
from m8flow_core.services.manual_task_retries import (
    MANUAL_RETRY_CHECKPOINT_KEY,
    manual_retry_task_limits,
)
from m8flow_core.services.message_model import read_message_catches
from m8flow_core.services.message_registry import (
    _key_digest,
    has_managed_messages,
    sync_instance_messages,
)
from m8flow_core.services.multi_instance_runtime import in_iteration
from m8flow_core.services.process_instances import (
    create_process_instance,
    error_process_instance,
    get_process_instance_metadata,
    record_process_instance_event,
    upsert_process_instance_metadata,
)
from m8flow_core.services.scheduler_jobs import (
    build_scheduler_job_key,
    delete_scheduler_job,
    upsert_scheduler_job,
)
from m8flow_core.services.signal_runtime import (
    _runtime_signal_definitions,
    signal_start_requires_event,
    top_level_signal_start_ids,
)
from m8flow_core.services.tenant_users import (
    ensure_user_belongs_to_tenant,
)
from m8flow_core.services.work_items import (
    WorkItemState,
    close_work_item,
    prepare_work_item_for_ready_state,
)
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER as _WORKFLOW_SERIALIZER,
)
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_STATE_SERIALIZER_VERSION as _WORKFLOW_STATE_SERIALIZER_VERSION,
)
from m8flow_core.services.workflow_engine import BpmnError as BpmnError
from m8flow_core.services.workflow_engine import (
    _build_workflow as _build_workflow,
)
from m8flow_core.services.workflow_engine import (
    _coerce_xml_bytes as _coerce_xml_bytes,
)
from m8flow_core.services.workflow_engine import _MetadataBpmnParser
from m8flow_core.services.workflow_engine import (
    _restore_workflow as _restore_workflow,
)

# Older host releases import the script engine here during startup.
from m8flow_core.services.workflow_engine import (
    _RuntimeServiceTaskScriptEngine as _RuntimeServiceTaskScriptEngine,
)
from m8flow_core.services.workflow_engine import (
    _RuntimeSpiffBpmnParser as _RuntimeSpiffBpmnParser,
)
from m8flow_core.services.workflow_engine import (
    _script_environment as _script_environment,
)
from m8flow_core.services.workflow_engine import (
    _service_task_execution_context as _service_task_execution_context,
)
from m8flow_core.services.workflow_state import (
    _lock_searchable_instance,
    _sync_searchable_variables,
)
from m8flow_core.services.workflow_state import (
    _persist_workflow_recovery_state as _persist_workflow_recovery_state,
)
from m8flow_core.services.workflow_state import (
    _serialize_runtime_workflow as _serialize_runtime_workflow,
)
from m8flow_core.services.workflow_state import (
    _serialize_task_retry_checkpoint as _serialize_task_retry_checkpoint,
)
from m8flow_core.services.workflow_state import (
    _serialize_workflow_dict as _serialize_workflow_dict,
)
from m8flow_core.services.workflow_state import (
    _sync_bpmn_process_from_workflow as _sync_bpmn_process_from_workflow,
)

logger = logging.getLogger(__name__)


def initialize_process_instance_workflow(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    bpmn_xml: str | bytes,
    dmn_xml: str | bytes | None = None,
    bpmn_process_id: str | None = None,
    started_at: datetime | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
    use_independent_start_claim: bool = True,
) -> ProcessInstanceModel:
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    definition = process_instance.bpmn_process_definition
    if definition is not None and definition.collaboration_metadata is not None:
        raise ValidationError(
            "Start a collaboration participant from its stored definition"
        )
    if process_instance.has_terminal_status():
        raise InvalidStateError("Cannot initialize a terminal process instance")
    if process_instance.workflow_state_json is not None:
        raise InvalidStateError("Process instance workflow already initialized")

    occurred_at = _resolve_timestamp(started_at)
    workflow = _build_workflow(
        bpmn_xml=bpmn_xml,
        dmn_xml=dmn_xml,
        bpmn_process_id=bpmn_process_id,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
        call_activity_resolver=call_activity_resolver,
        call_activity_context=CallActivityContext(
            tenant_id=tenant_id,
            called_element="",
            parent_process_instance_id=process_instance.id,
            parent_process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    if process_instance.start_key is not None:
        if use_independent_start_claim:
            if not _claim_start_execution_before_first_step(
                session,
                tenant_id=tenant_id,
                process_instance=process_instance,
                occurred_at=occurred_at,
            ):
                session.refresh(process_instance)
                return process_instance
        else:
            process_instance.execution_started_at = occurred_at
            session.flush()
    _seed_runtime_definitions(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _apply_metadata_to_workflow(
        workflow,
        _load_process_instance_metadata_payload(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
        ),
    )
    _apply_start_input_to_workflow(workflow, process_instance.start_input)
    # A conditional-only process starts by hand only from data that meets a
    # condition; otherwise the conditional starts are left to the watcher.
    if not _settle_conditional_starts(workflow):
        _cancel_conditional_starts(workflow, manual=False)
    signal_starts = top_level_signal_start_ids(bpmn_xml, bpmn_process_id)
    if signal_starts and any(
        isinstance(start.event_definition, NoneEventDefinition)
        for start in workflow.spec.bpmn_start_events
    ):
        _prime_collaboration_start_events(workflow)
        for task in workflow.get_tasks(state=TaskState.READY | TaskState.WAITING):
            if task.workflow is workflow and task.task_spec.name in signal_starts:
                task.cancel()
    try:
        _run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            autonomous_failure_state_persistence=not (
                isinstance(session.get_bind(), Connection)
                and process_instance.start_key is not None
            ),
        )
    except WorkflowTaskException as exc:
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        raise

    return _finalize_initialized_process_instance_workflow(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def initialize_process_instance_from_definition(
    session: Session,
    *,
    tenant_id: str,
    bpmn_process_definition_id: int,
    process_initiator_id: int,
    submission_metadata: Mapping[str, Any] | None = None,
    summary: str | None = None,
    process_version: int = 1,
    started_at: datetime | None = None,
    bpmn_process_id: str | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
    collaboration_correlation_key: str | None = None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_input_max_bytes: int | None = None,
) -> ProcessInstanceModel | ProcessInstanceStartResult:
    _validate_start_input(
        start_input, submission_metadata, start_input_max_bytes=start_input_max_bytes
    )
    _validate_start_key(start_key, start_caller_id)
    ensure_user_belongs_to_tenant(
        session, tenant_id=tenant_id, user_id=process_initiator_id
    )
    definition = _load_process_definition(
        session,
        tenant_id=tenant_id,
        bpmn_process_definition_id=bpmn_process_definition_id,
    )
    model_identifier = definition.process_model_identifier or str(definition.id)
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=process_initiator_id,
        command_key=PROCESS_START_COMMAND,
        resource_type="process_model",
        resource_id=model_identifier,
        metadata=_process_start_authorization_metadata(
            process_definition=definition,
            requested_bpmn_process_id=bpmn_process_id,
        ),
    )
    digest = _start_request_digest(
        process_model_identifier=model_identifier,
        # Only include an explicitly requested participant in the request
        # digest. A single-process definition's implicit BPMN process ID can
        # change between versions without changing the caller's start request.
        participant=bpmn_process_id,
        start_input=start_input,
        submission_metadata=submission_metadata,
    )
    if start_key is not None:
        if start_caller_id is None:
            raise ValidationError("A start_caller_id is required when start_key is set")
        existing = _find_start_key(
            session,
            tenant_id=tenant_id,
            process_model_identifier=model_identifier,
            start_caller_id=start_caller_id,
            start_key=start_key,
        )
        if existing is not None:
            _require_matching_start_digest(
                existing,
                digest,
                collaboration_correlation_key=collaboration_correlation_key,
            )
            if (
                existing.workflow_state_json is None
                and existing.execution_started_at is None
                and existing.status == ProcessInstanceStatus.not_started.value
            ):
                resumed = _resume_interrupted_start(
                    session,
                    process_instance=existing,
                    call_activity_resolver=call_activity_resolver,
                )
                if resumed is not None:
                    return _process_instance_start_result(
                        resumed, created=False, start_key=start_key
                    )
            return _process_instance_start_result(
                existing, created=False, start_key=start_key
            )

    try:
        if _process_start_uses_shared_transaction(session, definition):
            if session.get_bind().dialect.name == "sqlite":
                connection = session.connection()
                driver_connection = connection.connection.driver_connection
                if driver_connection is None or not driver_connection.in_transaction:
                    # SQLite otherwise treats the savepoint as the outermost
                    # transaction, and releasing it commits caller work.
                    connection.exec_driver_sql("BEGIN")
            with session.begin_nested() as start_transaction:
                try:
                    instance = _initialize_process_instance_from_definition(
                        session,
                        tenant_id=tenant_id,
                        bpmn_process_definition_id=bpmn_process_definition_id,
                        process_initiator_id=process_initiator_id,
                        submission_metadata=submission_metadata,
                        summary=summary,
                        process_version=process_version,
                        started_at=started_at,
                        bpmn_process_id=bpmn_process_id,
                        call_activity_resolver=call_activity_resolver,
                        collaboration_correlation_key=collaboration_correlation_key,
                        start_input=start_input,
                        start_key=start_key,
                        start_caller_id=start_caller_id,
                        start_request_digest=(
                            digest if start_key is not None else None
                        ),
                    )
                except (
                    CompensationExecutionError,
                    DataStoreConflictError,
                    DataStoreExecutionError,
                    ServiceTaskExecutionError,
                    WorkflowTaskException,
                ):
                    # Shared-transaction paths cannot persist recovery state
                    # in an independent session. Keep the error transition in
                    # the caller's transaction so they can commit or roll it
                    # back, on any supported database.
                    start_transaction.commit()
                    raise
        else:
            instance = _initialize_process_instance_from_definition(
                session,
                tenant_id=tenant_id,
                bpmn_process_definition_id=bpmn_process_definition_id,
                process_initiator_id=process_initiator_id,
                submission_metadata=submission_metadata,
                summary=summary,
                process_version=process_version,
                started_at=started_at,
                bpmn_process_id=bpmn_process_id,
                call_activity_resolver=call_activity_resolver,
                collaboration_correlation_key=collaboration_correlation_key,
                start_input=start_input,
                start_key=start_key,
                start_caller_id=start_caller_id,
                start_request_digest=(digest if start_key is not None else None),
            )
    except IntegrityError as exc:
        if start_key is None or not _is_start_key_unique_violation(exc):
            raise
        existing = _find_start_key(
            session,
            tenant_id=tenant_id,
            process_model_identifier=model_identifier,
            start_caller_id=cast(str, start_caller_id),
            start_key=start_key,
        )
        if existing is None:
            raise
        _require_matching_start_digest(
            existing,
            digest,
            collaboration_correlation_key=collaboration_correlation_key,
        )
        if (
            existing.workflow_state_json is None
            and existing.execution_started_at is None
            and existing.status == ProcessInstanceStatus.not_started.value
        ):
            resumed = _resume_interrupted_start(
                session,
                process_instance=existing,
                call_activity_resolver=call_activity_resolver,
            )
            if resumed is not None:
                return _process_instance_start_result(
                    resumed, created=False, start_key=start_key
                )
        return _process_instance_start_result(
            existing, created=False, start_key=start_key
        )
    return _process_instance_start_result(instance, created=True, start_key=start_key)


def _process_instance_start_result(
    instance: ProcessInstanceModel,
    *,
    created: bool,
    start_key: str | None,
) -> ProcessInstanceModel | ProcessInstanceStartResult:
    # Keep the established return type for starts that don't opt into
    # idempotency. The result wrapper is needed only to report key reuse.
    if start_key is None:
        return instance
    return ProcessInstanceStartResult(instance, created)


def _initialize_process_instance_from_definition(
    session: Session,
    *,
    tenant_id: str,
    bpmn_process_definition_id: int,
    process_initiator_id: int,
    submission_metadata: Mapping[str, Any] | None = None,
    summary: str | None = None,
    process_version: int = 1,
    started_at: datetime | None = None,
    bpmn_process_id: str | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
    collaboration_correlation_key: str | None = None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_request_digest: str | None = None,
) -> ProcessInstanceModel:
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=process_initiator_id,
    )
    process_definition = _load_process_definition(
        session,
        tenant_id=tenant_id,
        bpmn_process_definition_id=bpmn_process_definition_id,
    )
    process_model_identifier = process_definition.process_model_identifier or str(
        process_definition.id
    )
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=process_initiator_id,
        command_key=PROCESS_START_COMMAND,
        resource_type="process_model",
        resource_id=process_model_identifier,
        metadata=_process_start_authorization_metadata(
            process_definition=process_definition,
            requested_bpmn_process_id=bpmn_process_id,
        ),
    )
    if process_definition.collaboration_metadata is not None:
        lock_collaboration_definition(session, process_definition)
        with session.begin_nested():
            return _start_collaboration_participant(
                session,
                process_definition=process_definition,
                process_initiator_id=process_initiator_id,
                bpmn_process_id=bpmn_process_id,
                collaboration_correlation_key=collaboration_correlation_key,
                submission_metadata=submission_metadata,
                start_input=start_input,
                summary=summary,
                process_version=process_version,
                started_at=started_at,
                call_activity_resolver=call_activity_resolver,
                start_key=start_key,
                start_caller_id=start_caller_id,
                start_request_digest=start_request_digest,
            )
    if collaboration_correlation_key is not None:
        raise ValidationError("A correlation key requires a collaboration definition")
    if signal_start_requires_event(
        _require_source_bpmn_xml(process_definition), bpmn_process_id=bpmn_process_id
    ):
        raise ValidationError("This process starts through a modeled signal")
    _require_start_condition(
        _require_source_bpmn_xml(process_definition),
        bpmn_process_id=bpmn_process_id,
        submission_metadata=submission_metadata,
        start_input=start_input,
    )
    process_instance, selected_process_id = _prepare_process_instance_from_definition(
        session,
        tenant_id=tenant_id,
        process_definition=process_definition,
        process_model_identifier=process_model_identifier,
        process_initiator_id=process_initiator_id,
        submission_metadata=submission_metadata,
        summary=summary,
        process_version=process_version,
        started_at=started_at,
        bpmn_process_id=bpmn_process_id,
        start_input=start_input,
        start_key=start_key,
        start_caller_id=start_caller_id,
        start_request_digest=start_request_digest,
    )

    return initialize_process_instance_workflow(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance.id,
        bpmn_xml=_require_source_bpmn_xml(process_definition),
        dmn_xml=process_definition.source_dmn_xml,
        bpmn_process_id=selected_process_id,
        started_at=started_at,
        call_activity_resolver=call_activity_resolver,
        use_independent_start_claim=not isinstance(session.get_bind(), Connection),
    )


def _initialize_process_instance_from_timer_start_definition(
    session: Session,
    *,
    tenant_id: str,
    process_definition_id: int,
    process_initiator_id: int,
    timer_start_task_spec_name: str,
    bpmn_process_id: str | None = None,
    started_at: datetime | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
) -> ProcessInstanceModel:
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=process_initiator_id,
    )
    process_definition = _load_process_definition(
        session,
        tenant_id=tenant_id,
        bpmn_process_definition_id=process_definition_id,
    )
    if process_definition.collaboration_metadata is not None:
        lock_collaboration_definition(session, process_definition)
        with session.begin_nested():
            return _start_collaboration_participant(
                session,
                process_definition=process_definition,
                process_initiator_id=process_initiator_id,
                bpmn_process_id=bpmn_process_id,
                started_at=started_at,
                start_event_id=timer_start_task_spec_name,
                timer_start=True,
                call_activity_resolver=call_activity_resolver,
            )
    process_model_identifier = process_definition.process_model_identifier or str(
        process_definition.id
    )
    process_instance, selected_process_id = (
        _prepare_process_instance_from_definition_in_session(
            session,
            tenant_id=tenant_id,
            process_definition=process_definition,
            process_model_identifier=process_model_identifier,
            process_initiator_id=process_initiator_id,
            submission_metadata=None,
            summary=None,
            process_version=1,
            started_at=started_at,
            bpmn_process_id=None,
        )
    )

    occurred_at = _resolve_timestamp(started_at)
    workflow = _build_workflow(
        bpmn_xml=_require_source_bpmn_xml(process_definition),
        dmn_xml=process_definition.source_dmn_xml,
        bpmn_process_id=selected_process_id,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_definition.id,
        ),
        call_activity_resolver=call_activity_resolver,
        call_activity_context=CallActivityContext(
            tenant_id=tenant_id,
            called_element="",
            parent_process_instance_id=process_instance.id,
            parent_process_definition_id=process_definition.id,
        ),
    )
    workflow._m8f_timer_start_occurrence_task_spec_name = (  # type: ignore[attr-defined]
        timer_start_task_spec_name
    )
    _seed_runtime_definitions(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _apply_metadata_to_workflow(
        workflow,
        _load_process_instance_metadata_payload(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
        ),
    )
    _cancel_conditional_starts(workflow, manual=False)
    try:
        has_plain_start = any(
            isinstance(start.event_definition, NoneEventDefinition)
            for start in workflow.spec.bpmn_start_events
        )
        if has_plain_start:
            # Running all starts first would consume the none-event start and
            # progress the workflow before the scheduled timer is activated.
            _prime_collaboration_start_events(workflow)
            _cancel_unselected_process_start_events(
                workflow,
                selected_start_event_name=timer_start_task_spec_name,
            )
            _run_workflow_with_service_task_failure_handling(
                session,
                tenant_id=tenant_id,
                process_instance=process_instance,
                workflow=workflow,
                occurred_at=occurred_at,
                autonomous_failure_state_persistence=False,
            )
            forced_due = _force_waiting_timer_start_task_due(
                workflow,
                timer_start_task_spec_name=timer_start_task_spec_name,
                due_at=occurred_at,
            )
            for tree in execution_workflows(workflow):
                tree.refresh_timers()
            if forced_due and not runtime_tasks(
                workflow, state=TaskState.READY, manual=True
            ):
                _run_workflow_with_service_task_failure_handling(
                    session,
                    tenant_id=tenant_id,
                    process_instance=process_instance,
                    workflow=workflow,
                    occurred_at=occurred_at,
                    autonomous_failure_state_persistence=False,
                )
        else:
            _run_workflow_with_service_task_failure_handling(
                session,
                tenant_id=tenant_id,
                process_instance=process_instance,
                workflow=workflow,
                occurred_at=occurred_at,
                autonomous_failure_state_persistence=False,
            )
            _cancel_unselected_process_start_events(
                workflow,
                selected_start_event_name=timer_start_task_spec_name,
            )
            forced_due = _force_waiting_timer_start_task_due(
                workflow,
                timer_start_task_spec_name=timer_start_task_spec_name,
                due_at=occurred_at,
            )
            if forced_due:
                for tree in execution_workflows(workflow):
                    tree.refresh_timers()
                if not runtime_tasks(workflow, state=TaskState.READY, manual=True):
                    _run_workflow_with_service_task_failure_handling(
                        session,
                        tenant_id=tenant_id,
                        process_instance=process_instance,
                        workflow=workflow,
                        occurred_at=occurred_at,
                        autonomous_failure_state_persistence=False,
                    )
    except WorkflowTaskException as exc:
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        return process_instance
    return _finalize_initialized_process_instance_workflow(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def _start_collaboration_participant(
    session: Session,
    *,
    process_definition: BpmnProcessDefinitionModel,
    process_initiator_id: int,
    bpmn_process_id: str | None,
    collaboration_correlation_key: str | None = None,
    submission_metadata: Mapping[str, Any] | None = None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_request_digest: str | None = None,
    summary: str | None = None,
    process_version: int = 1,
    started_at: datetime | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
    start_event_id: str | None = None,
    timer_start: bool = False,
    message_payload: dict[str, Any] | None = None,
    conditional_data: Mapping[str, Any] | None = None,
) -> ProcessInstanceModel:
    tenant_id = process_definition.m8f_tenant_id
    if collaboration_correlation_key is None:
        collaboration_correlation_key = uuid4().hex
    if (
        not isinstance(collaboration_correlation_key, str)
        or not collaboration_correlation_key.strip()
        or len(collaboration_correlation_key) > 255
        or "\x00" in collaboration_correlation_key
    ):
        raise ValidationError("A correlation key must contain 1 to 255 characters")

    occurred_at = _resolve_timestamp(started_at)
    (
        process_instance,
        selected_process_id,
    ) = _prepare_process_instance_from_definition_in_session(
        session,
        tenant_id=tenant_id,
        process_definition=process_definition,
        process_model_identifier=process_definition.process_model_identifier,
        process_initiator_id=process_initiator_id,
        submission_metadata=submission_metadata,
        start_input=start_input,
        start_key=start_key,
        start_caller_id=start_caller_id,
        start_request_digest=start_request_digest,
        summary=summary,
        process_version=process_version,
        started_at=occurred_at,
        bpmn_process_id=bpmn_process_id,
    )
    process_instance.collaboration_correlation_key = collaboration_correlation_key
    workflow = _build_workflow(
        bpmn_xml=_require_source_bpmn_xml(process_definition),
        dmn_xml=process_definition.source_dmn_xml,
        bpmn_process_id=selected_process_id,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_definition.id,
        ),
        call_activity_resolver=call_activity_resolver,
        call_activity_context=CallActivityContext(
            tenant_id=tenant_id,
            called_element="",
            parent_process_instance_id=process_instance.id,
            parent_process_definition_id=process_definition.id,
        ),
        collaboration=process_definition.collaboration_metadata,
    )
    if timer_start and start_event_id is not None:
        workflow._m8f_timer_start_occurrence_task_spec_name = (  # type: ignore[attr-defined]
            start_event_id
        )
    if start_key is not None and not (
        _claim_start_execution_before_first_step(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            occurred_at=occurred_at,
        )
    ):
        session.refresh(process_instance)
        return process_instance
    _seed_runtime_definitions(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _apply_metadata_to_workflow(
        workflow,
        _load_process_instance_metadata_payload(
            session, tenant_id=tenant_id, process_instance_id=process_instance.id
        ),
    )
    _apply_start_input_to_workflow(workflow, process_instance.start_input)
    _activate_collaboration_start(
        workflow,
        start_event_id=start_event_id,
        timer_start=timer_start,
        due_at=occurred_at,
        message_payload=message_payload,
        conditional_data=conditional_data,
    )
    if timer_start and start_event_id is not None:
        _cancel_unselected_process_start_events(
            workflow,
            selected_start_event_name=start_event_id,
        )
    try:
        _run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )
    except (ServiceTaskExecutionError, CompensationExecutionError):
        if not timer_start and conditional_data is None:
            raise
        # Keep the transition to error in this savepoint. Letting the failure
        # escape would roll back the timer-created participant with the savepoint.
        return process_instance
    except WorkflowTaskException as exc:
        if not timer_start and conditional_data is None:
            raise
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        return process_instance
    return _finalize_initialized_process_instance_workflow(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def _prime_collaboration_start_events(workflow: BpmnWorkflow) -> None:
    # Run the synthetic bootstrap nodes before allowing a BPMN start event to run.
    workflow.task_tree.run()
    for task in workflow.get_tasks(state=TaskState.READY):
        if task.workflow is workflow and isinstance(task.task_spec, StartEventSplit):
            task.run()


def _cancel_unselected_process_start_events(
    workflow: BpmnWorkflow, *, selected_start_event_name: str
) -> None:
    for task in workflow.get_tasks(state=TaskState.READY | TaskState.WAITING):
        if (
            task.workflow is workflow
            and isinstance(task.task_spec, StartEvent)
            and task.task_spec.name != selected_start_event_name
        ):
            task.cancel()


def _settle_conditional_starts(workflow: BpmnWorkflow) -> bool:
    """Cancel the conditional starts that do not hold before the instance runs.

    Applies when every start event of the process is conditional, the case the
    start-condition precheck guards. Spiff would otherwise evaluate every start,
    fail on a variable only another start uses, and leave false starts waiting
    to fire mid-run. An unset variable counts as false, as in the precheck.
    Raises as the precheck does, so initializing a caller-created instance
    directly cannot bypass it.
    Returns whether the process was conditional-only.
    """
    starts = [
        spec
        for spec in workflow.spec.task_specs.values()
        if isinstance(spec, StartEvent)
    ]
    if not starts or not all(
        isinstance(spec.event_definition, ConditionalEventDefinition) for spec in starts
    ):
        return False
    # Run only the bootstrap node: running the StartEventSplit would make Spiff
    # evaluate every start.
    if workflow.task_tree.state == TaskState.READY:
        workflow.task_tree.run()
    environment = workflow.script_engine.environment
    any_holds = False
    for task in workflow.get_tasks(state=TaskState.NOT_FINISHED_MASK):
        if task.workflow is not workflow or not isinstance(task.task_spec, StartEvent):
            continue
        expression = task.task_spec.event_definition.expression
        try:
            holds = environment.evaluate(
                expression, dict(task.data), dict(workflow.data)
            )
        except NameError:
            holds = False
        except Exception as exc:
            raise ValidationError(
                f"Error evaluating start condition {expression!r}: {exc}"
            ) from exc
        if holds:
            any_holds = True
        else:
            task.cancel()
    if not any_holds:
        raise StartConditionNotMetError(
            "This process starts when its condition is met; the supplied data "
            "does not meet it, so the instance was not initialized"
        )
    return True


def _activate_collaboration_start(
    workflow: BpmnWorkflow,
    *,
    start_event_id: str | None,
    timer_start: bool,
    due_at: datetime,
    message_payload: dict[str, Any] | None = None,
    conditional_data: Mapping[str, Any] | None = None,
) -> None:
    # Priming runs every start event's update, which evaluates conditions, so
    # settle the conditional starts first.
    if conditional_data is not None:
        if start_event_id is None:
            raise ValidationError("A conditional start needs its start event id")
        _select_conditional_start(workflow, start_event_id, conditional_data)
    else:
        _cancel_conditional_starts(
            workflow, manual=start_event_id is None and not timer_start
        )
    _prime_collaboration_start_events(workflow)
    event_type = (
        NoneEventDefinition
        if start_event_id is None
        else TimerEventDefinition
        if timer_start
        else MessageEventDefinition
    )

    def matches(definition: object) -> bool:
        if conditional_data is not None:
            return _conditional_definition(definition) is not None
        if timer_start:
            return _timer_definition(definition) is not None
        return isinstance(definition, event_type)

    starts = [
        task
        for task in workflow.get_tasks(state=TaskState.READY | TaskState.WAITING)
        if task.workflow is workflow
        and isinstance(task.task_spec, StartEvent)
        and matches(task.task_spec.event_definition)
        and (start_event_id is None or task.task_spec.name == start_event_id)
    ]
    if len(starts) != 1:
        raise InvalidStateError(
            "The participant needs exactly one matching start event"
        )
    task = starts[0]
    if conditional_data is not None:
        _deliver_condition(task)
        if task.state != TaskState.READY:
            raise ValidationError(
                f"The condition of start event {start_event_id!r} is not true"
            )
    elif timer_start and task.state == TaskState.WAITING:
        task.internal_data["event_value"] = _forced_due_timer_event_value(
            task.internal_data.get("event_value"),
            due_at=due_at,
            timer_start_occurrence=True,
        )
        task.task_spec._update(task)
    elif start_event_id is not None and not timer_start:
        _catch_collaboration_message(task, message_payload)
    task.run()


CONDITIONAL_START_ONLY_MESSAGE = (
    "This process starts automatically when its condition becomes true. "
    "It has no start event that can be started by hand."
)


def _conditional_definition(
    event_definition: object,
) -> ConditionalEventDefinition | None:
    """Return a start event's condition, including one inside a Multiple trigger."""
    if isinstance(event_definition, ConditionalEventDefinition):
        return event_definition
    if isinstance(event_definition, MultipleEventDefinition) and not (
        event_definition.parallel
    ):
        return next(
            (
                item
                for item in event_definition.event_definitions
                if isinstance(item, ConditionalEventDefinition)
            ),
            None,
        )
    return None


def _top_start_tasks(workflow: BpmnWorkflow) -> list[Task]:
    return [
        task
        for task in workflow.get_tasks()
        if task.workflow is workflow and isinstance(task.task_spec, StartEvent)
    ]


def _cancel_conditional_starts(workflow: BpmnWorkflow, *, manual: bool) -> None:
    """Keep conditional start events out of a start triggered another way.

    Spiff activates every start event of a process at once, and a conditional
    start evaluates its condition straight away against an instance that has
    no data yet. Only the condition watcher starts these events. A Multiple
    start never evaluates its condition itself, so it can stay.
    """
    starts = _top_start_tasks(workflow)
    conditional = [
        task
        for task in starts
        if isinstance(task.task_spec.event_definition, ConditionalEventDefinition)
    ]
    if manual and conditional and len(conditional) == len(starts):
        raise ValidationError(CONDITIONAL_START_ONLY_MESSAGE)
    for task in conditional:
        if not task.has_state(TaskState.FINISHED_MASK):
            task.cancel()


def _select_conditional_start(
    workflow: BpmnWorkflow, start_event_id: str, data: Mapping[str, Any]
) -> Task:
    """Seed the condition's facts and cancel every other start event."""
    workflow.task_tree.set_data(
        **{name: value for name, value in data.items() if name != LANE_OWNERS_KEY}
    )
    chosen = None
    for task in _top_start_tasks(workflow):
        if task.task_spec.name == start_event_id:
            chosen = task
        elif not task.has_state(TaskState.FINISHED_MASK):
            task.cancel()
    if (
        chosen is None
        or _conditional_definition(chosen.task_spec.event_definition) is None
    ):
        raise ValidationError(
            f"Start event {start_event_id!r} is not a conditional start"
        )
    return chosen


def _deliver_condition(task: Task) -> None:
    """Fire a condition that sits inside a Multiple trigger.

    Spiff evaluates a plain conditional start itself, but never the condition
    inside a Multiple, so deliver it as the trigger that fired.
    """
    definition = task.task_spec.event_definition
    if isinstance(definition, MultipleEventDefinition):
        condition = _conditional_definition(definition)
        task.task_spec.catch(task, BpmnEvent(condition, payload={}))
        task.task_spec._update(task)


def _initialize_process_instance_from_conditional_start(
    session: Session,
    *,
    tenant_id: str,
    process_definition_id: int,
    process_initiator_id: int,
    start_event_id: str,
    bpmn_process_id: str | None,
    data: Mapping[str, Any],
    started_at: datetime | None = None,
) -> ProcessInstanceModel:
    """Start one instance from a conditional start event with its facts."""
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=process_initiator_id,
    )
    process_definition = _load_process_definition(
        session,
        tenant_id=tenant_id,
        bpmn_process_definition_id=process_definition_id,
    )
    if process_definition.collaboration_metadata is not None:
        lock_collaboration_definition(session, process_definition)
        return _start_collaboration_participant(
            session,
            process_definition=process_definition,
            process_initiator_id=process_initiator_id,
            bpmn_process_id=bpmn_process_id,
            started_at=started_at,
            start_event_id=start_event_id,
            conditional_data=data,
        )
    process_model_identifier = process_definition.process_model_identifier or str(
        process_definition.id
    )
    process_instance, selected_process_id = (
        _prepare_process_instance_from_definition_in_session(
            session,
            tenant_id=tenant_id,
            process_definition=process_definition,
            process_model_identifier=process_model_identifier,
            process_initiator_id=process_initiator_id,
            submission_metadata=None,
            summary=None,
            process_version=1,
            started_at=started_at,
            bpmn_process_id=bpmn_process_id,
        )
    )
    occurred_at = _resolve_timestamp(started_at)
    workflow = _build_workflow(
        bpmn_xml=_require_source_bpmn_xml(process_definition),
        dmn_xml=process_definition.source_dmn_xml,
        bpmn_process_id=selected_process_id,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_definition.id,
        ),
    )
    _seed_runtime_definitions(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    chosen = _select_conditional_start(workflow, start_event_id, data)
    _deliver_condition(chosen)
    try:
        _run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )
    except WorkflowTaskException as exc:
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        return process_instance
    except (ServiceTaskExecutionError, CompensationExecutionError):
        # The runtime persisted the failed instance; it still counts as started.
        return process_instance
    if not chosen.has_state(TaskState.COMPLETED):
        raise ValidationError(
            f"The condition of start event {start_event_id!r} is not true"
        )
    return _finalize_initialized_process_instance_workflow(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def _catch_collaboration_message(
    task: Any, payload: dict[str, Any] | None = None, *, event_definition: Any = None
) -> None:
    task.task_spec.catch(
        task,
        BpmnEvent(
            task.task_spec.event_definition
            if event_definition is None
            else event_definition,
            payload=payload if payload is not None else {},
        ),
    )
    task.task_spec._update(task)


def advance_process_instance_workflow(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    completed_task_guid: str,
    completed_at: datetime | None = None,
    task_payload: Mapping[str, object] | None = None,
) -> ProcessInstanceModel:
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    if process_instance.workflow_state_json is None:
        return process_instance
    if process_instance.has_terminal_status():
        return process_instance
    if (
        process_instance.status == ProcessInstanceStatus.suspended.value
        and "m8f_compensation" in process_instance.workflow_state_json
    ):
        raise InvalidStateError("Cannot advance a suspended compensation workflow")

    occurred_at = _resolve_timestamp(completed_at)
    workflow = _restore_workflow(
        process_instance.workflow_state_json,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    completed_task = runtime_task(workflow, UUID(completed_task_guid))
    if in_iteration(completed_task):
        # A loop iteration's submission stays on that iteration. It leaves only
        # through the loop's output mapping, never as process metadata.
        completed_task.set_data(**_submitted_values(task_payload or {}))
    else:
        _persist_task_payload(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
            task_payload=task_payload,
            completed_at=occurred_at,
        )
        _apply_metadata_to_task(
            workflow,
            completed_task,
            _load_process_instance_metadata_payload(
                session,
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )
    searchable = _lock_searchable_instance(session, process_instance)
    completed_task_values = dict(completed_task.data) if searchable else {}
    try:
        completed_task.complete()
    except (DataStoreConflictError, DataStoreExecutionError):
        _transition_process_instance_to_error_for_failed_workflow_task(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            failed_task_guid=str(completed_task.id),
        )
        raise
    except WorkflowTaskException as exc:
        # An undo task's own script failed: keep a recovery point to retry from,
        # as for the automatic undo steps.
        comp = coordinator(workflow)
        failure = comp.fail_task(completed_task, exc) if comp is not None else None
        if failure is None:
            raise
        _transition_process_instance_to_error_for_failed_workflow_task(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            failed_task_guid=str(completed_task.id),
        )
        failure.compensation_recovery_flushed = True
        raise failure from exc
    from m8flow_core.services.task_variable_search import snapshot_completion

    if searchable:
        snapshot_completion(
            session,
            process_instance,
            workflow,
            completed_task,
            {**completed_task_values, **completed_task.data},
            set(task_payload or {}),
        )

    try:
        _run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )
    except WorkflowTaskException as exc:
        # Unlike initialization, a normal task advance has no outer recovery
        # handler. Persist script failures here so the failed run and its retry
        # checkpoint survive the exception returned to the caller.
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        raise

    _persist_workflow_state(
        session,
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _materialize_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _update_process_instance_status_from_workflow(
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )

    session.flush()
    return process_instance


def _prepare_process_instance_from_definition(
    session: Session,
    *,
    tenant_id: str,
    process_definition: BpmnProcessDefinitionModel,
    process_model_identifier: str,
    process_initiator_id: int,
    submission_metadata: Mapping[str, Any] | None,
    summary: str | None,
    process_version: int,
    started_at: datetime | None,
    bpmn_process_id: str | None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_request_digest: str | None = None,
) -> tuple[ProcessInstanceModel, str]:
    # Publications, receipts and signal instances share the caller's transaction.
    source = process_definition.source_bpmn_xml or ""
    if any(
        tag in source
        for tag in (
            "signalEventDefinition",
            "messageEventDefinition",
            "receiveTask",
            "dataStore",
            "callActivity",
        )
    ):
        return _prepare_process_instance_from_definition_in_session(
            session,
            tenant_id=tenant_id,
            process_definition=process_definition,
            process_model_identifier=process_model_identifier,
            process_initiator_id=process_initiator_id,
            submission_metadata=submission_metadata,
            start_input=start_input,
            start_key=start_key,
            start_caller_id=start_caller_id,
            start_request_digest=start_request_digest,
            summary=summary,
            process_version=process_version,
            started_at=started_at,
            bpmn_process_id=bpmn_process_id,
        )
    autonomous_baseline = _prepare_process_instance_baseline_in_independent_session(
        session,
        tenant_id=tenant_id,
        process_definition=process_definition,
        process_model_identifier=process_model_identifier,
        process_initiator_id=process_initiator_id,
        submission_metadata=submission_metadata,
        start_input=start_input,
        start_key=start_key,
        start_caller_id=start_caller_id,
        start_request_digest=start_request_digest,
        summary=summary,
        process_version=process_version,
        started_at=started_at,
        bpmn_process_id=bpmn_process_id,
    )
    if autonomous_baseline is not None:
        process_instance_id, selected_process_id = autonomous_baseline
        process_instance = _load_process_instance(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
        )
        return process_instance, selected_process_id

    return _prepare_process_instance_from_definition_in_session(
        session,
        tenant_id=tenant_id,
        process_definition=process_definition,
        process_model_identifier=process_model_identifier,
        process_initiator_id=process_initiator_id,
        submission_metadata=submission_metadata,
        start_input=start_input,
        start_key=start_key,
        start_caller_id=start_caller_id,
        start_request_digest=start_request_digest,
        summary=summary,
        process_version=process_version,
        started_at=started_at,
        bpmn_process_id=bpmn_process_id,
    )


def _prepare_process_instance_baseline_in_independent_session(
    session: Session,
    *,
    tenant_id: str,
    process_definition: BpmnProcessDefinitionModel,
    process_model_identifier: str,
    process_initiator_id: int,
    submission_metadata: Mapping[str, Any] | None,
    summary: str | None,
    process_version: int,
    started_at: datetime | None,
    bpmn_process_id: str | None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_request_digest: str | None = None,
) -> tuple[int, str] | None:
    if "compensateEventDefinition" in (process_definition.source_bpmn_xml or ""):
        return None
    engine = _session_engine(session)
    if (
        engine is None
        or process_definition.id is None
        or (isinstance(session.get_bind(), Connection) and start_key is not None)
    ):
        return None
    # SQLite in-memory engines may hand multiple Sessions the same DBAPI
    # connection. Committing this "independent" Session can then commit the
    # caller's transaction and invalidate its active savepoint. SQLite starts
    # must stay in the caller's transaction, as decided above.
    if engine.dialect.name == "sqlite":
        return None

    autonomous_session = Session(
        bind=engine,
        autoflush=False,
        expire_on_commit=False,
    )
    try:
        try:
            autonomous_process_definition = _load_process_definition(
                autonomous_session,
                tenant_id=tenant_id,
                bpmn_process_definition_id=process_definition.id,
            )
            ensure_user_belongs_to_tenant(
                autonomous_session,
                tenant_id=tenant_id,
                user_id=process_initiator_id,
            )
        except NotFoundError:
            autonomous_session.rollback()
            return None

        process_instance, selected_process_id = (
            _prepare_process_instance_from_definition_in_session(
                autonomous_session,
                tenant_id=tenant_id,
                process_definition=autonomous_process_definition,
                process_model_identifier=process_model_identifier,
                process_initiator_id=process_initiator_id,
                submission_metadata=submission_metadata,
                start_input=start_input,
                start_key=start_key,
                start_caller_id=start_caller_id,
                start_request_digest=start_request_digest,
                summary=summary,
                process_version=process_version,
                started_at=started_at,
                bpmn_process_id=bpmn_process_id,
            )
        )
        autonomous_session.commit()
        return process_instance.id, selected_process_id
    finally:
        autonomous_session.close()


def _prepare_process_instance_from_definition_in_session(
    session: Session,
    *,
    tenant_id: str,
    process_definition: BpmnProcessDefinitionModel,
    process_model_identifier: str,
    process_initiator_id: int,
    submission_metadata: Mapping[str, Any] | None,
    summary: str | None,
    process_version: int,
    started_at: datetime | None,
    bpmn_process_id: str | None,
    start_input: dict[str, Any] | None = None,
    start_key: str | None = None,
    start_caller_id: str | None = None,
    start_request_digest: str | None = None,
) -> tuple[ProcessInstanceModel, str]:
    source_bpmn_xml = _require_source_bpmn_xml(process_definition)

    collaboration = process_definition.collaboration_metadata
    if collaboration is None:
        selected_process_id = _select_process_identifier(
            source_bpmn_xml, bpmn_process_id=bpmn_process_id
        )
    else:
        if bpmn_process_id is None:
            raise ValidationError("A BPMN process id is required for a collaboration")
        if bpmn_process_id not in collaboration["executable_process_ids"]:
            raise NotFoundError(
                f"BPMN process id {bpmn_process_id!r} is not an executable participant"
            )
        selected_process_id = bpmn_process_id
    bpmn_process = _resolve_or_create_bpmn_process(
        session,
        tenant_id=tenant_id,
        process_definition=process_definition,
        process_identifier=selected_process_id,
    )
    process_instance = create_process_instance(
        session,
        tenant_id=tenant_id,
        process_model_identifier=process_model_identifier,
        process_model_display_name=(
            process_definition.bpmn_name or process_model_identifier
        ),
        process_initiator_id=process_initiator_id,
        bpmn_process_definition_id=process_definition.id,
        bpmn_process_id=bpmn_process.id,
        summary=summary,
        process_version=process_version,
        created_at=started_at,
        updated_at=started_at,
    )
    process_instance.start_input = start_input
    process_instance.start_caller_id = start_caller_id
    process_instance.start_key = start_key
    process_instance.start_request_digest = start_request_digest
    # Keep the inserted ORM row attached through a caller rollback. A lazy
    # reload after the flush can leave a second identity for a rolled-back row.
    process_instance.bpmn_process = bpmn_process
    process_instance.bpmn_version_control_type = (
        process_definition.bpmn_version_control_type
    )
    process_instance.bpmn_version_control_identifier = (
        process_definition.bpmn_version_control_identifier
    )
    process_instance.last_milestone_bpmn_name = (
        process_definition.bpmn_name or process_definition.bpmn_identifier
    )

    metadata_timestamp = _resolve_timestamp(started_at)
    process_instance.bpmn_version_id = _ensure_bpmn_version_snapshot(
        session,
        tenant_id=tenant_id,
        process_model_identifier=process_model_identifier,
        bpmn_xml_text=process_definition.source_bpmn_xml,
        dmn_xml_text=process_definition.source_dmn_xml,
        occurred_at=metadata_timestamp,
    ).id
    for key, value in (submission_metadata or {}).items():
        upsert_process_instance_metadata(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            key=key,
            value=str(value),
            updated_at=metadata_timestamp,
            created_at=metadata_timestamp,
        )

    return process_instance, selected_process_id


def _finalize_initialized_process_instance_workflow(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> ProcessInstanceModel:
    _persist_workflow_state(
        session,
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _materialize_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    process_instance.started_at = occurred_at
    _update_process_instance_status_from_workflow(
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )

    session.flush()

    ready_tasks = _get_ready_work_items(process_instance)
    record_process_instance_event(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance.id,
        event_type=ProcessLifecycleEventType.process_instance_created,
        occurred_at=occurred_at,
        task_guid=ready_tasks[0].task_guid if ready_tasks else None,
        user_id=process_instance.process_initiator_id,
    )

    session.flush()
    return process_instance


def _seed_runtime_definitions(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> None:
    if process_instance.bpmn_process_definition_id is None:
        raise ValidationError("Process instance is missing a BPMN process definition")

    _sync_process_definition_from_workflow(
        session,
        process_instance=process_instance,
        serialized_workflow=_serialize_workflow_dict(workflow),
        occurred_at=occurred_at,
    )


def retry_errored_service_task_workflow_if_needed(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    occurred_at: datetime | None = None,
) -> ProcessInstanceModel:
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    serialized_state = process_instance.workflow_state_json
    if serialized_state is None:
        return process_instance

    timestamp = _resolve_timestamp(occurred_at)
    workflow = _restore_workflow(
        serialized_state,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    metadata = _load_process_instance_metadata_payload(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance.id,
    )
    _apply_metadata_to_workflow(workflow, metadata)

    comp = coordinator(workflow)
    compensation_retry = comp is not None and comp.retry(metadata)
    managed_messages = has_managed_messages(workflow)
    persistent_data = has_data_stores(workflow)
    failed_tasks = (
        runtime_tasks(workflow, state=TaskState.ERROR)
        if managed_messages or persistent_data
        else _errored_service_tasks(workflow)
    )
    failed_task_ids = [task.id for task in failed_tasks]
    if not failed_task_ids and not compensation_retry:
        return process_instance

    retry_task_data = dict(workflow.data)
    retry_task_data.update(metadata)
    if coordinator(workflow):
        # Preserve compensation throw occurrences and detached handler trees.
        # A branch reset can otherwise remove a throw that still owns undo work.
        for task_id in failed_task_ids:
            task = runtime_task(workflow, task_id)
            task.data.update(metadata)
            task._set_state(TaskState.READY)
    elif not compensation_retry:
        for task_id in failed_task_ids:
            # Keep the consumed catch's output and inputs to the failed task.
            task_data = dict(retry_task_data)
            if managed_messages:
                task_data.update(runtime_task(workflow, task_id).data)
                task_data.update(metadata)
            if persistent_data:
                runtime_task(workflow, task_id).internal_data.pop(
                    "m8f_data_store_versions", None
                )
                runtime_task(workflow, task_id).internal_data.pop(
                    "m8f_data_store_outputs_written", None
                )
            workflow.reset_from_task_id(task_id, data=task_data)
            if persistent_data:
                refresh_data_store_task(runtime_task(workflow, task_id))

    _run_workflow_with_service_task_failure_handling(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=timestamp,
        autonomous_failure_state_persistence=True,
    )
    _persist_workflow_state(
        session,
        process_instance,
        workflow,
        occurred_at=timestamp,
    )
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=timestamp,
    )
    _materialize_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=timestamp,
    )
    _update_process_instance_status_from_workflow(
        process_instance,
        workflow,
        occurred_at=timestamp,
    )

    session.flush()
    return process_instance


def sync_open_work_item_potential_owners(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> None:
    """Re-apply lane assignment to the instance's open work items.

    Users who now qualify are added; existing potential owners and the claim
    state are left as they are.
    """
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    if process_instance.workflow_state_json is None:
        return
    open_work_items = [
        work_item
        for work_item in process_instance.work_items
        if not work_item.completed and work_item.task_guid is not None
    ]
    if not open_work_items:
        return

    workflow = _restore_workflow(
        process_instance.workflow_state_json,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    ready_tasks = {
        str(task.id): task
        for task in runtime_tasks(workflow, state=TaskState.READY, manual=True)
    }
    definition = process_instance.bpmn_process_definition
    for work_item in open_work_items:
        task = ready_tasks.get(work_item.task_guid)
        if task is None:
            continue
        assign_work_item_potential_owners(
            session,
            process_instance=process_instance,
            work_item=work_item,
            lane_name=getattr(task.task_spec, "lane", None),
            task_data=getattr(task, "data", None),
            definition_properties=(
                definition.properties_json if definition is not None else None
            ),
        )
    session.flush()


def _refresh_waiting_process_instance_workflow(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    occurred_at: datetime | None = None,
) -> ProcessInstanceModel:
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    if process_instance.workflow_state_json is None:
        return process_instance
    if process_instance.has_terminal_status():
        return process_instance

    timestamp = _resolve_timestamp(occurred_at)
    workflow = _restore_workflow(
        process_instance.workflow_state_json,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    if coordinator(workflow):
        for task in runtime_tasks(workflow, state=TaskState.WAITING):
            if pending_timer(task) is not None:
                value = _waiting_timer_event_value(task)
                if _timer_event_run_at_in_seconds(value) <= timestamp.timestamp():
                    task.internal_data["event_value"] = _forced_due_timer_event_value(
                        value,
                        due_at=_timer_event_due_at(value),
                    )
    for tree in execution_workflows(workflow):
        tree.refresh_timers()
    return _advance_waiting_workflow(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=timestamp,
    )


def _advance_waiting_workflow(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> ProcessInstanceModel:
    tenant_id = process_instance.m8f_tenant_id
    _run_workflow_with_service_task_failure_handling(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
        autonomous_failure_state_persistence=True,
    )

    _persist_workflow_state(
        session,
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _materialize_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _update_process_instance_status_from_workflow(
        process_instance,
        workflow,
        occurred_at=occurred_at,
    )

    session.flush()
    return process_instance


def repair_process_instance_runtime_representation(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    occurred_at: datetime | None = None,
) -> ProcessInstanceModel:
    process_instance = _load_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    serialized_state = process_instance.workflow_state_json
    if serialized_state is None:
        return process_instance

    workflow = _restore_workflow(
        serialized_state,
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    timestamp = _resolve_timestamp(occurred_at)
    process_instance.workflow_engine_version = _WORKFLOW_STATE_SERIALIZER_VERSION
    _persist_workflow_state(
        session,
        process_instance,
        workflow,
        occurred_at=timestamp,
    )
    session.flush()
    return process_instance


def _failure_state_may_use_independent_session(
    process_instance: ProcessInstanceModel, workflow: BpmnWorkflow
) -> bool:
    """Keep collaboration, compensation, and event recovery transactional."""
    return (
        process_instance.collaboration_correlation_key is None
        and not has_data_stores(workflow)
        and not coordinator(workflow)
        and not has_managed_messages(workflow)
        and not any(
            _runtime_signal_definitions(getattr(task_spec, "event_definition", None))
            for spec in [workflow.spec, *workflow.subprocess_specs.values()]
            for task_spec in spec.task_specs.values()
        )
    )


def _run_workflow_with_service_task_failure_handling(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
    autonomous_failure_state_persistence: bool = False,
) -> None:
    from m8flow_core.services.conditional_starts import bind_fact_runtime
    from m8flow_core.services.signal_registry import bind_signal_runtime

    bind_signal_runtime(session, process_instance, workflow, occurred_at)
    bind_fact_runtime(session, process_instance, workflow, occurred_at)
    try:
        source_bpmn = (
            process_instance.bpmn_process_definition.source_bpmn_xml
            if process_instance.bpmn_process_definition is not None
            else None
        )
        retry_limits = (
            manual_retry_task_limits(source_bpmn) if source_bpmn is not None else {}
        )
        retry_limits_by_scope = getattr(
            workflow, "_m8f_manual_retry_limits_by_scope", {}
        )
        if comp := coordinator(workflow):
            try:
                comp.run(
                    retry_limits=retry_limits,
                    checkpoint_factory=_serialize_task_retry_checkpoint,
                )
            except Exception as exc:
                # Import rejects error catchers in these models: this only keeps
                # the details of the failure.
                _throw_bpmn_error_from_task_code(workflow, exc)
                raise
        else:
            _run_all_catching_bpmn_errors(
                workflow,
                retry_limits,
                retry_limits_by_scope=retry_limits_by_scope,
            )
    except (
        ServiceTaskExecutionError,
        CompensationExecutionError,
        DataStoreConflictError,
        DataStoreExecutionError,
    ) as exc:
        if (
            autonomous_failure_state_persistence
            and session.get_bind().dialect.name != "sqlite"
            and _failure_state_may_use_independent_session(process_instance, workflow)
            and _persist_workflow_task_failure_state_in_independent_session(
                session,
                tenant_id=tenant_id,
                process_instance_id=process_instance.id,
                workflow=workflow,
                occurred_at=occurred_at,
            )
        ):
            raise
        _transition_process_instance_to_error_for_failed_workflow_task(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )
        comp = coordinator(workflow)
        if comp is not None and any(
            run["status"] == "failed" for run in comp.state["runs"].values()
        ):
            exc.compensation_recovery_flushed = True
        raise
    except WorkflowTaskException as exc:
        failed_task = _failed_task(workflow, exc)
        failed_task_guid = (
            str(failed_task.id)
            if failed_task is not None and failed_task.state == TaskState.ERROR
            else None
        )
        if (
            autonomous_failure_state_persistence
            and session.get_bind().dialect.name != "sqlite"
            and _failure_state_may_use_independent_session(process_instance, workflow)
            and _persist_workflow_task_failure_state_in_independent_session(
                session,
                tenant_id=tenant_id,
                process_instance_id=process_instance.id,
                workflow=workflow,
                occurred_at=occurred_at,
                failed_task_guid=failed_task_guid,
            )
        ):
            raise
        _transition_process_instance_to_error_for_failed_workflow_task(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            failed_task_guid=failed_task_guid,
        )
        raise


def _run_all_catching_bpmn_errors(
    workflow: BpmnWorkflow,
    retry_limits: Mapping[str, int] | None = None,
    *,
    retry_limits_by_scope: Mapping[str, Mapping[str, int]] | None = None,
) -> None:
    """Run the workflow, handing BPMN errors raised by task code to a catcher.

    A script's ``BpmnError`` or a connector's coded ``ServiceTaskExecutionError``
    goes to the nearest error boundary or event subprocess that matches its code.
    Any other failure, or one with no catcher, propagates unchanged.
    """
    original_run_next = workflow.run_next

    def run_next_with_retry_checkpoint(
        use_last_task: bool = True, halt_on_manual: bool = True
    ) -> bool | None:
        first_task = (
            workflow.last_task
            if use_last_task and workflow.last_task is not None
            else workflow.task_tree
        )
        task_filter = TaskFilter(
            state=TaskState.READY,
            manual=False if halt_on_manual else None,
        )
        task = workflow.get_next_task(first_task, task_filter=task_filter)
        if task is None and use_last_task:
            task = workflow.get_next_task(workflow.task_tree, task_filter=task_filter)
        task_bpmn_id = getattr(task.task_spec, "bpmn_id", None) if task else None
        if task is not None:
            # A process-level retry can re-run a task that still carries the
            # checkpoint from its earlier failure. Drop it before serializing
            # the next pre-run image to prevent recursive snapshot growth.
            task.internal_data.pop(MANUAL_RETRY_CHECKPOINT_KEY, None)
            clear_own_error_details(task)
        scoped_limits = (
            retry_limits_by_scope.get(task.workflow.spec.name)
            if task is not None and retry_limits_by_scope is not None
            else None
        )
        task_retry_limit = (
            scoped_limits.get(task_bpmn_id, 0)
            if scoped_limits is not None and isinstance(task_bpmn_id, str)
            else retry_limits.get(task_bpmn_id, 0)
            if retry_limits is not None and isinstance(task_bpmn_id, str)
            else 0
        )
        checkpoint = (
            _serialize_task_retry_checkpoint(task)
            if task is not None
            and isinstance(task_bpmn_id, str)
            and task_retry_limit > 0
            else None
        )
        if task is None:
            workflow.update_waiting_tasks()
            return None
        try:
            return cast(bool | None, task.run())
        except Exception:
            if checkpoint is not None:
                task.internal_data[MANUAL_RETRY_CHECKPOINT_KEY] = checkpoint
            raise

    setattr(  # noqa: B010 - temporary per-run wrapper captures task checkpoints
        workflow, "run_next", run_next_with_retry_checkpoint
    )
    try:
        while True:
            try:
                workflow.run_all(halt_on_manual=True)
            except Exception as exc:
                if not _throw_bpmn_error_from_task_code(workflow, exc):
                    raise
                continue
            # Conditions are checked between runs; an event subprocess that starts
            # or is withdrawn needs another run.
            if not advance_event_subprocesses(workflow):
                return
    finally:
        setattr(workflow, "run_next", original_run_next)  # noqa: B010


def _throw_bpmn_error_from_task_code(workflow: BpmnWorkflow, exc: Exception) -> bool:
    """Deliver ``exc`` to a matching error catcher; True when one caught it.

    Uncaught, its details stay on the failed task, whichever run it failed in.
    """
    failed = _failed_task(workflow, exc)
    if failed is None:
        return False
    # Spiff wraps a script's exception without keeping it, raising the wrapper
    # while handling it, so the script's own exception is the wrapper's context.
    cause = exc.__context__ if isinstance(exc, WorkflowTaskException) else exc
    code: str | None = None
    message: str | None
    response_body = None
    is_bpmn_error = False
    if isinstance(cause, BpmnError):
        code, message, is_bpmn_error = cause.code, cause.message, True
    elif isinstance(cause, ServiceTaskExecutionError):
        code, message = cause.error_code, str(cause)
        response_body, is_bpmn_error = cause.response_body, bool(code)
    elif isinstance(exc, WorkflowTaskException):
        message = str(exc).strip()
    else:
        # The text of any other exception may carry internals such as SQL.
        message = type(exc).__name__
    if is_bpmn_error and throw_error_from_task_code(
        failed, code=code, message=message, response_body=response_body
    ):
        failed.internal_data.pop(MANUAL_RETRY_CHECKPOINT_KEY, None)
        return True
    # An uncaught error end event has recorded its own.
    if ERROR_DETAILS_KEY not in failed.internal_data:
        record_error_details(
            failed, code=code, message=message, response_body=response_body
        )
    return False


def _failed_task(workflow: BpmnWorkflow, exc: Exception) -> Any:
    task = getattr(exc, "task", None)
    if task is not None:
        return task
    # A connector error escapes Spiff without its task; it is the one in ERROR.
    # The top workflow's task list already includes sub-process tasks, so key by
    # id: counted twice, a failure in a sub-process or called process was never
    # routed to its boundary.
    errored = {
        task.id: task
        for scope in (workflow, *workflow.subprocesses.values())
        for task in scope.get_tasks(state=TaskState.ERROR)
    }
    return next(iter(errored.values())) if len(errored) == 1 else None


def _persist_workflow_task_failure_state_in_independent_session(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
    failed_task_guid: str | None = None,
) -> bool:
    engine = _session_engine(session)
    if engine is None:
        return False

    autonomous_session = Session(
        bind=engine,
        autoflush=False,
        expire_on_commit=False,
    )
    try:
        try:
            process_instance = _load_process_instance(
                autonomous_session,
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            )
        except NotFoundError:
            autonomous_session.rollback()
            return False

        _transition_process_instance_to_error_for_failed_workflow_task(
            autonomous_session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            failed_task_guid=failed_task_guid,
            recovery_only=True,
        )
        autonomous_session.commit()
        return True
    except Exception:
        autonomous_session.rollback()
        return False
    finally:
        autonomous_session.close()


def _session_engine(session: Session) -> Engine | None:
    bind = session.get_bind()
    if isinstance(bind, Engine):
        return bind
    if isinstance(bind, Connection):
        return bind.engine
    return None


def _transition_process_instance_to_error_for_failed_workflow_task(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
    failed_task_guid: str | None = None,
    recovery_only: bool = False,
) -> None:
    errored_tasks = _errored_service_tasks(workflow)
    if has_data_stores(workflow) or coordinator(workflow) is not None:
        errored_tasks = runtime_tasks(workflow, state=TaskState.ERROR)
    if failed_task_guid is None and errored_tasks:
        failed_task_guid = str(errored_tasks[0].id)

    if recovery_only:
        _persist_workflow_recovery_state(
            session,
            process_instance,
            workflow,
        )
    else:
        _persist_workflow_state(
            session,
            process_instance,
            workflow,
            occurred_at=occurred_at,
        )
        _sync_inactive_work_items(
            session,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )

    if failed_task_guid is not None:
        record_process_instance_event(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            event_type=TaskEventType.task_failed,
            occurred_at=occurred_at,
            task_guid=failed_task_guid,
            user_id=None,
        )

    if process_instance.started_at is None:
        process_instance.started_at = occurred_at
    if process_instance.bpmn_process is not None:
        if process_instance.bpmn_process.started_at is None:
            process_instance.bpmn_process.started_at = occurred_at
        process_instance.bpmn_process.ended_at = occurred_at
    if process_instance.status == ProcessInstanceStatus.error.value:
        process_instance.status = ProcessInstanceStatus.running.value

    error_process_instance(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance.id,
        user_id=None,
        errored_at=occurred_at,
        execution_failed=True,
    )
    session.flush()


def _errored_service_tasks(workflow: BpmnWorkflow) -> list[Task]:
    return [
        task
        for task in runtime_tasks(workflow, state=TaskState.ERROR)
        if type(getattr(task, "task_spec", object())).__name__ == "ServiceTask"
    ]


def _transition_failed_workflow_task_if_needed(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
    exc: WorkflowTaskException,
) -> None:
    if process_instance.status == ProcessInstanceStatus.error.value:
        return
    failed_task = _failed_task(workflow, exc)
    failed_task_guid = (
        str(failed_task.id)
        if failed_task is not None and failed_task.state == TaskState.ERROR
        else None
    )
    _transition_process_instance_to_error_for_failed_workflow_task(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
        failed_task_guid=failed_task_guid,
    )


def _require_source_bpmn_xml(process_definition: BpmnProcessDefinitionModel) -> str:
    source_bpmn_xml = process_definition.source_bpmn_xml
    if source_bpmn_xml is None:
        raise ValidationError("Process definition does not include stored BPMN XML")
    return source_bpmn_xml


def _load_process_definition(
    session: Session,
    *,
    tenant_id: str,
    bpmn_process_definition_id: int,
) -> BpmnProcessDefinitionModel:
    process_definition = session.scalar(
        select(BpmnProcessDefinitionModel).where(
            BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
            BpmnProcessDefinitionModel.id == bpmn_process_definition_id,
        )
    )
    if process_definition is None:
        raise NotFoundError(
            "BPMN process definition "
            f"{bpmn_process_definition_id} was not found for tenant {tenant_id}"
        )
    return process_definition


def _resolve_or_create_bpmn_process(
    session: Session,
    *,
    tenant_id: str,
    process_definition: BpmnProcessDefinitionModel,
    process_identifier: str,
) -> BpmnProcessModel:
    # A stored definition can be reused across many process instances, but each
    # instance needs its own runtime BPMN process row and workflow-state blob.
    bpmn_process = BpmnProcessModel(
        m8f_tenant_id=tenant_id,
        guid=None,
        bpmn_process_definition_id=process_definition.id,
        top_level_process_id=None,
        direct_parent_process_id=None,
        properties_json={
            "root": process_identifier,
            BPMN_PROCESS_IDENTIFIER_KEY: process_identifier,
        },
        json_data_hash=JsonDataModel.create_or_update_from_payload(
            session,
            tenant_id,
            {
                "bpmn_process_definition_id": process_definition.id,
                "process_identifier": process_identifier,
            },
        ),
        started_at=None,
        ended_at=None,
    )
    session.add(bpmn_process)
    session.flush()
    return bpmn_process


def _ensure_bpmn_version_snapshot(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    bpmn_xml_text: str | bytes | None,
    dmn_xml_text: str | bytes | None,
    occurred_at: datetime,
) -> ProcessModelBpmnVersionModel:
    if bpmn_xml_text is None:
        raise ValidationError("Cannot create a BPMN version snapshot without BPMN XML")

    normalized_bpmn_xml = (
        bpmn_xml_text.decode("utf-8")
        if isinstance(bpmn_xml_text, bytes)
        else bpmn_xml_text
    )
    bpmn_xml_hash = hashlib.sha256(normalized_bpmn_xml.encode("utf-8")).hexdigest()
    normalized_dmn_xml = (
        dmn_xml_text.decode("utf-8")
        if isinstance(dmn_xml_text, bytes)
        else dmn_xml_text
    )
    dmn_xml_hash = hashlib.sha256(
        (normalized_dmn_xml or "").encode("utf-8")
    ).hexdigest()
    snapshot = session.scalar(
        select(ProcessModelBpmnVersionModel).where(
            ProcessModelBpmnVersionModel.m8f_tenant_id == tenant_id,
            ProcessModelBpmnVersionModel.process_model_identifier
            == process_model_identifier,
            ProcessModelBpmnVersionModel.bpmn_xml_hash == bpmn_xml_hash,
            ProcessModelBpmnVersionModel.dmn_xml_hash == dmn_xml_hash,
        )
    )
    if snapshot is None:
        snapshot = ProcessModelBpmnVersionModel(
            m8f_tenant_id=tenant_id,
            process_model_identifier=process_model_identifier,
            bpmn_xml_hash=bpmn_xml_hash,
            bpmn_xml_file_contents=normalized_bpmn_xml,
            dmn_xml_hash=dmn_xml_hash,
            dmn_xml_file_contents=normalized_dmn_xml,
            created_at=occurred_at,
        )
        session.add(snapshot)
        session.flush()
    return snapshot


def _select_process_identifier(
    bpmn_xml: str | bytes,
    *,
    bpmn_process_id: str | None,
) -> str:
    parser = _RuntimeSpiffBpmnParser(validator=None)
    parser.add_bpmn_str(
        _coerce_xml_bytes(bpmn_xml),
        filename="definition-process-selector.bpmn",
    )
    process_ids = parser.get_process_ids()
    if bpmn_process_id is None:
        if len(process_ids) != 1:
            raise ValidationError(
                "A BPMN process id must be supplied when the definition contains "
                "multiple executable processes"
            )
        return process_ids[0]
    if bpmn_process_id not in process_ids:
        raise NotFoundError(
            f"BPMN process id {bpmn_process_id!r} was not found in the definition"
        )
    return bpmn_process_id


_START_INPUT_MAX_BYTES = 1_048_576
_START_INPUT_MAX_NESTING = 100


def _validate_start_input(
    start_input: dict[str, Any] | None,
    submission_metadata: Mapping[str, Any] | None,
    *,
    start_input_max_bytes: int | None = None,
) -> None:
    if start_input_max_bytes is not None and (
        isinstance(start_input_max_bytes, bool)
        or not isinstance(start_input_max_bytes, int)
        or start_input_max_bytes <= 0
    ):
        raise ValidationError("start_input_max_bytes must be a positive integer")
    max_bytes = (
        _START_INPUT_MAX_BYTES
        if start_input_max_bytes is None
        else start_input_max_bytes
    )
    if start_input is None:
        return
    if not isinstance(start_input, dict):
        raise ValidationError("start_input must be a JSON object")

    def validate_json_value(
        value: object,
        path: str,
        depth: int = 1,
        ancestors: frozenset[int] = frozenset(),
    ) -> None:
        if isinstance(value, (list, dict)) and id(value) in ancestors:
            raise ValidationError(
                "start_input must be finite-depth JSON without circular references"
            )
        if depth > _START_INPUT_MAX_NESTING:
            raise ValidationError("start_input must not exceed 100 nested JSON levels")
        if value is None or isinstance(value, (str, bool, int)):
            return
        if isinstance(value, float):
            if not math.isfinite(value):
                raise ValidationError(f"start_input {path} must be a finite number")
            return
        if isinstance(value, list):
            nested_ancestors = ancestors | {id(value)}
            for index, item in enumerate(value):
                validate_json_value(
                    item, f"{path}[{index}]", depth + 1, nested_ancestors
                )
            return
        if isinstance(value, dict):
            nested_ancestors = ancestors | {id(value)}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise ValidationError(f"start_input {path} keys must be strings")
                validate_json_value(item, f"{path}.{key}", depth + 1, nested_ancestors)
            return
        raise ValidationError(
            f"start_input {path} contains unsupported JSON value {type(value).__name__}"
        )

    try:
        for key, value in start_input.items():
            if not isinstance(key, str):
                raise ValidationError("start_input top-level keys must be strings")
            if key in {"lane_owners", "data_objects"} or key.startswith("__m8f_"):
                raise ValidationError(f"start_input key {key!r} is reserved")
            if submission_metadata is not None and key in submission_metadata:
                raise ValidationError(
                    f"start_input key {key!r} also appears in submission_metadata"
                )
            validate_json_value(value, key)
    except RecursionError as exc:
        raise ValidationError(
            "start_input must be finite-depth JSON without circular references"
        ) from exc
    try:
        serialized = json.dumps(
            start_input,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
    except (RecursionError, TypeError, ValueError) as exc:
        raise ValidationError(
            "start_input must be finite-depth JSON without circular references"
        ) from exc
    try:
        serialized_size = len(serialized.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise ValidationError("start_input must contain valid UTF-8 text") from exc
    if serialized_size > max_bytes:
        raise ValidationError(
            f"start_input exceeds the serialized UTF-8 size limit of {max_bytes} bytes"
        )


def _validate_start_key(start_key: str | None, start_caller_id: str | None) -> None:
    if start_key is None:
        if start_caller_id is not None:
            raise ValidationError("A start caller requires a start key")
        return
    if (
        not isinstance(start_key, str)
        or not start_key.strip()
        or len(start_key) > 255
        or "\x00" in start_key
    ):
        raise ValidationError("A start key must contain 1 to 255 characters")
    try:
        start_key.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValidationError("A start key must contain valid UTF-8 text") from exc
    if (
        not isinstance(start_caller_id, str)
        or not start_caller_id.strip()
        or len(start_caller_id) > 255
        or "\x00" in start_caller_id
    ):
        raise ValidationError(
            "A start_caller_id must contain 1 to 255 characters when start_key is set"
        )
    try:
        start_caller_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValidationError(
            "A start_caller_id must contain valid UTF-8 text"
        ) from exc


def _start_request_digest(
    *,
    process_model_identifier: str,
    participant: str | None,
    start_input: Mapping[str, Any] | None,
    submission_metadata: Mapping[str, Any] | None,
) -> str:
    request = {
        "process_model_identifier": process_model_identifier,
        "participant": participant,
        "start_input": start_input,
        "submission_metadata": {
            key: str(value)
            for key, value in sorted((submission_metadata or {}).items())
        },
    }
    try:
        canonical = json.dumps(
            request,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except RecursionError as exc:
        raise ValidationError(
            "start_input must not exceed 100 nested JSON levels"
        ) from exc
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _find_start_key(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    start_caller_id: str,
    start_key: str,
) -> ProcessInstanceModel | None:
    return session.scalar(
        select(ProcessInstanceModel)
        .where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.process_model_identifier == process_model_identifier,
            ProcessInstanceModel.start_caller_id == start_caller_id,
            ProcessInstanceModel.start_key == start_key,
        )
        .execution_options(populate_existing=True)
    )


def _require_matching_start_digest(
    instance: ProcessInstanceModel,
    request_digest: str,
    *,
    collaboration_correlation_key: str | None = None,
) -> None:
    if instance.start_request_digest != request_digest or (
        collaboration_correlation_key is not None
        and instance.collaboration_correlation_key != collaboration_correlation_key
    ):
        raise StartKeyConflictError(
            "The start key was already used with different request inputs"
        )


def _is_start_key_unique_violation(exc: IntegrityError) -> bool:
    diagnostic = getattr(getattr(exc, "orig", None), "diag", None)
    if getattr(diagnostic, "constraint_name", None) == (
        "uq_process_instance_start_scope_key"
    ):
        return True
    message = str(getattr(exc, "orig", exc)).lower()
    if any(
        index_name in message
        for index_name in (
            "uq_process_instance_start_scope_key",
            "uq_process_instance_tenant_start_key",
        )
    ):
        return True
    return (
        "unique constraint failed: process_instance.m8f_tenant_id, "
        "process_instance.start_caller_id, "
        "process_instance.process_model_identifier, process_instance.start_key"
    ) in message


def _process_start_uses_shared_transaction(
    session: Session, process_definition: BpmnProcessDefinitionModel
) -> bool:
    source = process_definition.source_bpmn_xml or ""
    if (
        "compensateEventDefinition" in source
        or _session_engine(session) is None
        or isinstance(session.get_bind(), Connection)
        or session.get_bind().dialect.name == "sqlite"
    ):
        return True
    return any(
        tag in source
        for tag in (
            "signalEventDefinition",
            "messageEventDefinition",
            "receiveTask",
            "dataStore",
            "callActivity",
        )
    )


_PENDING_START_CLAIMS_KEY = "_m8f_pending_independent_start_claims"
_COMMITTING_START_CLAIMS_KEY = "_m8f_committing_independent_start_claims"
_START_CLAIM_HOOKS_KEY = "_m8f_start_claim_rollback_hooks_registered"
_START_CLAIM_COMMIT_ERROR_ROLLBACK_KEY = "_m8f_start_claim_commit_error_rollback"


def _finish_pending_start_claims(
    engine: Engine, claims: Sequence[tuple[str, int, datetime]]
) -> None:
    try:
        with Session(bind=engine, autoflush=False) as cleanup_session:
            for tenant_id, process_instance_id, claimed_at in claims:
                process_instance = cleanup_session.scalar(
                    select(ProcessInstanceModel).where(
                        ProcessInstanceModel.m8f_tenant_id == tenant_id,
                        ProcessInstanceModel.id == process_instance_id,
                        ProcessInstanceModel.execution_started_at == claimed_at,
                    )
                )
                if (
                    process_instance is not None
                    and process_instance.workflow_state_json is None
                ):
                    process_instance.execution_started_at = None
            cleanup_session.commit()
    except Exception:
        logger.exception(
            "Could not clear keyed-start execution claims after caller rollback"
        )


def _schedule_pending_start_claim_cleanup(
    engine: Engine, claims: Sequence[tuple[str, int, datetime]]
) -> None:
    # ConnectionEvents.rollback and rollback_savepoint fire before the DBAPI
    # transaction is rolled back. Run the cleanup separately so it cannot wait
    # on locks still held by the caller's transaction and prevent that rollback.
    Thread(
        target=_finish_pending_start_claims,
        args=(engine, tuple(claims)),
        name="m8f-start-claim-cleanup",
        daemon=False,
    ).start()


def _claim_transaction_is_rolled_back(owner: Any, rolled_back: Any) -> bool:
    transaction = owner
    while transaction is not None:
        if transaction is rolled_back:
            return True
        transaction = transaction.parent
    return False


def _discard_pending_start_claims(session: Session) -> None:
    # A savepoint commit is not the caller's transaction boundary. Reparent
    # its claims so an outer rollback can still clear them.
    nested_transaction = session.get_nested_transaction()
    if nested_transaction is not None:
        parent = nested_transaction.parent
        pending = session.info.get(_PENDING_START_CLAIMS_KEY, ())
        if pending:
            session.info[_PENDING_START_CLAIMS_KEY] = [
                (
                    tenant_id,
                    process_instance_id,
                    claimed_at,
                    parent if owner is nested_transaction else owner,
                )
                for tenant_id, process_instance_id, claimed_at, owner in pending
            ]
        return
    session.info.pop(_PENDING_START_CLAIMS_KEY, None)


def _clear_pending_start_claims_after_rollback(
    session: Session, previous_transaction: Any
) -> None:
    pending = session.info.get(_PENDING_START_CLAIMS_KEY, ())
    if not pending:
        return
    rolled_back = []
    remaining = []
    for tenant_id, process_instance_id, claimed_at, owner in pending:
        claim = (tenant_id, process_instance_id, claimed_at)
        if _claim_transaction_is_rolled_back(owner, previous_transaction):
            rolled_back.append(claim)
        else:
            remaining.append((tenant_id, process_instance_id, claimed_at, owner))
    if remaining:
        session.info[_PENDING_START_CLAIMS_KEY] = remaining
    else:
        session.info.pop(_PENDING_START_CLAIMS_KEY, None)
    if rolled_back:
        engine = _session_engine(session)
        if engine is not None:
            _finish_pending_start_claims(engine, rolled_back)


def _finish_session_transaction_claims(session: Session, transaction: Any) -> None:
    pending = session.info.get(_PENDING_START_CLAIMS_KEY, ())
    if not pending:
        return
    if transaction.parent is None:
        claims = [
            (tenant_id, process_instance_id, claimed_at)
            for tenant_id, process_instance_id, claimed_at, _owner in pending
        ]
        session.info.pop(_PENDING_START_CLAIMS_KEY, None)
        engine = _session_engine(session)
        if engine is not None:
            _finish_pending_start_claims(engine, claims)


def _clear_connection_start_claims_after_rollback(connection: Connection) -> None:
    if connection.info.get(_START_CLAIM_COMMIT_ERROR_ROLLBACK_KEY):
        return
    claims = connection.info.pop(_PENDING_START_CLAIMS_KEY, ())
    connection.info.pop(_COMMITTING_START_CLAIMS_KEY, None)
    if claims:
        _schedule_pending_start_claim_cleanup(
            connection.engine,
            [
                (tenant_id, process_instance_id, claimed_at)
                for tenant_id, process_instance_id, claimed_at, _path in claims
            ],
        )


def _mark_connection_start_claims_committing(connection: Connection) -> None:
    claims = connection.info.pop(_PENDING_START_CLAIMS_KEY, ())
    if claims:
        connection.info[_COMMITTING_START_CLAIMS_KEY] = claims


def _clear_connection_savepoint_claims(
    connection: Connection, savepoint: str, _context: Any
) -> None:
    pending = connection.info.get(_PENDING_START_CLAIMS_KEY, ())
    rolled_back = []
    remaining = []
    for tenant_id, process_instance_id, claimed_at, path in pending:
        claim = (tenant_id, process_instance_id, claimed_at)
        if savepoint in path:
            rolled_back.append(claim)
        else:
            remaining.append((tenant_id, process_instance_id, claimed_at, path))
    if remaining:
        connection.info[_PENDING_START_CLAIMS_KEY] = remaining
    else:
        connection.info.pop(_PENDING_START_CLAIMS_KEY, None)
    if rolled_back:
        _schedule_pending_start_claim_cleanup(connection.engine, rolled_back)


def _reparent_connection_savepoint_claims(
    connection: Connection, savepoint: str, _context: Any
) -> None:
    pending = connection.info.get(_PENDING_START_CLAIMS_KEY, ())
    if pending:
        connection.info[_PENDING_START_CLAIMS_KEY] = [
            (
                tenant_id,
                process_instance_id,
                claimed_at,
                tuple(name for name in path if name != savepoint),
            )
            for tenant_id, process_instance_id, claimed_at, path in pending
        ]


def _clear_connection_start_claims_after_commit_error(
    exception_context: Any,
) -> None:
    connection = exception_context.connection
    if (
        connection is not None
        and exception_context.statement is None
        and (
            connection.info.get(_PENDING_START_CLAIMS_KEY)
            or connection.info.get(_COMMITTING_START_CLAIMS_KEY)
        )
    ):
        connection.info[_START_CLAIM_COMMIT_ERROR_ROLLBACK_KEY] = True
        try:
            # A failed DBAPI commit can leave the database transaction open.
            # Roll it back before a separate session clears the claim.
            connection.rollback()
        except Exception:
            logger.exception("Could not roll back a failed keyed-start commit")
        finally:
            connection.info.pop(_START_CLAIM_COMMIT_ERROR_ROLLBACK_KEY, None)
        claims = connection.info.pop(_COMMITTING_START_CLAIMS_KEY, ())
        claims += connection.info.pop(_PENDING_START_CLAIMS_KEY, ())
        if claims:
            _finish_pending_start_claims(
                connection.engine,
                [
                    (tenant_id, process_instance_id, claimed_at)
                    for tenant_id, process_instance_id, claimed_at, _path in claims
                ],
            )


def _track_independent_start_claim(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    claimed_at: datetime,
) -> None:
    bind = session.get_bind()
    if isinstance(bind, Connection):
        if not sqlalchemy_event.contains(
            bind, "rollback", _clear_connection_start_claims_after_rollback
        ):
            sqlalchemy_event.listen(
                bind, "commit", _mark_connection_start_claims_committing
            )
            sqlalchemy_event.listen(
                bind,
                "rollback",
                _clear_connection_start_claims_after_rollback,
            )
            sqlalchemy_event.listen(
                bind,
                "rollback_savepoint",
                _clear_connection_savepoint_claims,
            )
            sqlalchemy_event.listen(
                bind,
                "release_savepoint",
                _reparent_connection_savepoint_claims,
            )
        engine = bind.engine
        if not sqlalchemy_event.contains(
            engine, "handle_error", _clear_connection_start_claims_after_commit_error
        ):
            sqlalchemy_event.listen(
                engine,
                "handle_error",
                _clear_connection_start_claims_after_commit_error,
            )
        current_savepoint = bind.get_nested_transaction()
        path: list[str] = []
        while current_savepoint is not None:
            path.append(current_savepoint._savepoint)
            current_savepoint = current_savepoint._previous_nested
        # A prior successful transaction leaves its claims in the committing
        # slot until this connection is used again. They are no longer eligible
        # for rollback cleanup.
        bind.info.pop(_COMMITTING_START_CLAIMS_KEY, None)
        claims = bind.info.setdefault(_PENDING_START_CLAIMS_KEY, [])
        claims.append((tenant_id, process_instance.id, claimed_at, tuple(path)))
        return
    if not session.info.get(_START_CLAIM_HOOKS_KEY):
        sqlalchemy_event.listen(session, "after_commit", _discard_pending_start_claims)
        sqlalchemy_event.listen(
            session,
            "after_soft_rollback",
            _clear_pending_start_claims_after_rollback,
        )
        sqlalchemy_event.listen(
            session,
            "after_transaction_end",
            _finish_session_transaction_claims,
        )
        session.info[_START_CLAIM_HOOKS_KEY] = True
    owner = session.get_nested_transaction() or session.get_transaction()
    claims = session.info.setdefault(_PENDING_START_CLAIMS_KEY, [])
    claims.append((tenant_id, process_instance.id, claimed_at, owner))


def _claim_start_execution_independently(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
) -> bool:
    engine = _session_engine(session)
    if engine is None:
        return False
    started_at = datetime.now(UTC)
    if engine.dialect.name == "sqlite":
        result = session.execute(
            update(ProcessInstanceModel)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant_id,
                ProcessInstanceModel.id == process_instance.id,
                ProcessInstanceModel.execution_started_at.is_(None),
            )
            .values(execution_started_at=started_at)
        )
        session.flush()
        claimed = isinstance(result, CursorResult) and result.rowcount == 1
        session.refresh(process_instance, attribute_names=["execution_started_at"])
        return claimed
    claim_session = Session(bind=engine, autoflush=False, expire_on_commit=False)
    instance_visible_to_claim_session = False
    try:
        result = claim_session.execute(
            update(ProcessInstanceModel)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant_id,
                ProcessInstanceModel.id == process_instance.id,
                ProcessInstanceModel.execution_started_at.is_(None),
            )
            .values(execution_started_at=started_at)
        )
        claimed = isinstance(result, CursorResult) and result.rowcount == 1
        if not claimed:
            instance_visible_to_claim_session = (
                claim_session.scalar(
                    select(ProcessInstanceModel.id).where(
                        ProcessInstanceModel.m8f_tenant_id == tenant_id,
                        ProcessInstanceModel.id == process_instance.id,
                    )
                )
                is not None
            )
        claim_session.commit()
    except Exception:
        claim_session.rollback()
        raise
    finally:
        claim_session.close()
    if not claimed and not instance_visible_to_claim_session:
        # The process instance may still be uncommitted in the caller's
        # transaction (for example, when its definition was just imported).
        # In that case the independent session cannot claim it; set the marker
        # through the caller's transaction instead of returning an unstarted
        # instance.
        result = session.execute(
            update(ProcessInstanceModel)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant_id,
                ProcessInstanceModel.id == process_instance.id,
                ProcessInstanceModel.execution_started_at.is_(None),
            )
            .values(execution_started_at=started_at)
        )
        session.flush()
        claimed = isinstance(result, CursorResult) and result.rowcount == 1
    session.refresh(process_instance, attribute_names=["execution_started_at"])
    if claimed:
        _track_independent_start_claim(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            claimed_at=started_at,
        )
    return claimed


def _claim_start_execution_before_first_step(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    occurred_at: datetime,
) -> bool:
    definition = process_instance.bpmn_process_definition
    if definition is not None and _process_start_uses_shared_transaction(
        session, definition
    ):
        # A Connection-bound Session is short-lived. Committing the marker in
        # its caller-owned transaction leaves a concurrency window where other
        # connections see the durable instance without seeing the marker or
        # workflow state. Claim independently, and bind rollback cleanup to
        # the caller's Connection transaction.
        if process_instance.start_key is not None and isinstance(
            session.get_bind(), Connection
        ):
            return _claim_start_execution_independently(
                session,
                tenant_id=tenant_id,
                process_instance=process_instance,
            )
        process_instance.execution_started_at = occurred_at
        session.flush()
        return True
    return _claim_start_execution_independently(
        session,
        tenant_id=tenant_id,
        process_instance=process_instance,
    )


def _resume_interrupted_start(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    call_activity_resolver: CallActivityResolver | None,
) -> ProcessInstanceModel | None:
    if process_instance.bpmn_version_id is None:
        return None
    version = session.scalar(
        select(ProcessModelBpmnVersionModel).where(
            ProcessModelBpmnVersionModel.id == process_instance.bpmn_version_id,
            ProcessModelBpmnVersionModel.m8f_tenant_id
            == process_instance.m8f_tenant_id,
        )
    )
    if version is None:
        return None
    stored_process = process_instance.bpmn_process
    stored_properties = (
        stored_process.properties_json if stored_process is not None else None
    )
    stored_participant = (
        stored_properties.get(BPMN_PROCESS_IDENTIFIER_KEY)
        or stored_properties.get("root")
        if isinstance(stored_properties, Mapping)
        else None
    )
    participant = (
        stored_participant
        if isinstance(stored_participant, str)
        else _select_process_identifier(
            version.bpmn_xml_file_contents, bpmn_process_id=None
        )
    )
    return initialize_process_instance_workflow(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        process_instance_id=process_instance.id,
        bpmn_xml=version.bpmn_xml_file_contents,
        dmn_xml=version.dmn_xml_file_contents,
        bpmn_process_id=participant,
        started_at=process_instance.started_at,
        call_activity_resolver=call_activity_resolver,
    )


def _apply_start_input_to_workflow(
    workflow: BpmnWorkflow, start_input: Mapping[str, Any] | None
) -> None:
    if start_input:
        workflow.data.update(copy.deepcopy(start_input))
        workflow.task_tree.data.update(copy.deepcopy(start_input))


def _require_start_condition(
    bpmn_xml: str | bytes,
    *,
    bpmn_process_id: str | None,
    submission_metadata: Mapping[str, Any] | None,
    start_input: Mapping[str, Any] | None = None,
) -> None:
    """Refuse to start a conditional-only process whose conditions are all false.

    Runs before the instance row exists, so a start that would fail on an unset
    variable, or wait forever on a false condition, creates nothing. The data is
    the start metadata as the workflow will see it. An unset variable counts as
    false, as it does for conditional event subprocesses.
    """
    source = _coerce_xml_bytes(bpmn_xml)
    if b"conditionalEventDefinition" not in source:
        return
    process_id = _select_process_identifier(source, bpmn_process_id=bpmn_process_id)
    root = ElementTree.fromstring(source)
    process = next(
        (node for node in root.iter(f"{BPMN}process") if node.get("id") == process_id),
        None,
    )
    if process is None:
        return
    conditions: list[str] = []
    for start in process.findall(f"{BPMN}startEvent"):
        definitions = [
            child for child in start if child.tag.endswith("EventDefinition")
        ]
        if (
            len(definitions) != 1
            or definitions[0].tag != f"{BPMN}conditionalEventDefinition"
        ):
            return
        conditions.append((definitions[0].findtext(f"{BPMN}condition") or "").strip())
    if not conditions:
        return
    data = _submitted_values(submission_metadata or {})
    data.update(start_input or {})
    environment = _script_environment()
    holds = False
    # Every condition is evaluated, so a broken one is reported even when
    # another holds: Spiff evaluates them all once the instance runs.
    for expression in conditions:
        try:
            holds = bool(environment.evaluate(expression, dict(data))) or holds
        except NameError:
            continue
        except Exception as exc:
            raise ValidationError(
                f"Error evaluating start condition {expression!r}: {exc}"
            ) from exc
    if holds:
        return
    raise StartConditionNotMetError(
        "This process starts when its condition is met; the supplied data does "
        "not meet it, so no instance was started"
    )


def _persist_workflow_state(
    session: Session,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    *,
    occurred_at: datetime,
) -> None:
    from m8flow_core.services.signal_registry import sync_instance_signals

    searchable = _lock_searchable_instance(session, process_instance)
    sync_instance_signals(session, process_instance, workflow, occurred_at)
    sync_instance_messages(session, process_instance, workflow)
    if process_instance.collaboration_correlation_key is not None:
        _enqueue_collaboration_messages(
            session, process_instance, workflow, occurred_at
        )
    serialized_state = _serialize_runtime_workflow(workflow)
    process_instance.workflow_engine_version = _WORKFLOW_STATE_SERIALIZER_VERSION
    serialized_workflow = _serialize_workflow_dict(workflow)
    if comp := coordinator(workflow):
        persist_compensation(session, process_instance, comp, occurred_at)
    _sync_process_definition_from_workflow(
        session,
        process_instance=process_instance,
        serialized_workflow=serialized_workflow,
        occurred_at=occurred_at,
    )
    _sync_bpmn_process_from_workflow(
        session,
        process_instance=process_instance,
        serialized_workflow=serialized_workflow,
        serialized_state=serialized_state,
    )
    _sync_task_models_from_workflow(
        session,
        process_instance=process_instance,
        serialized_workflow=serialized_workflow,
        occurred_at=occurred_at,
    )
    if searchable:
        _sync_searchable_variables(session, process_instance, workflow)
    _sync_intermediate_timer_scheduler_job(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def _enqueue_collaboration_messages(
    session: Session,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> None:
    definition = process_instance.bpmn_process_definition
    routes = definition.collaboration_metadata["message_flows"]
    catches = None
    gateway_targets = None
    for event in workflow.get_events():
        if not isinstance(event.event_definition, CollaborationThrowDefinition):
            workflow.bpmn_events.append(event)
            continue
        for route in routes:
            if (
                route["source_process_id"] != workflow.spec.name
                or route["source_ref"] != event.payload["source_ref"]
                or route["target_kind"] is None
            ):
                continue
            if catches is None:
                catches = read_message_catches(_require_source_bpmn_xml(definition))
            target = (route["target_process_id"], route["target_ref"])
            message_payload = event.payload.get("message_payload", {})
            qualifier = _hash_payload(
                {"task_id": event.payload["task_id"], "flow_id": route["id"]}
            )
            payload = {
                "flow_id": route["id"],
                "source_ref": event.payload["source_ref"],
                "source_task_id": event.payload["task_id"],
                "message_ref": route["routed_message_ref"],
                "bpmn_version_id": process_instance.bpmn_version_id,
                "correlation_key": process_instance.collaboration_correlation_key,
                "message_payload": message_payload,
                "correlation_digest": _key_digest(
                    message_payload, catches[target].property_paths
                ),
            }
            if route["target_kind"] == "catch":
                if gateway_targets is None:
                    gateway_targets = collaboration_gateway_targets(
                        definition.source_bpmn_xml
                    )
                if target in gateway_targets:
                    payload["gateway_activations"] = capture_gateway_activations(
                        session, process_instance, route
                    )
            upsert_scheduler_job(
                session,
                tenant_id=process_instance.m8f_tenant_id,
                job_key=build_scheduler_job_key(
                    job_type=SchedulerJobType.collaboration_message,
                    process_instance_id=process_instance.id,
                    qualifier=qualifier,
                ),
                job_type=SchedulerJobType.collaboration_message,
                process_instance_id=process_instance.id,
                bpmn_process_definition_id=definition.id,
                run_at=occurred_at,
                payload_json=payload,
                created_at=occurred_at,
                updated_at=occurred_at,
            )


def _cancel_compensation(
    session: Session, process_instance: ProcessInstanceModel, occurred_at: datetime
) -> None:
    state = process_instance.workflow_state_json
    if state is None or "m8f_compensation" not in json.loads(state):
        return
    workflow = _restore_workflow(state)
    comp = coordinator(workflow)
    if comp is None:
        raise InvalidStateError("Compensation snapshot is missing its journal")
    for tree in execution_workflows(workflow):
        if not tree.completed:
            tree.cancel()
    for run in comp.state["runs"].values():
        if run["status"] in {"running", "failed"}:
            run["status"] = "cancelled"
    for record in comp.state["records"].values():
        if record["status"] not in {"completed", "cancelled"}:
            record["status"] = "cancelled"
    _persist_workflow_state(
        session, process_instance, workflow, occurred_at=occurred_at
    )
    # Handler work items may have been created after the instance's relationship
    # collection was loaded. Close them from the tenant-scoped query as well.
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def _sync_process_definition_from_workflow(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    serialized_workflow: Mapping[str, Any],
    occurred_at: datetime,
) -> None:
    process_definition = process_instance.bpmn_process_definition
    if process_definition is None:
        return

    serialized_spec = serialized_workflow.get("spec")
    if not isinstance(serialized_spec, Mapping):
        raise ValidationError("Serialized workflow is missing the top-level spec")
    serialized_process_identifier = serialized_spec.get("name")
    if not isinstance(serialized_process_identifier, str):
        raise ValidationError("Serialized workflow spec is missing its name")

    spec_payload = dict(serialized_spec)
    spec_payload.pop("task_specs", None)

    participant_prefix = None
    if process_definition.collaboration_metadata is not None:
        participant_prefix = serialized_process_identifier
    else:
        if process_definition.explicit_process_model_identifier is None:
            process_definition.process_model_identifier = (
                process_instance.process_model_identifier
            )
        process_definition.bpmn_identifier = serialized_process_identifier
        existing_properties = dict(process_definition.properties_json or {})
        merged_properties = dict(spec_payload)
        for key, value in existing_properties.items():
            if key.startswith("__m8f_") or key not in merged_properties:
                merged_properties[key] = value
        process_definition.properties_json = merged_properties
        process_definition.updated_at = occurred_at

    _sync_serialized_task_specs(
        session,
        serialized_spec,
        tenant_id=process_instance.m8f_tenant_id,
        process_definition_id=process_definition.id,
        occurred_at=occurred_at,
        task_identifier_prefix=participant_prefix,
    )
    subprocess_specs = serialized_workflow.get("subprocess_specs")
    if isinstance(subprocess_specs, Mapping):
        for subprocess_name, subprocess_spec in subprocess_specs.items():
            if isinstance(subprocess_spec, Mapping):
                _sync_serialized_task_specs(
                    session,
                    subprocess_spec,
                    tenant_id=process_instance.m8f_tenant_id,
                    process_definition_id=process_definition.id,
                    occurred_at=occurred_at,
                    task_identifier_prefix=_qualified_task_identifier(
                        participant_prefix, str(subprocess_name)
                    ),
                )


def _sync_serialized_task_specs(
    session: Session,
    serialized_spec: Mapping[str, Any],
    *,
    tenant_id: str,
    process_definition_id: int,
    occurred_at: datetime,
    task_identifier_prefix: str | None = None,
) -> None:
    task_specs = serialized_spec.get("task_specs")
    if not isinstance(task_specs, Mapping):
        raise ValidationError("Serialized workflow spec is missing task specs")
    for task_name, task_spec_payload in task_specs.items():
        if isinstance(task_spec_payload, Mapping):
            task_identifier = str(task_name)
            database_identifier = _qualified_task_identifier(
                task_identifier_prefix, task_identifier
            )
            persisted_payload = dict(task_spec_payload)
            persisted_payload["__m8f_task_identifier"] = task_identifier
            scope_identifier = task_identifier_prefix or serialized_spec.get("name")
            if isinstance(scope_identifier, str):
                persisted_payload["__m8f_retry_scope"] = scope_identifier
            _upsert_task_definition_from_payload(
                session,
                tenant_id=tenant_id,
                process_definition_id=process_definition_id,
                task_identifier=database_identifier,
                task_spec_payload=persisted_payload,
                occurred_at=occurred_at,
            )


def _sync_task_models_from_workflow(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    serialized_workflow: Mapping[str, Any],
    occurred_at: datetime,
) -> None:
    if process_instance.bpmn_process_definition_id is None:
        raise ValidationError("Process instance is missing a BPMN process definition")

    task_definitions = {
        task_definition.bpmn_identifier: task_definition
        for task_definition in session.scalars(
            select(TaskDefinitionModel).where(
                TaskDefinitionModel.m8f_tenant_id == process_instance.m8f_tenant_id,
                TaskDefinitionModel.bpmn_process_definition_id
                == process_instance.bpmn_process_definition_id,
            )
        ).all()
    }

    participant_prefix = (
        serialized_workflow["spec"]["name"]
        if process_instance.collaboration_correlation_key is not None
        else None
    )
    serialized_task_rows = _iter_serialized_task_rows(
        serialized_workflow,
        identifier_prefix=participant_prefix,
        participant_prefix=participant_prefix,
    )
    if not serialized_task_rows:
        raise ValidationError("Serialized workflow is missing task rows")
    for _task_guid, task_spec_identifier, task_payload in serialized_task_rows:
        task_definition = task_definitions.get(task_spec_identifier)
        if task_definition is None:
            raise ValidationError(
                f"Task definition {task_spec_identifier!r} was not found for "
                f"process definition {process_instance.bpmn_process_definition_id}"
            )
        _upsert_task_model_from_payload(
            session,
            process_instance=process_instance,
            task_definition=task_definition,
            task_payload=task_payload,
            occurred_at=occurred_at,
        )
    _delete_dropped_predicted_task_models(
        session,
        process_instance=process_instance,
        kept_guids={task_guid for task_guid, _, _ in serialized_task_rows},
    )


_PREDICTED_TASK_STATES = frozenset(
    TaskState.get_name(state)
    for state in (TaskState.MAYBE, TaskState.LIKELY, TaskState.FUTURE)
)


def _delete_dropped_predicted_task_models(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    kept_guids: set[str],
) -> None:
    """Delete the rows of predicted tasks the workflow no longer has.

    Spiff drops a task's predicted children when it cancels the task, for
    example when an interrupting catcher cancels the rest of a scope. The sync
    only upserts, so a step predicted before the instance was saved kept a
    FUTURE row after it was dropped. Rows of steps that ran, waited,
    failed or were cancelled are history and stay, and so does any row a work
    item or an event refers to. One query finds the rows; nothing is lazy-loaded.
    """
    tenant_id = process_instance.m8f_tenant_id
    candidates = session.scalars(
        select(TaskModel.guid).where(
            TaskModel.m8f_tenant_id == tenant_id,
            TaskModel.process_instance_id == process_instance.id,
            TaskModel.state.in_(_PREDICTED_TASK_STATES),
            ~exists().where(
                WorkItemModel.m8f_tenant_id == tenant_id,
                WorkItemModel.task_guid == TaskModel.guid,
            ),
            ~exists().where(
                ProcessInstanceEventModel.m8f_tenant_id == tenant_id,
                ProcessInstanceEventModel.task_guid == TaskModel.guid,
            ),
        )
    ).all()
    dropped = [guid for guid in candidates if guid not in kept_guids]
    if not dropped:
        return
    # future_task's ON DELETE CASCADE is not enforced on SQLite without the
    # foreign_keys pragma, so its rows are deleted explicitly first.
    session.execute(
        delete(FutureTaskModel).where(
            FutureTaskModel.m8f_tenant_id == tenant_id,
            FutureTaskModel.guid.in_(dropped),
        )
    )
    session.execute(
        delete(TaskModel).where(
            TaskModel.m8f_tenant_id == tenant_id,
            TaskModel.guid.in_(dropped),
        )
    )


def _iter_serialized_task_rows(
    serialized_workflow: Mapping[str, Any],
    *,
    identifier_prefix: str | None = None,
    participant_prefix: str | None = None,
) -> Sequence[tuple[str, str, Mapping[str, Any]]]:
    rows: list[tuple[str, str, Mapping[str, Any]]] = []
    serialized_tasks = serialized_workflow.get("tasks")
    if isinstance(serialized_tasks, Mapping):
        for task_guid, task_payload in serialized_tasks.items():
            if not isinstance(task_payload, Mapping):
                continue
            task_spec_name = task_payload.get("task_spec")
            if not isinstance(task_spec_name, str):
                raise ValidationError(
                    f"Serialized task {task_guid!r} is missing its task spec identifier"
                )
            task_definition_identifier = _qualified_task_identifier(
                identifier_prefix, task_spec_name
            )
            rows.append((str(task_guid), task_definition_identifier, task_payload))
    subprocesses = serialized_workflow.get("subprocesses")
    if isinstance(subprocesses, Mapping):
        for subprocess in subprocesses.values():
            if isinstance(subprocess, Mapping):
                subprocess_name = subprocess.get("spec")
                if not isinstance(subprocess_name, str):
                    raise ValidationError(
                        "Serialized subprocess is missing its spec identifier"
                    )
                rows.extend(
                    _iter_serialized_task_rows(
                        subprocess,
                        identifier_prefix=_qualified_task_identifier(
                            participant_prefix, subprocess_name
                        ),
                        participant_prefix=participant_prefix,
                    )
                )
    return rows


def _upsert_task_definition(
    session: Session,
    *,
    tenant_id: str,
    process_definition_id: int,
    task_spec: object,
    task_identifier_prefix: str | None = None,
    occurred_at: datetime,
) -> TaskDefinitionModel:
    task_spec_payload = _WORKFLOW_SERIALIZER.to_dict(task_spec)
    if not isinstance(task_spec_payload, Mapping):
        raise ValidationError("Task spec serializer did not produce a dictionary")
    source_task_identifier = getattr(task_spec, "name", None)
    if not isinstance(source_task_identifier, str) or not source_task_identifier:
        raise ValidationError("Task spec is missing its serialized identifier")
    task_identifier = _qualified_task_identifier(
        task_identifier_prefix, source_task_identifier
    )
    serialized_payload = dict(task_spec_payload)
    serialized_payload["__m8f_task_identifier"] = source_task_identifier
    return _upsert_task_definition_from_payload(
        session,
        tenant_id=tenant_id,
        process_definition_id=process_definition_id,
        task_identifier=task_identifier,
        task_spec_payload=serialized_payload,
        occurred_at=occurred_at,
    )


def _qualified_task_identifier(prefix: str | None, identifier: str) -> str:
    if prefix is None:
        return identifier
    qualified = f"{prefix}::{identifier}"
    if len(qualified) > 255:
        return f"sha256::{hashlib.sha256(qualified.encode('utf-8')).hexdigest()}"
    return qualified


def _task_definition_identifier_prefix(
    workflow: Any, *, collaboration: bool
) -> str | None:
    if workflow is None:
        return None
    participant = workflow.top_workflow.spec.name if collaboration else None
    if (
        workflow.parent_workflow is None
        and getattr(workflow, "_m8f_compensation_context", None) is None
    ):
        return participant
    return _qualified_task_identifier(participant, workflow.spec.name)


def _upsert_task_definition_from_payload(
    session: Session,
    *,
    tenant_id: str,
    process_definition_id: int,
    task_identifier: str,
    task_spec_payload: Mapping[str, Any],
    occurred_at: datetime,
) -> TaskDefinitionModel:
    task_definition = session.scalar(
        select(TaskDefinitionModel).where(
            TaskDefinitionModel.m8f_tenant_id == tenant_id,
            TaskDefinitionModel.bpmn_process_definition_id == process_definition_id,
            TaskDefinitionModel.bpmn_identifier == task_identifier,
        )
    )
    serialized_payload = dict(task_spec_payload)
    serialized_payload.setdefault("__m8f_task_identifier", task_identifier)
    task_name = serialized_payload.get("bpmn_name")
    task_typename = serialized_payload.get("typename")
    if not isinstance(task_typename, str) or not task_typename:
        raise ValidationError(
            f"Task definition {task_identifier!r} is missing its typename"
        )
    if task_definition is None:
        values = {
            "m8f_tenant_id": tenant_id,
            "bpmn_process_definition_id": process_definition_id,
            "bpmn_identifier": task_identifier,
            "bpmn_name": task_name if isinstance(task_name, str) else None,
            "typename": task_typename,
            "properties_json": serialized_payload,
            "created_at": occurred_at,
            "updated_at": occurred_at,
        }
        dialect_name = session.get_bind().dialect.name
        if dialect_name == "postgresql":
            session.execute(
                postgresql_insert(TaskDefinitionModel)
                .values(**values)
                .on_conflict_do_nothing(
                    index_elements=[
                        TaskDefinitionModel.m8f_tenant_id,
                        TaskDefinitionModel.bpmn_process_definition_id,
                        TaskDefinitionModel.bpmn_identifier,
                    ]
                )
            )
        elif dialect_name == "sqlite":
            session.execute(
                sqlite_insert(TaskDefinitionModel)
                .values(**values)
                .on_conflict_do_nothing(
                    index_elements=[
                        TaskDefinitionModel.m8f_tenant_id,
                        TaskDefinitionModel.bpmn_process_definition_id,
                        TaskDefinitionModel.bpmn_identifier,
                    ]
                )
            )
        else:
            task_definition = TaskDefinitionModel(**values)
            session.add(task_definition)
            session.flush()

        if task_definition is None:
            task_definition = session.scalar(
                select(TaskDefinitionModel).where(
                    TaskDefinitionModel.m8f_tenant_id == tenant_id,
                    TaskDefinitionModel.bpmn_process_definition_id
                    == process_definition_id,
                    TaskDefinitionModel.bpmn_identifier == task_identifier,
                )
            )
        if task_definition is None:
            raise InvalidStateError(
                f"Task definition {task_identifier!r} could not be persisted"
            )

    task_definition.bpmn_name = task_name if isinstance(task_name, str) else None
    task_definition.typename = task_typename
    task_definition.properties_json = serialized_payload
    task_definition.updated_at = occurred_at

    session.flush()
    return task_definition


def _process_start_authorization_metadata(
    *,
    process_definition: BpmnProcessDefinitionModel,
    requested_bpmn_process_id: str | None,
) -> dict[str, object]:
    return {
        "bpmn_process_definition_id": process_definition.id,
        "process_model_identifier": process_definition.process_model_identifier,
        "bpmn_identifier": process_definition.bpmn_identifier,
        "bpmn_name": process_definition.bpmn_name,
        "requested_bpmn_process_id": requested_bpmn_process_id,
    }


def _materialize_ready_manual_tasks(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> list[WorkItemModel]:
    ready_tasks = _current_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
    )
    materialized: list[WorkItemModel] = []
    for task in ready_tasks:
        materialized.append(
            _materialize_single_manual_task(
                session,
                process_instance=process_instance,
                workflow=workflow,
                task=task,
                occurred_at=occurred_at,
            )
        )
    return materialized


def _sync_inactive_work_items(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> None:
    ready_manual_task_guids = {
        str(task.id)
        for task in _current_ready_manual_tasks(
            session,
            process_instance=process_instance,
            workflow=workflow,
        )
    }
    work_items = session.scalars(
        select(WorkItemModel).where(
            WorkItemModel.m8f_tenant_id == process_instance.m8f_tenant_id,
            WorkItemModel.process_instance_id == process_instance.id,
            WorkItemModel.completed.is_(False),
        )
    ).all()
    for work_item in work_items:
        task_model = (
            session.get(TaskModel, work_item.task_guid)
            if work_item.task_guid is not None
            else None
        )
        if work_item.task_guid not in ready_manual_task_guids:
            _close_inactive_work_item(
                session,
                process_instance=process_instance,
                work_item=work_item,
                task_state_name=task_model.state if task_model is not None else None,
                occurred_at=occurred_at,
            )
            continue
        if task_model is None:
            continue
        if task_model.state == TaskState.get_name(TaskState.READY):
            continue

        _close_inactive_work_item(
            session,
            process_instance=process_instance,
            work_item=work_item,
            task_state_name=task_model.state,
            occurred_at=occurred_at,
        )


def _current_ready_manual_tasks(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
) -> list[Task]:
    ready_tasks: list[Task] = []
    for task in runtime_tasks(workflow, state=TaskState.READY, manual=True):
        task_model = session.get(TaskModel, str(task.id))
        if task_model is None:
            continue
        if task_model.process_instance_id != process_instance.id:
            continue
        if task_model.state != TaskState.get_name(TaskState.READY):
            continue
        ready_tasks.append(task)
    return ready_tasks


def _close_inactive_work_item(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    work_item: WorkItemModel,
    task_state_name: str | None,
    occurred_at: datetime,
) -> None:
    if work_item.completed:
        return

    close_work_item(
        work_item,
        state=WorkItemState(_inactive_work_item_status(task_state_name)),
        occurred_at=occurred_at,
    )

    task_model = work_item.task_model
    if task_model is not None and task_model.future_task is not None:
        task_model.future_task.completed = True
        task_model.future_task.updated_at = occurred_at

    event_type = _inactive_work_item_event_type(task_state_name)
    if event_type is not None:
        record_process_instance_event(
            session,
            tenant_id=process_instance.m8f_tenant_id,
            process_instance_id=process_instance.id,
            event_type=event_type,
            task_guid=work_item.task_guid,
            user_id=None,
            occurred_at=occurred_at,
        )

    session.flush()


def _inactive_work_item_status(task_state_name: str | None) -> str:
    if task_state_name is not None and task_state_name in {
        TaskState.get_name(TaskState.CANCELLED),
        TaskState.get_name(TaskState.COMPLETED),
        TaskState.get_name(TaskState.ERROR),
        M8F_TERMINATED_TASK_STATE,
    }:
        return task_state_name
    return WorkItemState.TERMINATED.value


def _inactive_work_item_event_type(
    task_state_name: str | None,
) -> ProcessLifecycleEventType | TaskEventType | None:
    if task_state_name == TaskState.get_name(TaskState.CANCELLED):
        return TaskEventType.task_cancelled
    if task_state_name == TaskState.get_name(TaskState.ERROR):
        return TaskEventType.task_failed
    return None


def _materialize_single_manual_task(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    task: Task,
    occurred_at: datetime,
) -> WorkItemModel:
    task_id = str(task.id)
    if process_instance.bpmn_process is None:
        raise ValidationError("Process instance is missing a BPMN process")
    if process_instance.bpmn_process_definition_id is None:
        raise ValidationError("Process instance is missing a BPMN process definition")
    if process_instance.process_initiator_id is None:
        raise ValidationError("Process instance is missing a process initiator")

    task_definition = _upsert_task_definition(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        process_definition_id=process_instance.bpmn_process_definition_id,
        task_spec=task.task_spec,
        task_identifier_prefix=_task_definition_identifier_prefix(
            getattr(task, "workflow", None),
            collaboration=process_instance.collaboration_correlation_key is not None,
        ),
        occurred_at=occurred_at,
    )
    task_model = _upsert_task_model(
        session,
        process_instance=process_instance,
        task_definition=task_definition,
        task=task,
        occurred_at=occurred_at,
    )
    work_item = _upsert_work_item(
        session,
        process_instance=process_instance,
        task_model=task_model,
        task=task,
        task_definition=task_definition,
        occurred_at=occurred_at,
    )
    definition = process_instance.bpmn_process_definition
    assign_work_item_potential_owners(
        session,
        process_instance=process_instance,
        work_item=work_item,
        lane_name=getattr(task.task_spec, "lane", None),
        task_data=getattr(task, "data", None),
        definition_properties=(
            definition.properties_json if definition is not None else None
        ),
    )
    task_model.future_task = _upsert_future_task(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        guid=task_id,
        occurred_at=occurred_at,
    )
    session.flush()
    return work_item


def _upsert_future_task(
    session: Session,
    *,
    tenant_id: str,
    guid: str,
    occurred_at: datetime,
) -> FutureTaskModel:
    future_task = session.get(FutureTaskModel, guid)
    if future_task is None:
        future_task = FutureTaskModel(
            m8f_tenant_id=tenant_id,
            guid=guid,
            run_at=occurred_at,
            queued_to_run_at=occurred_at,
            completed=False,
            archived_for_process_instance_status=False,
            updated_at=occurred_at,
        )
        session.add(future_task)
    else:
        future_task.run_at = occurred_at
        future_task.queued_to_run_at = occurred_at
        future_task.completed = False
        future_task.archived_for_process_instance_status = False
        future_task.updated_at = occurred_at

    session.flush()
    return future_task


def _upsert_task_model(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    task_definition: TaskDefinitionModel,
    task: Task,
    occurred_at: datetime,
) -> TaskModel:
    serialized_task = _WORKFLOW_SERIALIZER.to_dict(task)
    if not isinstance(serialized_task, Mapping):
        raise ValidationError("Task serializer did not produce a dictionary")
    if comp := coordinator(task.workflow.top_workflow):
        serialized_task = comp.encode_payload(dict(serialized_task))
    return _upsert_task_model_from_payload(
        session,
        process_instance=process_instance,
        task_definition=task_definition,
        task_payload=serialized_task,
        occurred_at=occurred_at,
    )


def _upsert_task_model_from_payload(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    task_definition: TaskDefinitionModel,
    task_payload: Mapping[str, Any],
    occurred_at: datetime,
) -> TaskModel:
    task_guid = task_payload.get("id")
    if not isinstance(task_guid, str) or not task_guid:
        raise ValidationError("Serialized task is missing its guid")
    task_model = session.get(TaskModel, task_guid)
    properties_json = dict(task_payload)
    task_data = properties_json.pop("data", {})
    json_data_hash = JsonDataModel.create_or_update_from_payload(
        session,
        process_instance.m8f_tenant_id,
        task_data if isinstance(task_data, Mapping) else {},
    )
    python_env_data_hash = JsonDataModel.create_or_update_from_payload(
        session, process_instance.m8f_tenant_id, {}
    )

    serialized_state = properties_json.get("state")
    if not isinstance(serialized_state, int):
        raise ValidationError(f"Serialized task {task_guid!r} is missing its state")
    task_state_name = TaskState.get_name(serialized_state)
    runtime_info = {
        "spiff_task_id": task_guid,
        "spiff_task_state": task_state_name,
        "manual": task_definition.properties_json.get("manual", False),
        "lane": task_definition.properties_json.get("lane"),
    }
    task_is_terminal = task_state_name in {
        TaskState.get_name(TaskState.COMPLETED),
        TaskState.get_name(TaskState.CANCELLED),
        TaskState.get_name(TaskState.ERROR),
    }

    if task_model is None:
        task_model = TaskModel(
            m8f_tenant_id=process_instance.m8f_tenant_id,
            guid=task_guid,
            bpmn_process_id=process_instance.bpmn_process_id
            if process_instance.bpmn_process_id is not None
            else _raise_value_error("Process instance is missing a BPMN process"),
            process_instance_id=process_instance.id,
            task_definition_id=task_definition.id,
            state=task_state_name,
            properties_json=properties_json,
            json_data_hash=json_data_hash,
            python_env_data_hash=python_env_data_hash,
            runtime_info=runtime_info,
            started_at=occurred_at,
            ended_at=occurred_at if task_is_terminal else None,
        )
        session.add(task_model)
    else:
        task_model.bpmn_process_id = (
            process_instance.bpmn_process_id
            if process_instance.bpmn_process_id is not None
            else task_model.bpmn_process_id
        )
        task_model.process_instance_id = process_instance.id
        task_model.task_definition_id = task_definition.id
        # Every save visits every task: one that had already ended keeps its time.
        if not task_is_terminal:
            task_model.ended_at = None
        elif task_model.state != task_state_name or task_model.ended_at is None:
            task_model.ended_at = occurred_at
        task_model.state = task_state_name
        task_model.properties_json = properties_json
        task_model.json_data_hash = json_data_hash
        task_model.python_env_data_hash = python_env_data_hash
        task_model.runtime_info = runtime_info
        task_model.started_at = (
            occurred_at if task_model.started_at is None else task_model.started_at
        )

    session.flush()
    return task_model


def _upsert_work_item(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    task_model: TaskModel,
    task: Task,
    task_definition: TaskDefinitionModel,
    occurred_at: datetime,
) -> WorkItemModel:
    work_item = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.m8f_tenant_id == process_instance.m8f_tenant_id,
            WorkItemModel.process_instance_id == process_instance.id,
            WorkItemModel.task_guid == task_model.guid,
        )
    )
    if work_item is None:
        work_item = WorkItemModel(
            m8f_tenant_id=process_instance.m8f_tenant_id,
            process_instance_id=process_instance.id,
            task_guid=task_model.guid,
            completed_by_user_id=None,
            actual_owner_id=None,
            task_status=WorkItemState.READY.value,
            updated_at=occurred_at,
            created_at=occurred_at,
            completed=False,
        )
        session.add(work_item)
    else:
        work_item.task_guid = task_model.guid
        if work_item.task_status != WorkItemState.CLAIMED.value or work_item.completed:
            prepare_work_item_for_ready_state(work_item, occurred_at=occurred_at)

    process_instance.task_updated_at = occurred_at
    session.flush()
    return work_item


def refresh_resumed_instance_runtime(
    session: Session,
    process_instance: ProcessInstanceModel,
    occurred_at: datetime,
) -> None:
    """Give a resumed instance its waiting status and timer job back.

    The scheduler drops a suspended instance's timer job, and only a waiting or
    user-input instance has its timers run, so without this no timer fired again.
    """
    if process_instance.workflow_state_json is None:
        return
    workflow = _restore_workflow(process_instance.workflow_state_json)
    _update_process_instance_status_from_workflow(
        process_instance, workflow, occurred_at=occurred_at
    )
    _sync_intermediate_timer_scheduler_job(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )


def cancel_process_instance_workflow(
    session: Session,
    *,
    tenant_id: str,
    process_instance: ProcessInstanceModel,
    occurred_at: datetime,
) -> None:
    """Stop the main flow and run the undo handlers of its completed work.

    The instance stays ``cancelling`` while handlers wait for people or timers,
    and becomes ``cancelled`` once every handler finishes. A handler failure
    puts it in ``error`` with the recovery point flushed, like any other
    compensation failure; a retry resumes the undo and still ends ``cancelled``.
    """
    workflow = _restore_workflow(
        process_instance.workflow_state_json or "",
        data_store_session=session,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant_id,
            process_instance_id=process_instance.id,
            process_definition_id=process_instance.bpmn_process_definition_id,
        ),
    )
    comp = coordinator(workflow)
    if comp is None:
        raise InvalidStateError("Compensation snapshot is missing its journal")
    comp.cancel_instance(
        str(uuid5(NAMESPACE_URL, f"m8flow:cancel:{process_instance.id}"))
    )
    process_instance.status = ProcessInstanceStatus.cancelling.value
    try:
        _run_workflow_with_service_task_failure_handling(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
        )
    except WorkflowTaskException as exc:
        _transition_failed_workflow_task_if_needed(
            session,
            tenant_id=tenant_id,
            process_instance=process_instance,
            workflow=workflow,
            occurred_at=occurred_at,
            exc=exc,
        )
        raise
    _persist_workflow_state(
        session, process_instance, workflow, occurred_at=occurred_at
    )
    _sync_inactive_work_items(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _materialize_ready_manual_tasks(
        session,
        process_instance=process_instance,
        workflow=workflow,
        occurred_at=occurred_at,
    )
    _update_process_instance_status_from_workflow(
        process_instance, workflow, occurred_at=occurred_at
    )


def close_open_work_items(
    session: Session,
    process_instance: ProcessInstanceModel,
    *,
    state: Any,
    occurred_at: datetime,
) -> None:
    """Close the instance's open work items, found by query.

    ``process_instance.work_items`` can be stale: items created after it was
    loaded in the same session are missing from it.
    """
    from m8flow_core.services.work_items import close_work_item

    for work_item in session.scalars(
        select(WorkItemModel).where(
            WorkItemModel.m8f_tenant_id == process_instance.m8f_tenant_id,
            WorkItemModel.process_instance_id == process_instance.id,
            WorkItemModel.completed.is_(False),
        )
    ):
        close_work_item(work_item, state=state, occurred_at=occurred_at)


def finish_cancelled_process_instance(
    session: Session,
    process_instance: ProcessInstanceModel,
    *,
    occurred_at: datetime,
) -> None:
    """Close a cancelled instance's remaining runtime state and record the event.

    Task rows keep the states the runtime gave them (completed or cancelled);
    only work items that are somehow still open are closed here.
    """
    from m8flow_core.services.message_registry import retire_instance_messages
    from m8flow_core.services.signal_registry import retire_instance_signals
    from m8flow_core.services.work_items import WorkItemState

    process_instance.status = ProcessInstanceStatus.cancelled.value
    process_instance.ended_at = occurred_at
    process_instance.updated_at = occurred_at
    if process_instance.bpmn_process is not None:
        process_instance.bpmn_process.ended_at = occurred_at
    retire_instance_messages(session, process_instance)
    retire_instance_signals(session, process_instance)
    _archive_completed_workflow_runtime_state(process_instance, occurred_at=occurred_at)
    close_open_work_items(
        session,
        process_instance,
        state=WorkItemState.CANCELLED,
        occurred_at=occurred_at,
    )
    record_process_instance_event(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        process_instance_id=process_instance.id,
        event_type=ProcessLifecycleEventType.process_instance_cancelled,
        occurred_at=occurred_at,
        # Who cancelled, not who or what finished the last undo step.
        user_id=session.scalar(
            select(ProcessInstanceEventModel.user_id)
            .where(
                ProcessInstanceEventModel.m8f_tenant_id
                == process_instance.m8f_tenant_id,
                ProcessInstanceEventModel.process_instance_id == process_instance.id,
                ProcessInstanceEventModel.event_type
                == ProcessLifecycleEventType.process_instance_cancel_requested.value,
            )
            .order_by(ProcessInstanceEventModel.id.desc())
            .limit(1)
        ),
    )


def _update_process_instance_status_from_workflow(
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    *,
    occurred_at: datetime,
) -> None:
    comp = coordinator(workflow)
    if comp is not None and comp.cancel_run is not None:
        if process_instance.status == ProcessInstanceStatus.cancelled.value:
            return
        if not comp.pending:
            session = object_session(process_instance)
            if session is None:
                raise InvalidStateError("Process instance is not attached to a session")
            finish_cancelled_process_instance(
                session, process_instance, occurred_at=occurred_at
            )
            return
        process_instance.status = ProcessInstanceStatus.cancelling.value
        process_instance.ended_at = None
        process_instance.updated_at = occurred_at
        process_instance.task_updated_at = occurred_at
        return

    if runtime_completed(workflow):
        process_instance.status = ProcessInstanceStatus.complete.value
        process_instance.ended_at = occurred_at
        process_instance.updated_at = occurred_at
        if process_instance.bpmn_process is not None:
            process_instance.bpmn_process.ended_at = occurred_at
        _archive_completed_workflow_runtime_state(
            process_instance, occurred_at=occurred_at
        )
        return

    if runtime_tasks(workflow, state=TaskState.READY, manual=True):
        process_instance.status = ProcessInstanceStatus.user_input_required.value
    elif runtime_tasks(workflow, state=TaskState.WAITING):
        process_instance.status = ProcessInstanceStatus.waiting.value
    else:
        process_instance.status = ProcessInstanceStatus.running.value
    process_instance.ended_at = None
    process_instance.updated_at = occurred_at
    process_instance.task_updated_at = occurred_at
    if process_instance.bpmn_process is not None:
        if process_instance.bpmn_process.started_at is None:
            process_instance.bpmn_process.started_at = (
                process_instance.started_at or occurred_at
            )
        process_instance.bpmn_process.ended_at = None


def _archive_completed_workflow_runtime_state(
    process_instance: ProcessInstanceModel,
    *,
    occurred_at: datetime,
) -> None:
    for task in process_instance.tasks:
        if task.future_task is None:
            continue
        task.future_task.completed = True
        task.future_task.archived_for_process_instance_status = True
        task.future_task.updated_at = occurred_at


def _sync_timer_start_scheduler_jobs_for_definition(
    session: Session,
    *,
    process_definition: BpmnProcessDefinitionModel,
    occurred_at: datetime,
    timer_start_payloads: list[dict[str, Any]] | None = None,
) -> None:
    if process_definition.id is None:
        raise ValidationError("Process definition must be persisted before scheduling")

    if timer_start_payloads is None:
        timer_start_payloads = _collect_timer_start_payloads_for_definition(
            process_definition
        )
    expected_job_keys: set[str] = set()

    for payload in timer_start_payloads:
        qualifier = str(payload.get("task_spec_name") or "").strip()
        if not qualifier:
            raise ValidationError("Timer start payload is missing its task spec name")
        if "bpmn_process_id" in payload:
            qualifier = _hash_payload(
                {"process_id": payload["bpmn_process_id"], "timer_id": qualifier}
            )
        job_key = build_scheduler_job_key(
            job_type=SchedulerJobType.timer_start,
            bpmn_process_definition_id=process_definition.id,
            qualifier=qualifier,
        )
        expected_job_keys.add(job_key)
        upsert_scheduler_job(
            session,
            tenant_id=process_definition.m8f_tenant_id,
            job_key=job_key,
            job_type=SchedulerJobType.timer_start,
            bpmn_process_definition_id=process_definition.id,
            run_at=datetime.fromtimestamp(float(payload["run_at_in_seconds"]), UTC),
            payload_json={
                "scheduled_from": "process_definition_import",
                "timer_task": payload,
            },
            updated_at=occurred_at,
            created_at=occurred_at,
        )

    for scheduler_job in session.scalars(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == process_definition.m8f_tenant_id,
            SchedulerJobModel.job_type == SchedulerJobType.timer_start.value,
            SchedulerJobModel.bpmn_process_definition_id == process_definition.id,
        )
    ).all():
        if scheduler_job.job_key in expected_job_keys:
            continue
        session.delete(scheduler_job)

    session.flush()


def _sync_intermediate_timer_scheduler_job(
    session: Session,
    *,
    process_instance: ProcessInstanceModel,
    workflow: BpmnWorkflow,
    occurred_at: datetime,
) -> None:
    if process_instance.id is None:
        raise ValidationError("Process instance must be persisted before scheduling")

    job_key = build_scheduler_job_key(
        job_type=SchedulerJobType.intermediate_timer,
        process_instance_id=process_instance.id,
    )
    waiting_timer_payloads = _collect_intermediate_timer_payloads(workflow)
    if not waiting_timer_payloads:
        delete_scheduler_job(
            session,
            tenant_id=process_instance.m8f_tenant_id,
            job_key=job_key,
        )
        return

    next_run_at_in_seconds = min(
        payload["run_at_in_seconds"] for payload in waiting_timer_payloads
    )
    upsert_scheduler_job(
        session,
        tenant_id=process_instance.m8f_tenant_id,
        job_key=job_key,
        job_type=SchedulerJobType.intermediate_timer,
        process_instance_id=process_instance.id,
        bpmn_process_definition_id=process_instance.bpmn_process_definition_id,
        run_at=datetime.fromtimestamp(float(next_run_at_in_seconds), UTC),
        payload_json={
            "scheduled_from": "workflow_runtime",
            "timer_tasks": waiting_timer_payloads,
        },
        updated_at=occurred_at,
        created_at=occurred_at,
    )


def _collect_timer_start_payloads_for_definition(
    process_definition: BpmnProcessDefinitionModel,
) -> list[dict[str, Any]]:
    source_bpmn_xml = process_definition.source_bpmn_xml
    if source_bpmn_xml is None:
        return []
    if not _definition_contains_timer_start_event(source_bpmn_xml):
        return []

    collaboration = process_definition.collaboration_metadata
    if collaboration is not None:
        parser = _MetadataBpmnParser(validator=None)
        parser.add_bpmn_str(
            collaboration_parser_source(_coerce_xml_bytes(source_bpmn_xml))
        )
        if process_definition.source_dmn_xml is not None:
            parser.add_dmn_str(_coerce_xml_bytes(process_definition.source_dmn_xml))
        payloads: list[dict[str, Any]] = []
        for process_id in collaboration["executable_process_ids"]:
            spec = parser.get_spec(process_id)
            if not any(
                _timer_definition(start.event_definition) is not None
                for start in spec.bpmn_start_events
            ):
                continue
            workflow = BpmnWorkflow(
                spec,
                {
                    name: child
                    for name, child in parser.get_subprocess_specs(process_id).items()
                    if child is not None
                },
            )
            _validate_timer_start_events(workflow)
            _prime_collaboration_start_events(workflow)
            timers = _collect_timer_start_payloads(workflow, include_ready=True)
            payloads.extend(
                {**payload, "bpmn_process_id": process_id} for payload in timers
            )
        return payloads

    workflow = _build_workflow(
        bpmn_xml=source_bpmn_xml,
        dmn_xml=process_definition.source_dmn_xml,
        bpmn_process_id=None,
        resolve_call_activities=False,
    )
    # Inspect top-level timer starts without executing any start path. This
    # avoids consuming a plain start or running due-start side effects such as
    # persistent data-store writes during definition import.
    _validate_timer_start_events(workflow)
    _prime_collaboration_start_events(workflow)
    return _collect_timer_start_payloads(workflow, include_ready=True)


def _timer_definition(event_definition: object) -> TimerEventDefinition | None:
    """Return a start event's timer, including one inside a Multiple trigger.

    A Multiple start fires on any one of its triggers, so its timer is scheduled
    like a plain timer start. A Parallel Multiple start needs every trigger at
    once, which one timer job can't satisfy, so it has none.
    """
    if isinstance(event_definition, TimerEventDefinition):
        return event_definition
    if isinstance(event_definition, MultipleEventDefinition) and not (
        event_definition.parallel
    ):
        return next(
            (
                item
                for item in event_definition.event_definitions
                if isinstance(item, TimerEventDefinition)
            ),
            None,
        )
    return None


def _validate_timer_start_events(workflow: BpmnWorkflow) -> None:
    """Validate start timers through the same Spiff runtime they use."""
    for task in workflow.get_tasks():
        if task.workflow is not workflow or not isinstance(task.task_spec, StartEvent):
            continue
        timer_definition = _timer_definition(task.task_spec.event_definition)
        if timer_definition is None:
            continue

        expression = timer_definition.expression
        try:
            if isinstance(timer_definition, CycleTimerEventDefinition):
                if timer_definition is task.task_spec.event_definition:
                    timer_definition.cycle_complete(task)
                else:
                    _prime_multiple_start_timer(task, timer_definition)
                event_value = task.internal_data.get("event_value")
                if isinstance(
                    timer_definition, cron_timers.CronCycleTimerEventDefinition
                ):
                    continue
                duration = (
                    event_value.get("duration")
                    if isinstance(event_value, Mapping)
                    else None
                )
                if not isinstance(duration, (int, float)) or duration <= 0:
                    raise ValueError(
                        "Recurring timer start intervals need a positive duration"
                    )
            elif timer_definition is task.task_spec.event_definition:
                timer_definition.has_fired(task)
            else:
                _prime_multiple_start_timer(task, timer_definition)
        except Exception as exc:
            if isinstance(timer_definition, TimeDateEventDefinition):
                accepted_format = "an ISO 8601 date/time"
            elif isinstance(timer_definition, DurationTimerEventDefinition):
                accepted_format = "an ISO 8601 duration"
            else:
                accepted_format = (
                    "an ISO 8601 repeating interval or a supported six- or "
                    "seven-field Camunda cron expression"
                )
            raise ValidationError(
                f"Invalid timer start expression {expression!r}; expected "
                f"{accepted_format}."
            ) from exc


def _prime_multiple_start_timer(
    task: Task, timer_definition: TimerEventDefinition
) -> None:
    """Compute the due time of a timer inside a Multiple start trigger.

    Spiff only does this for a plain timer start, so a Multiple start has no
    event_value until core sets one the same way.
    """
    if task.internal_data.get("event_value") is not None:
        return
    if isinstance(timer_definition, cron_timers.CronCycleTimerEventDefinition):
        timer_definition.cycle_complete(task)
        return
    if isinstance(timer_definition, CycleTimerEventDefinition):
        expression = task.workflow.script_engine.evaluate(
            task, timer_definition.expression
        )
        cycles, start, duration = TimerEventDefinition.parse_iso_recurring_interval(
            expression
        )
        task.internal_data["event_value"] = {
            "cycles": cycles,
            "next": start.isoformat(),
            "duration": duration.total_seconds(),
        }
        return
    timer_definition.has_fired(task)


def _definition_contains_timer_start_event(source_bpmn_xml: str | bytes) -> bool:
    root = ElementTree.fromstring(_coerce_xml_bytes(source_bpmn_xml))
    namespace = {"bpmn": "http://www.omg.org/spec/BPMN/20100524/MODEL"}
    return bool(
        root.findall(
            ".//bpmn:startEvent[bpmn:timerEventDefinition]",
            namespace,
        )
    )


def _collect_intermediate_timer_payloads(
    workflow: BpmnWorkflow,
) -> list[dict[str, Any]]:
    return _collect_waiting_timer_payloads(
        workflow,
        start_event_type_name="exclude",
    )


def _collect_timer_start_payloads(
    workflow: BpmnWorkflow,
    *,
    include_ready: bool = False,
) -> list[dict[str, Any]]:
    return _collect_waiting_timer_payloads(
        workflow,
        start_event_type_name="only",
        include_ready=include_ready,
    )


def _collect_waiting_timer_payloads(
    workflow: BpmnWorkflow,
    *,
    start_event_type_name: str,
    include_ready: bool = False,
) -> list[dict[str, Any]]:
    timer_payloads: list[dict[str, Any]] = []
    states = TaskState.WAITING | TaskState.READY if include_ready else TaskState.WAITING
    for task in runtime_tasks(workflow, state=states):
        # Only the top-level process's start events start new instances. An
        # event subprocess's timer start runs inside a live instance, so it is
        # scheduled like an intermediate timer.
        is_start_event = (
            type(task.task_spec).__name__ == "StartEvent" and task.workflow is workflow
        )
        if start_event_type_name == "exclude" and is_start_event:
            continue
        if start_event_type_name == "only" and not is_start_event:
            continue
        if is_start_event:
            event_definition = _timer_definition(task.task_spec.event_definition)
        else:
            # Gateways and Multiple event subprocess starts can contain a timer.
            event_definition = pending_timer(task)
        if event_definition is None:
            continue
        if is_start_event and event_definition is not task.task_spec.event_definition:
            _prime_multiple_start_timer(task, event_definition)

        raw_event_value = _waiting_timer_event_value(task)
        timer_payloads.append(
            {
                "task_guid": str(task.id),
                "task_spec_name": getattr(task.task_spec, "name", None),
                "task_spec_type": type(task.task_spec).__name__,
                "event_definition_type": type(event_definition).__name__,
                "event_value": raw_event_value,
                "run_at_in_seconds": _timer_event_run_at_in_seconds(raw_event_value),
            }
        )

    timer_payloads.sort(
        key=lambda payload: (
            payload["run_at_in_seconds"],
            str(payload.get("task_guid") or ""),
        )
    )
    return timer_payloads


def _force_waiting_timer_start_task_due(
    workflow: BpmnWorkflow,
    *,
    timer_start_task_spec_name: str,
    due_at: datetime,
) -> bool:
    if _workflow_has_progressed_past_timer_start(workflow):
        return False

    for task in runtime_tasks(workflow, state=TaskState.WAITING):
        if type(task.task_spec).__name__ != "StartEvent":
            continue
        event_definition = getattr(task.task_spec, "event_definition", None)
        timer_definition = _timer_definition(event_definition)
        if timer_definition is None:
            continue
        if getattr(task.task_spec, "name", None) != timer_start_task_spec_name:
            continue
        if timer_definition is not event_definition:
            # Spiff doesn't run a timer inside a Multiple trigger on its own, so
            # deliver the due timer as the trigger that fired.
            task.task_spec.catch(task, BpmnEvent(timer_definition, payload={}))
            task.task_spec._update(task)
            return True

        internal_data = getattr(task, "internal_data", None)
        if not isinstance(internal_data, MutableMapping):
            raise ValidationError("Waiting timer start task is missing internal data")
        internal_data["event_value"] = _forced_due_timer_event_value(
            internal_data.get("event_value"),
            due_at=due_at,
            timer_start_occurrence=True,
        )
        return True

    raise ValidationError(
        "Timer start event "
        f"{timer_start_task_spec_name!r} was not found in waiting state"
    )


def _workflow_has_progressed_past_timer_start(
    workflow: BpmnWorkflow,
) -> bool:
    if runtime_completed(workflow):
        return True
    if runtime_tasks(workflow, state=TaskState.READY):
        return True
    return any(
        type(task.task_spec).__name__ != "StartEvent"
        for task in runtime_tasks(workflow, state=TaskState.WAITING)
    )


def _forced_due_timer_event_value(
    event_value: object,
    *,
    due_at: datetime,
    timer_start_occurrence: bool = False,
) -> str | dict[str, Any]:
    # Keep forced timers just in the past so cycle_complete sees them as due.
    forced_current_time = cron_timers.utc_now() - timedelta(seconds=1)
    forced_due_at = min(due_at, forced_current_time).isoformat()
    if isinstance(event_value, str):
        return forced_due_at
    if isinstance(event_value, Mapping):
        forced_value = dict(event_value)
        forced_value["next"] = forced_due_at
        if timer_start_occurrence and isinstance(forced_value.get("cron"), str):
            forced_value["timer_start_occurrence_once"] = True
        return forced_value
    raise ValidationError("Waiting timer task is missing its event_value")


def _waiting_timer_event_value(task: Task) -> str | dict[str, Any]:
    internal_data = getattr(task, "internal_data", None)
    if not isinstance(internal_data, Mapping):
        raise ValidationError("Waiting timer task is missing internal timer data")

    event_value = internal_data.get("event_value")
    if isinstance(event_value, str):
        return event_value
    if isinstance(event_value, Mapping):
        return dict(event_value)
    raise ValidationError("Waiting timer task is missing its event_value")


def _timer_event_run_at_in_seconds(event_value: str | Mapping[str, Any]) -> int:
    return math.ceil(_timer_event_due_at(event_value).timestamp())


def _timer_event_due_at(event_value: str | Mapping[str, Any]) -> datetime:
    if isinstance(event_value, Mapping):
        next_value = event_value.get("next")
        if not isinstance(next_value, str) or not next_value:
            raise ValidationError(
                "Recurring timer event payload is missing its next due timestamp"
            )
        event_value = next_value

    due_at = datetime.fromisoformat(event_value)
    if due_at.tzinfo is None:
        due_at = due_at.replace(tzinfo=UTC)
    return due_at


def _get_ready_work_items(
    process_instance: ProcessInstanceModel,
) -> list[WorkItemModel]:
    return [
        work_item
        for work_item in process_instance.work_items
        if (
            not work_item.completed
            and work_item.task_status == WorkItemState.READY.value
        )
    ]


def _persist_task_payload(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
    task_payload: Mapping[str, object] | None,
    completed_at: datetime,
) -> None:
    if not task_payload:
        return
    for key, value in task_payload.items():
        upsert_process_instance_metadata(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
            key=str(key),
            value=str(value),
            updated_at=completed_at,
            created_at=completed_at,
        )


def _apply_metadata_to_workflow(
    workflow: BpmnWorkflow,
    metadata: Mapping[str, Any],
) -> None:
    if not metadata:
        return
    workflow.data.update(metadata)
    workflow.task_tree.data.update(metadata)
    _forget_search_writes(workflow, metadata)


def _apply_metadata_to_task(
    workflow: BpmnWorkflow,
    task: Task,
    metadata: Mapping[str, Any],
) -> None:
    if not metadata:
        return
    workflow.data.update(metadata)
    task.set_data(**metadata)
    _forget_search_writes(workflow, metadata)


def _forget_search_writes(workflow: BpmnWorkflow, metadata: Mapping[str, Any]) -> None:
    from m8flow_core.services.task_variable_search import PROCESS_WRITES

    written = workflow.data.get(PROCESS_WRITES, {})
    for name in metadata.keys() & written.keys():
        del written[name]


def _load_process_instance_metadata_payload(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> dict[str, Any]:
    rows = get_process_instance_metadata(
        session,
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
    )
    return _submitted_values({row.key: row.value for row in rows})


def _submitted_values(values: Mapping[str, object]) -> dict[str, Any]:
    """Decode submitted values, leaving out ``lane_owners``.

    That key decides who may work on later tasks, so only the definition and the
    process's own scripts may set it. It is dropped rather than refused because
    a form can send back every value it was shown.
    """
    return {
        str(key): _coerce_metadata_value(str(value))
        for key, value in values.items()
        if key != LANE_OWNERS_KEY
    }


def _coerce_metadata_value(value: str) -> Any:
    normalized = value.strip()
    lower = normalized.lower()
    if lower == "true":
        return True
    if lower == "false":
        return False
    if lower in {"none", "null"}:
        return None
    try:
        return ast.literal_eval(normalized)
    except Exception:
        return value


def _hash_payload(payload: Mapping[str, Any]) -> str:
    normalized = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _load_process_instance(
    session: Session,
    *,
    tenant_id: str,
    process_instance_id: int,
) -> ProcessInstanceModel:
    process_instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == tenant_id,
            ProcessInstanceModel.id == process_instance_id,
        )
    )
    if process_instance is None:
        raise NotFoundError(
            "Process instance "
            f"{process_instance_id} was not found for tenant {tenant_id}"
        )
    from m8flow_core.services.signal_registry import lock_event_instance

    lock_collaboration_instance(session, process_instance)
    lock_event_instance(session, process_instance)
    reject_legacy_compensation_state(session, process_instance)
    return process_instance


def reject_legacy_compensation_state(
    session: Session, process_instance: ProcessInstanceModel
) -> None:
    """Refuse state whose model has undo steps but no journal of what to undo."""
    if process_instance.workflow_state_json is None:
        return
    payload = json.loads(process_instance.workflow_state_json)
    if "m8f_compensation" in payload or not process_instance.bpmn_version_id:
        return
    version = session.scalar(
        select(ProcessModelBpmnVersionModel).where(
            ProcessModelBpmnVersionModel.id == process_instance.bpmn_version_id,
            ProcessModelBpmnVersionModel.m8f_tenant_id
            == process_instance.m8f_tenant_id,
        )
    )
    if version and "compensateEventDefinition" in version.bpmn_xml_file_contents:
        raise InvalidStateError(
            "Legacy compensation state has no completion journal; start a new instance"
        )


def _resolve_timestamp(timestamp: datetime | None) -> datetime:
    return timestamp or datetime.now(UTC)


def _raise_value_error(message: str) -> NoReturn:
    raise ValidationError(message)
