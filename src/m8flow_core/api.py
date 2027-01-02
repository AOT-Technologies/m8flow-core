#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Public library API for the platform/app layer.

This package is intended to be imported directly, not exposed over HTTP.

Stability: every name re-exported here is part of the public contract.
See ``docs/reference/api.md`` for the full reference, including per-command input
fields, return types, and the error classes each operation may raise.

Task completion requires the current owner. Reassignment requires administrator
permissions and is unavailable to the current owner. Conflicting claims raise
``InvalidStateError``.

Import BPMN collaborations with ``ImportBpmnProcessDefinitionCommand``,
select a participant when starting an instance, and poll modeled messages
with ``run_due_scheduler_jobs``. An explicit ``process_xml_digest`` identifies
an immutable collaboration deployment; omitting it uses the source SHA-256.

Exclusive event-based gateways support signal races with timers and modeled
collaboration messages. In a single-process definition, they also support
external messages delivered with ``CorrelateMessageCommand``.
The first event consumed wins; losing waits are retired.
An overdue timer does not take priority over a later signal consumed first.
Each gateway supports at most one timer catch branch.
Queued signals are consumed by ``run_signal_deliveries`` and timers and modeled
messages by ``run_due_scheduler_jobs``, within the caller's transaction.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import datetime
from typing import Any

from sqlalchemy.engine import Connection
from sqlalchemy.orm import Session

from m8flow_core.application import (
    CancelProcessInstanceCommand,
    ClaimTaskCommand,
    CompleteTaskCommand,
    CorrelateMessageCommand,
    CreateProcessInstanceCommand,
    ErrorProcessInstanceCommand,
    GetPendingTasksQuery,
    GetProcessInstanceCompensationsQuery,
    GetProcessInstanceEventsQuery,
    GetProcessInstanceMetadataQuery,
    GetProcessInstanceQuery,
    GetSignalPublicationQuery,
    GetTaskRetryAvailabilityQuery,
    ImportBpmnProcessDefinitionCommand,
    InitializeProcessInstanceFromDefinitionCommand,
    InitializeProcessInstanceWorkflowCommand,
    ListErrorProcessInstancesQuery,
    ListProcessInstancesQuery,
    ListSignalDeliveriesQuery,
    ListSuspendedProcessInstancesQuery,
    ListTerminatedProcessInstancesQuery,
    PublishSignalCommand,
    ReassignTaskCommand,
    RecordProcessInstanceEventCommand,
    ResumeProcessInstanceCommand,
    RetryFailedTaskCommand,
    RetryProcessInstanceCommand,
    RunSignalDeliveriesCommand,
    ScheduleProcessInstanceRetryCommand,
    SuspendProcessInstanceCommand,
    TakeOverTaskCommand,
    TaskRetryAttemptSummary,
    TaskRetryAvailability,
    TaskRetryUnavailableReason,
    TerminateProcessInstanceCommand,
    UnclaimTaskCommand,
    UpsertProcessInstanceMetadataCommand,
    execute_command,
    execute_query,
)
from m8flow_core.application.dispatcher import _session_scope
from m8flow_core.errors import (
    AmbiguousMessageCorrelationError,
    AuthorizationError,
    BpmnCoreError,
    CallActivityResolutionError,
    CompensationExecutionError,
    DataStoreConflictError,
    DataStoreExecutionError,
    DecisionResolutionError,
    DuplicateBusinessKeyError,
    InvalidStateError,
    MessageDeliveryConflictError,
    NonRetryableTaskError,
    NotFoundError,
    RetryInstanceStateError,
    ServiceTaskExecutionError,
    StartConditionNotMetError,
    TaskRetryLimitExceededError,
    UnknownTaskRunError,
    ValidationError,
)
from m8flow_core.models.compensation import CompensationStatus
from m8flow_core.models.messages import MessageDeliveryReceiptModel
from m8flow_core.models.process_instance import (
    ProcessInstanceModel,
    ProcessInstanceStatus,
)
from m8flow_core.models.process_instance_event import (
    ProcessInstanceEventCategory,
    ProcessLifecycleEventType,
    TaskEventType,
)
from m8flow_core.models.signals import SignalDeliveryModel, SignalPublicationModel
from m8flow_core.services import conditional_starts as _conditional_starts
from m8flow_core.services import task_search_api as task_variable_search
from m8flow_core.services.authorization import (
    MESSAGE_CORRELATE_COMMAND,
    PROCESS_CANCEL_COMMAND,
    PROCESS_DEFINITION_IMPORT_COMMAND,
    PROCESS_RESUME_COMMAND,
    PROCESS_RETRY_COMMAND,
    PROCESS_START_COMMAND,
    PROCESS_SUSPEND_COMMAND,
    PROCESS_TERMINATE_COMMAND,
    SIGNAL_PUBLISH_COMMAND,
    TASK_CLAIM_COMMAND,
    TASK_COMPLETE_COMMAND,
    TASK_CROSS_GROUP_COMMAND,
    TASK_OVERRIDE_COMMAND,
    TASK_REASSIGN_COMMAND,
    TASK_RETRY_COMMAND,
    TASK_UNCLAIM_COMMAND,
    AuthorizationDecision,
    AuthorizationPolicy,
    AuthorizationPolicyFactory,
    AuthorizationRequest,
    DatabaseAuthorizationPolicy,
    authorization_policy_scope,
    set_default_authorization_policy_factory,
)
from m8flow_core.services.call_activities import (
    CallActivityContext,
    CallActivityDefinition,
    CallActivityResolver,
)
from m8flow_core.services.compensation_journal import get_process_instance_compensations
from m8flow_core.services.compensation_parser import validate_compensation_bpmn
from m8flow_core.services.conditional_starts import FactWriteResult
from m8flow_core.services.connector_proxy_service_tasks import (
    ConnectorProxyServiceTaskConnector,
    build_connector_proxy_service_task_connectors,
    build_connector_proxy_service_task_registry,
    fetch_connector_proxy_command_definitions,
)
from m8flow_core.services.data_stores import (
    DataStoreContext,
    DataStoreProvider,
    DataStoreProviderFactory,
    DataStoreSnapshot,
    data_store_provider_scope,
    set_default_data_store_provider_factory,
    validate_data_store_bpmn,
)
from m8flow_core.services.decision_sources import (
    DecisionResolutionContext,
    DecisionSource,
    DecisionSourceResolver,
    called_decision_ids,
    decision_source_resolver_scope,
    set_default_decision_source_resolver,
)
from m8flow_core.services.lane_assignment import resolve_lane_assignment_id
from m8flow_core.services.manual_task_retries import (
    DEFAULT_MANUAL_RETRIES,
    manual_retry_limit_for_task,
    validate_manual_retry_bpmn,
)
from m8flow_core.services.message_model import validate_message_bpmn
from m8flow_core.services.process_instance_cancellation import cancel_process_instance
from m8flow_core.services.process_instance_reactivation import (
    resume_process_instance,
    retry_process_instance,
)
from m8flow_core.services.process_instance_termination import terminate_process_instance
from m8flow_core.services.process_instances import (
    create_process_instance,
    error_process_instance,
    get_process_instance,
    get_process_instance_events,
    get_process_instance_metadata,
    list_error_process_instances,
    list_process_instances,
    list_suspended_process_instances,
    list_terminated_process_instances,
    normalize_business_key,
    record_process_instance_event,
    schedule_process_instance_retry,
    suspend_process_instance,
    upsert_process_instance_metadata,
)
from m8flow_core.services.scheduler_runtime import (
    run_due_scheduler_jobs as _run_due_scheduler_jobs,
)
from m8flow_core.services.service_tasks import (
    ServiceTaskCommandDefinition,
    ServiceTaskConnector,
    ServiceTaskContext,
    ServiceTaskParameterDefinition,
    ServiceTaskRegistry,
    ServiceTaskRegistryFactory,
    ServiceTaskRequest,
    ServiceTaskResult,
    build_service_task_operation_id,
    service_task_registry_scope,
    set_default_service_task_registry_factory,
    split_service_task_operation_id,
)
from m8flow_core.services.signal_registry import (
    reconcile_signal_start_definitions as _reconcile_signal_start_definitions,
)
from m8flow_core.services.signal_runtime import (
    signal_start_requires_event as signal_start_requires_event,
)
from m8flow_core.services.signals import (
    get_signal_publication as _get_signal_publication,
)
from m8flow_core.services.signals import (
    list_signal_deliveries as _list_signal_deliveries,
)
from m8flow_core.services.signals import (
    publish_signal as _publish_signal,
)
from m8flow_core.services.signals import (
    run_signal_deliveries as _run_signal_deliveries,
)
from m8flow_core.services.task_retries import retry_failed_task as _retry_failed_task
from m8flow_core.services.tasks import (
    assign_pending_tasks_for_user,
    claim_task,
    complete_task,
    get_pending_tasks,
    reassign_task,
    take_over_task,
    unclaim_task,
)
from m8flow_core.services.tenant_users import verified_tenant_members_scope
from m8flow_core.services.workflow_runtime import (
    CONDITIONAL_START_ONLY_MESSAGE,
    advance_process_instance_workflow,
)


def publish_signal(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    signal_name: str,
    user_id: int,
    occurrence_id: str,
    payload: Any = None,
    published_at: datetime | None = None,
) -> SignalPublicationModel:
    with _session_scope(session_or_connection) as session:
        return _publish_signal(
            session,
            tenant_id=tenant_id,
            signal_name=signal_name,
            user_id=user_id,
            occurrence_id=occurrence_id,
            payload=payload,
            published_at=published_at,
        )


def run_signal_deliveries(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    limit: int = 100,
    now: datetime | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
) -> list[SignalDeliveryModel]:
    with _session_scope(session_or_connection) as session:
        return _run_signal_deliveries(
            session,
            tenant_id=tenant_id,
            limit=limit,
            now=now,
            call_activity_resolver=call_activity_resolver,
        )


def reconcile_signal_start_definitions(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    process_model_identifier: str,
    definition_ids: Collection[int],
    now: datetime | None = None,
) -> None:
    with _session_scope(session_or_connection) as session:
        _reconcile_signal_start_definitions(
            session,
            tenant_id=tenant_id,
            process_model_identifier=process_model_identifier,
            definition_ids=definition_ids,
            now=now,
        )


def get_signal_publication(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    occurrence_id: str,
) -> SignalPublicationModel:
    with _session_scope(session_or_connection) as session:
        return _get_signal_publication(
            session,
            tenant_id=tenant_id,
            occurrence_id=occurrence_id,
        )


def list_signal_deliveries(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    occurrence_id: str,
) -> list[SignalDeliveryModel]:
    with _session_scope(session_or_connection) as session:
        return _list_signal_deliveries(
            session,
            tenant_id=tenant_id,
            occurrence_id=occurrence_id,
        )


def retry_failed_task(
    session_or_connection: Session | Connection,
    *,
    tenant_id: str,
    process_instance_id: int,
    task_run_id: str,
    user_id: int,
    retried_at: datetime | None = None,
    request_metadata: dict[str, Any] | None = None,
    commit_attempt: bool = False,
) -> ProcessInstanceModel:
    with _session_scope(session_or_connection) as session:
        return _retry_failed_task(
            session,
            tenant_id=tenant_id,
            process_instance_id=process_instance_id,
            task_run_id=task_run_id,
            user_id=user_id,
            retried_at=retried_at,
            request_metadata=request_metadata,
            commit_attempt=commit_attempt,
        )


def run_due_scheduler_jobs(
    session_or_connection: Session | Connection,
    *,
    now: datetime | None = None,
    limit: int = 100,
    worker_id: str = "inline",
    tenant_id: str | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
) -> int:
    with _session_scope(session_or_connection) as session:
        return _run_due_scheduler_jobs(
            session,
            now=now,
            limit=limit,
            worker_id=worker_id,
            tenant_id=tenant_id,
            call_activity_resolver=call_activity_resolver,
        )


def _in_session(function: Any) -> Any:
    """Wrap a session-first service so it also accepts a connection."""

    def call(session_or_connection: Session | Connection, **kwargs: Any) -> Any:
        with _session_scope(session_or_connection) as session:
            return function(session, **kwargs)

    call.__name__ = function.__name__
    call.__doc__ = function.__doc__
    return call


write_process_model_facts = _in_session(_conditional_starts.write_process_model_facts)
reconcile_conditional_starts = _in_session(
    _conditional_starts.reconcile_conditional_starts
)
list_process_model_facts = _in_session(_conditional_starts.list_process_model_facts)
list_process_model_fact_log = _in_session(
    _conditional_starts.list_process_model_fact_log
)
list_conditional_starts = _in_session(_conditional_starts.list_conditional_starts)
list_fact_sources = _in_session(_conditional_starts.list_fact_sources)
save_fact_source = _in_session(_conditional_starts.save_fact_source)
delete_fact_source = _in_session(_conditional_starts.delete_fact_source)
prune_process_model_fact_log = _in_session(
    _conditional_starts.prune_process_model_fact_log
)


__all__ = [
    "task_variable_search",
    "DataStoreConflictError",
    "DataStoreExecutionError",
    "DEFAULT_MANUAL_RETRIES",
    "DataStoreContext",
    "DataStoreSnapshot",
    "DataStoreProvider",
    "DataStoreProviderFactory",
    "data_store_provider_scope",
    "set_default_data_store_provider_factory",
    "validate_data_store_bpmn",
    "write_process_model_facts",
    "reconcile_conditional_starts",
    "list_process_model_facts",
    "list_process_model_fact_log",
    "list_conditional_starts",
    "list_fact_sources",
    "save_fact_source",
    "delete_fact_source",
    "prune_process_model_fact_log",
    "FactWriteResult",
    "CONDITIONAL_START_ONLY_MESSAGE",
    "CorrelateMessageCommand",
    "MessageDeliveryReceiptModel",
    "AmbiguousMessageCorrelationError",
    "DuplicateBusinessKeyError",
    "MessageDeliveryConflictError",
    "MESSAGE_CORRELATE_COMMAND",
    "validate_message_bpmn",
    "manual_retry_limit_for_task",
    "validate_manual_retry_bpmn",
    "PublishSignalCommand",
    "RunSignalDeliveriesCommand",
    "GetSignalPublicationQuery",
    "ListSignalDeliveriesQuery",
    "SIGNAL_PUBLISH_COMMAND",
    "publish_signal",
    "run_signal_deliveries",
    "reconcile_signal_start_definitions",
    "signal_start_requires_event",
    "get_signal_publication",
    "list_signal_deliveries",
    "AuthorizationError",
    "AuthorizationDecision",
    "AuthorizationPolicy",
    "AuthorizationPolicyFactory",
    "AuthorizationRequest",
    "BpmnCoreError",
    "CallActivityContext",
    "CallActivityDefinition",
    "CallActivityResolutionError",
    "CallActivityResolver",
    "DecisionResolutionContext",
    "DecisionResolutionError",
    "DecisionSource",
    "DecisionSourceResolver",
    "called_decision_ids",
    "decision_source_resolver_scope",
    "set_default_decision_source_resolver",
    "CompensationExecutionError",
    "CompensationStatus",
    "get_process_instance_compensations",
    "validate_compensation_bpmn",
    "ClaimTaskCommand",
    "GetTaskRetryAvailabilityQuery",
    "TaskRetryAvailability",
    "TaskRetryAttemptSummary",
    "TaskRetryUnavailableReason",
    "CompleteTaskCommand",
    "ReassignTaskCommand",
    "TakeOverTaskCommand",
    "UnclaimTaskCommand",
    "ConnectorProxyServiceTaskConnector",
    "CreateProcessInstanceCommand",
    "DatabaseAuthorizationPolicy",
    "ErrorProcessInstanceCommand",
    "GetPendingTasksQuery",
    "GetProcessInstanceCompensationsQuery",
    "GetProcessInstanceEventsQuery",
    "GetProcessInstanceMetadataQuery",
    "GetProcessInstanceQuery",
    "ImportBpmnProcessDefinitionCommand",
    "InitializeProcessInstanceFromDefinitionCommand",
    "InitializeProcessInstanceWorkflowCommand",
    "InvalidStateError",
    "ListErrorProcessInstancesQuery",
    "ListProcessInstancesQuery",
    "ListSuspendedProcessInstancesQuery",
    "ListTerminatedProcessInstancesQuery",
    "NotFoundError",
    "NonRetryableTaskError",
    "RetryInstanceStateError",
    "TaskRetryLimitExceededError",
    "UnknownTaskRunError",
    "PROCESS_DEFINITION_IMPORT_COMMAND",
    "PROCESS_RESUME_COMMAND",
    "PROCESS_RETRY_COMMAND",
    "PROCESS_START_COMMAND",
    "PROCESS_SUSPEND_COMMAND",
    "PROCESS_TERMINATE_COMMAND",
    "PROCESS_CANCEL_COMMAND",
    "ProcessInstanceEventCategory",
    "ProcessLifecycleEventType",
    "ProcessInstanceStatus",
    "RecordProcessInstanceEventCommand",
    "ResumeProcessInstanceCommand",
    "RetryProcessInstanceCommand",
    "RetryFailedTaskCommand",
    "ScheduleProcessInstanceRetryCommand",
    "ServiceTaskCommandDefinition",
    "ServiceTaskConnector",
    "ServiceTaskContext",
    "ServiceTaskExecutionError",
    "ServiceTaskParameterDefinition",
    "ServiceTaskRegistry",
    "ServiceTaskRegistryFactory",
    "ServiceTaskRequest",
    "ServiceTaskResult",
    "StartConditionNotMetError",
    "SuspendProcessInstanceCommand",
    "TASK_CLAIM_COMMAND",
    "TASK_COMPLETE_COMMAND",
    "TASK_CROSS_GROUP_COMMAND",
    "TASK_OVERRIDE_COMMAND",
    "TASK_REASSIGN_COMMAND",
    "TASK_UNCLAIM_COMMAND",
    "TASK_RETRY_COMMAND",
    "TaskEventType",
    "TerminateProcessInstanceCommand",
    "CancelProcessInstanceCommand",
    "UpsertProcessInstanceMetadataCommand",
    "ValidationError",
    "advance_process_instance_workflow",
    "assign_pending_tasks_for_user",
    "authorization_policy_scope",
    "build_connector_proxy_service_task_connectors",
    "build_connector_proxy_service_task_registry",
    "build_service_task_operation_id",
    "claim_task",
    "unclaim_task",
    "reassign_task",
    "take_over_task",
    "verified_tenant_members_scope",
    "complete_task",
    "create_process_instance",
    "normalize_business_key",
    "error_process_instance",
    "execute_command",
    "execute_query",
    "fetch_connector_proxy_command_definitions",
    "get_pending_tasks",
    "get_process_instance",
    "get_process_instance_events",
    "get_process_instance_metadata",
    "list_error_process_instances",
    "list_process_instances",
    "list_suspended_process_instances",
    "list_terminated_process_instances",
    "record_process_instance_event",
    "resolve_lane_assignment_id",
    "run_due_scheduler_jobs",
    "resume_process_instance",
    "retry_process_instance",
    "retry_failed_task",
    "schedule_process_instance_retry",
    "service_task_registry_scope",
    "set_default_authorization_policy_factory",
    "set_default_service_task_registry_factory",
    "split_service_task_operation_id",
    "suspend_process_instance",
    "terminate_process_instance",
    "cancel_process_instance",
    "upsert_process_instance_metadata",
]
