#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy.engine import Connection
from sqlalchemy.orm import Session

from m8flow_core.application.commands import (
    CancelProcessInstanceCommand,
    ClaimTaskCommand,
    CompleteTaskCommand,
    CorrelateMessageCommand,
    CreateProcessInstanceCommand,
    ErrorProcessInstanceCommand,
    ImportBpmnProcessDefinitionCommand,
    InitializeProcessInstanceFromDefinitionCommand,
    InitializeProcessInstanceWorkflowCommand,
    PublishSignalCommand,
    ReassignTaskCommand,
    ReconcileTaskOwnerCommand,
    RecordProcessInstanceEventCommand,
    ResumeProcessInstanceCommand,
    RetryFailedTaskCommand,
    RetryProcessInstanceCommand,
    RunSignalDeliveriesCommand,
    ScheduleProcessInstanceRetryCommand,
    SuspendProcessInstanceCommand,
    TakeOverTaskCommand,
    TerminateProcessInstanceCommand,
    UnclaimTaskCommand,
    UpsertProcessInstanceMetadataCommand,
)
from m8flow_core.application.queries import (
    GetPendingTasksQuery,
    GetProcessInstanceCompensationsQuery,
    GetProcessInstanceEventsQuery,
    GetProcessInstanceMetadataQuery,
    GetProcessInstanceQuery,
    GetSignalPublicationQuery,
    GetTaskRetryAvailabilityQuery,
    ListErrorProcessInstancesQuery,
    ListProcessInstancesQuery,
    ListSignalDeliveriesQuery,
    ListSuspendedProcessInstancesQuery,
    ListTerminatedProcessInstancesQuery,
)
from m8flow_core.services.compensation_journal import get_process_instance_compensations
from m8flow_core.services.messages import correlate_message
from m8flow_core.services.process_definitions import (
    import_bpmn_process_definition,
)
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
    record_process_instance_event,
    schedule_process_instance_retry,
    suspend_process_instance,
    upsert_process_instance_metadata,
)
from m8flow_core.services.signals import (
    get_signal_publication,
    list_signal_deliveries,
    publish_signal,
    run_signal_deliveries,
)
from m8flow_core.services.task_retries import (
    can_retry_failed_task,
    retry_failed_task,
)
from m8flow_core.services.tasks import (
    claim_task,
    complete_task,
    get_pending_tasks,
    reassign_task,
    reconcile_task_owner,
    take_over_task,
    unclaim_task,
)
from m8flow_core.services.workflow_runtime import (
    initialize_process_instance_from_definition,
    initialize_process_instance_workflow,
)


@contextmanager
def _session_scope(
    session_or_connection: Session | Connection,
) -> Iterator[Session]:
    if isinstance(session_or_connection, Session):
        yield session_or_connection
        return

    session = Session(
        bind=session_or_connection,
        autoflush=False,
        expire_on_commit=False,
    )
    try:
        yield session
    finally:
        session.close()


def execute_command(
    session_or_connection: Session | Connection,
    command: object,
) -> object:
    with _session_scope(session_or_connection) as session:
        if isinstance(command, CorrelateMessageCommand):
            return correlate_message(session, command)
        if isinstance(command, PublishSignalCommand):
            return publish_signal(
                session,
                tenant_id=command.tenant_id,
                signal_name=command.signal_name,
                user_id=command.user_id,
                occurrence_id=command.occurrence_id,
                payload=command.payload,
                published_at=command.published_at,
            )
        if isinstance(command, RunSignalDeliveriesCommand):
            return run_signal_deliveries(
                session,
                tenant_id=command.tenant_id,
                limit=command.limit,
                now=command.now,
                call_activity_resolver=command.call_activity_resolver,
            )
        if isinstance(command, ClaimTaskCommand):
            return claim_task(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                user_id=command.user_id,
            )
        if isinstance(command, UnclaimTaskCommand):
            return unclaim_task(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                user_id=command.user_id,
            )
        if isinstance(command, ReconcileTaskOwnerCommand):
            return reconcile_task_owner(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                expected_owner_id=command.expected_owner_id,
                expected_claimed_at=command.expected_claimed_at,
                reason=command.reason,
            )
        if isinstance(command, ReassignTaskCommand):
            return reassign_task(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                user_id=command.user_id,
                assignee_id=command.assignee_id,
                comment=command.comment,
            )
        if isinstance(command, TakeOverTaskCommand):
            return take_over_task(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                user_id=command.user_id,
            )
        if isinstance(command, CompleteTaskCommand):
            return complete_task(
                session,
                tenant_id=command.tenant_id,
                work_item_id=command.work_item_id,
                user_id=command.user_id,
                completed_at=command.completed_at,
                task_payload=command.task_payload,
            )
        if isinstance(command, RecordProcessInstanceEventCommand):
            return record_process_instance_event(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                event_type=command.event_type,
                task_guid=command.task_guid,
                user_id=command.user_id,
                occurred_at=command.occurred_at,
            )
        if isinstance(command, CreateProcessInstanceCommand):
            return create_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_model_identifier=command.process_model_identifier,
                process_model_display_name=command.process_model_display_name,
                process_initiator_id=command.process_initiator_id,
                bpmn_process_definition_id=command.bpmn_process_definition_id,
                bpmn_process_id=command.bpmn_process_id,
                summary=command.summary,
                process_version=command.process_version,
                created_at=command.created_at,
                updated_at=command.updated_at,
            )
        if isinstance(command, ImportBpmnProcessDefinitionCommand):
            return import_bpmn_process_definition(
                session,
                tenant_id=command.tenant_id,
                bpmn_identifier=command.bpmn_identifier,
                source_bpmn_xml=command.source_bpmn_xml,
                source_dmn_xml=command.source_dmn_xml,
                bpmn_name=command.bpmn_name,
                properties_json=command.properties_json,
                bpmn_version_control_type=command.bpmn_version_control_type,
                bpmn_version_control_identifier=(
                    command.bpmn_version_control_identifier
                ),
                process_xml_digest=command.process_xml_digest,
                user_id=command.user_id,
                created_at=command.created_at,
                updated_at=command.updated_at,
                activate_signal_starts=command.activate_signal_starts,
            )
        if isinstance(command, InitializeProcessInstanceFromDefinitionCommand):
            return initialize_process_instance_from_definition(
                session,
                tenant_id=command.tenant_id,
                bpmn_process_definition_id=command.bpmn_process_definition_id,
                process_initiator_id=command.process_initiator_id,
                submission_metadata=command.submission_metadata,
                summary=command.summary,
                process_version=command.process_version,
                started_at=command.started_at,
                call_activity_resolver=command.call_activity_resolver,
                collaboration_correlation_key=command.collaboration_correlation_key,
                bpmn_process_id=command.bpmn_process_id,
            )
        if isinstance(command, InitializeProcessInstanceWorkflowCommand):
            return initialize_process_instance_workflow(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                bpmn_xml=command.bpmn_xml,
                dmn_xml=command.dmn_xml,
                bpmn_process_id=command.bpmn_process_id,
                started_at=command.started_at,
                call_activity_resolver=command.call_activity_resolver,
            )
        if isinstance(command, UpsertProcessInstanceMetadataCommand):
            return upsert_process_instance_metadata(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                key=command.key,
                value=command.value,
                updated_at=command.updated_at,
                created_at=command.created_at,
            )
        if isinstance(command, SuspendProcessInstanceCommand):
            return suspend_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                suspended_at=command.suspended_at,
            )
        if isinstance(command, ErrorProcessInstanceCommand):
            return error_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                errored_at=command.errored_at,
            )
        if isinstance(command, ResumeProcessInstanceCommand):
            return resume_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                resumed_at=command.resumed_at,
            )
        if isinstance(command, RetryProcessInstanceCommand):
            return retry_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                retried_at=command.retried_at,
                compensation_only=command.compensation_only,
            )
        if isinstance(command, RetryFailedTaskCommand):
            return retry_failed_task(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                task_run_id=command.task_run_id,
                user_id=command.user_id,
                retried_at=command.retried_at,
                request_metadata=command.request_metadata,
            )
        if isinstance(command, ScheduleProcessInstanceRetryCommand):
            return schedule_process_instance_retry(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                retry_at=command.retry_at,
                scheduled_at=command.scheduled_at,
            )
        if isinstance(command, TerminateProcessInstanceCommand):
            return terminate_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                terminated_at=command.terminated_at,
            )
        if isinstance(command, CancelProcessInstanceCommand):
            return cancel_process_instance(
                session,
                tenant_id=command.tenant_id,
                process_instance_id=command.process_instance_id,
                user_id=command.user_id,
                cancelled_at=command.cancelled_at,
            )
        raise TypeError(f"Unsupported command type: {type(command)!r}")


def execute_query(
    session_or_connection: Session | Connection,
    query: object,
) -> object:
    with _session_scope(session_or_connection) as session:
        if isinstance(query, GetTaskRetryAvailabilityQuery):
            return can_retry_failed_task(
                session,
                tenant_id=query.tenant_id,
                process_instance_id=query.process_instance_id,
                task_run_id=query.task_run_id,
                user_id=query.user_id,
            )
        if isinstance(query, GetProcessInstanceCompensationsQuery):
            return get_process_instance_compensations(
                session,
                tenant_id=query.tenant_id,
                process_instance_id=query.process_instance_id,
            )
        if isinstance(query, GetSignalPublicationQuery):
            return get_signal_publication(
                session,
                tenant_id=query.tenant_id,
                occurrence_id=query.occurrence_id,
            )
        if isinstance(query, ListSignalDeliveriesQuery):
            return list_signal_deliveries(
                session,
                tenant_id=query.tenant_id,
                occurrence_id=query.occurrence_id,
            )
        if isinstance(query, GetPendingTasksQuery):
            return get_pending_tasks(
                session,
                tenant_id=query.tenant_id,
                user_id=query.user_id,
            )
        if isinstance(query, GetProcessInstanceEventsQuery):
            return get_process_instance_events(
                session,
                tenant_id=query.tenant_id,
                process_instance_id=query.process_instance_id,
            )
        if isinstance(query, GetProcessInstanceMetadataQuery):
            return get_process_instance_metadata(
                session,
                tenant_id=query.tenant_id,
                process_instance_id=query.process_instance_id,
            )
        if isinstance(query, GetProcessInstanceQuery):
            return get_process_instance(
                session,
                tenant_id=query.tenant_id,
                process_instance_id=query.process_instance_id,
            )
        if isinstance(query, ListErrorProcessInstancesQuery):
            return list_error_process_instances(session, tenant_id=query.tenant_id)
        if isinstance(query, ListProcessInstancesQuery):
            return list_process_instances(
                session,
                tenant_id=query.tenant_id,
                status=query.status,
            )
        if isinstance(query, ListSuspendedProcessInstancesQuery):
            return list_suspended_process_instances(session, tenant_id=query.tenant_id)
        if isinstance(query, ListTerminatedProcessInstancesQuery):
            return list_terminated_process_instances(session, tenant_id=query.tenant_id)
        raise TypeError(f"Unsupported query type: {type(query)!r}")
