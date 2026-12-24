#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from hashlib import sha256

import pytest

from m8flow_core import api


@pytest.mark.parametrize("tenant_id", [None, "Tenant-A"])
def test_lane_assignment_resolver_hashes_whole_group_name(
    tenant_id: str | None,
) -> None:
    lane = " Approvers, Finance "
    normalized_name = "approvers, finance"
    hash_input = (
        f"{tenant_id.lower()}:{normalized_name}" if tenant_id else normalized_name
    )
    expected = (int(sha256(hash_input.encode()).hexdigest()[:8], 16) & 0x7FFFFFFF) or 1

    assert api.resolve_lane_assignment_id(lane, tenant_id) == expected
    assert api.resolve_lane_assignment_id(lane, tenant_id) != (
        api.resolve_lane_assignment_id("Approvers", tenant_id)
    )


# Snapshot of the public surface. Any change here is a deliberate
# contract change and should be paired with an entry in ``docs/reference/api.md``.
EXPECTED_PUBLIC_API = frozenset(
    {
        "task_variable_search",
        "DataStoreContext",
        "DataStoreSnapshot",
        "DataStoreProvider",
        "DataStoreProviderFactory",
        "DataStoreConflictError",
        "DataStoreExecutionError",
        "DEFAULT_MANUAL_RETRIES",
        "data_store_provider_scope",
        "set_default_data_store_provider_factory",
        "validate_data_store_bpmn",
        "CorrelateMessageCommand",
        "MessageDeliveryReceiptModel",
        "AmbiguousMessageCorrelationError",
        "MessageDeliveryConflictError",
        "MESSAGE_CORRELATE_COMMAND",
        "validate_message_bpmn",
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
        # Errors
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
        "CompensationExecutionError",
        "CompensationStatus",
        "GetProcessInstanceCompensationsQuery",
        "get_process_instance_compensations",
        "validate_compensation_bpmn",
        "InvalidStateError",
        "NotFoundError",
        "NonRetryableTaskError",
        "RetryInstanceStateError",
        "TaskRetryLimitExceededError",
        "UnknownTaskRunError",
        "ServiceTaskExecutionError",
        "ValidationError",
        # Commands
        "ClaimTaskCommand",
        "CompleteTaskCommand",
        "ReassignTaskCommand",
        "TakeOverTaskCommand",
        "UnclaimTaskCommand",
        "ConnectorProxyServiceTaskConnector",
        "CreateProcessInstanceCommand",
        "DatabaseAuthorizationPolicy",
        "ErrorProcessInstanceCommand",
        "ImportBpmnProcessDefinitionCommand",
        "InitializeProcessInstanceFromDefinitionCommand",
        "InitializeProcessInstanceWorkflowCommand",
        "PROCESS_DEFINITION_IMPORT_COMMAND",
        "PROCESS_RESUME_COMMAND",
        "PROCESS_RETRY_COMMAND",
        "PROCESS_START_COMMAND",
        "PROCESS_SUSPEND_COMMAND",
        "PROCESS_TERMINATE_COMMAND",
        "PROCESS_CANCEL_COMMAND",
        "RecordProcessInstanceEventCommand",
        "ResumeProcessInstanceCommand",
        "RetryProcessInstanceCommand",
        "RetryFailedTaskCommand",
        "ScheduleProcessInstanceRetryCommand",
        "SuspendProcessInstanceCommand",
        "TASK_CLAIM_COMMAND",
        "TASK_COMPLETE_COMMAND",
        "TASK_CROSS_GROUP_COMMAND",
        "TASK_OVERRIDE_COMMAND",
        "TASK_REASSIGN_COMMAND",
        "TASK_UNCLAIM_COMMAND",
        "TASK_RETRY_COMMAND",
        "TerminateProcessInstanceCommand",
        "CancelProcessInstanceCommand",
        "UpsertProcessInstanceMetadataCommand",
        # Queries
        "GetTaskRetryAvailabilityQuery",
        "TaskRetryAvailability",
        "TaskRetryAttemptSummary",
        "TaskRetryUnavailableReason",
        "GetPendingTasksQuery",
        "GetProcessInstanceEventsQuery",
        "GetProcessInstanceMetadataQuery",
        "GetProcessInstanceQuery",
        "ListErrorProcessInstancesQuery",
        "ListProcessInstancesQuery",
        "ListSuspendedProcessInstancesQuery",
        "ListTerminatedProcessInstancesQuery",
        # Enums
        "ProcessInstanceEventCategory",
        "ProcessLifecycleEventType",
        "ProcessInstanceStatus",
        "ServiceTaskCommandDefinition",
        "ServiceTaskConnector",
        "ServiceTaskContext",
        "ServiceTaskParameterDefinition",
        "ServiceTaskRegistry",
        "ServiceTaskRegistryFactory",
        "ServiceTaskRequest",
        "ServiceTaskResult",
        "StartConditionNotMetError",
        "TaskEventType",
        # Dispatchers
        "authorization_policy_scope",
        "build_connector_proxy_service_task_connectors",
        "build_connector_proxy_service_task_registry",
        "build_service_task_operation_id",
        "execute_command",
        "execute_query",
        "fetch_connector_proxy_command_definitions",
        # Service functions
        "advance_process_instance_workflow",
        "assign_pending_tasks_for_user",
        "claim_task",
        "reassign_task",
        "take_over_task",
        "unclaim_task",
        "verified_tenant_members_scope",
        "complete_task",
        "create_process_instance",
        "error_process_instance",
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
        "manual_retry_limit_for_task",
        "validate_manual_retry_bpmn",
        "schedule_process_instance_retry",
        "service_task_registry_scope",
        "set_default_authorization_policy_factory",
        "set_default_service_task_registry_factory",
        "split_service_task_operation_id",
        "suspend_process_instance",
        "terminate_process_instance",
        "cancel_process_instance",
        "upsert_process_instance_metadata",
        "CONDITIONAL_START_ONLY_MESSAGE",
        "FactWriteResult",
        "delete_fact_source",
        "list_conditional_starts",
        "list_fact_sources",
        "list_process_model_fact_log",
        "list_process_model_facts",
        "prune_process_model_fact_log",
        "reconcile_conditional_starts",
        "save_fact_source",
        "write_process_model_facts",
    }
)


def test_public_api_surface_is_frozen() -> None:
    assert frozenset(api.__all__) == EXPECTED_PUBLIC_API
    for name in EXPECTED_PUBLIC_API:
        assert hasattr(api, name), f"Missing public name: {name}"


def test_collaboration_starts_use_the_public_definition_command() -> None:
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id="orders",
        bpmn_process_definition_id=1,
        process_initiator_id=2,
        bpmn_process_id="Fulfilment",
        collaboration_correlation_key="order-123",
    )
    assert command.bpmn_process_id == "Fulfilment"
    assert command.collaboration_correlation_key == "order-123"


def test_public_api_re_exports_task_services() -> None:
    assert callable(api.get_pending_tasks)
    assert callable(api.assign_pending_tasks_for_user)
    assert callable(api.claim_task)
    assert callable(api.complete_task)
    assert callable(api.ConnectorProxyServiceTaskConnector)
    assert callable(api.DatabaseAuthorizationPolicy)
    assert api.ServiceTaskConnector is not None
    assert callable(api.ServiceTaskRegistry)
    assert callable(api.ServiceTaskCommandDefinition)
    assert callable(api.ServiceTaskContext)
    assert callable(api.ServiceTaskParameterDefinition)
    assert callable(api.ServiceTaskRequest)
    assert callable(api.ServiceTaskResult)
    assert api.ServiceTaskRegistryFactory is not None
    assert callable(api.build_connector_proxy_service_task_connectors)
    assert callable(api.build_connector_proxy_service_task_registry)
    assert callable(api.build_service_task_operation_id)
    assert callable(api.split_service_task_operation_id)
    assert callable(api.fetch_connector_proxy_command_definitions)
    assert callable(api.service_task_registry_scope)
    assert callable(api.set_default_service_task_registry_factory)
    assert callable(api.authorization_policy_scope)
    assert callable(api.set_default_authorization_policy_factory)
    assert callable(api.error_process_instance)
    assert callable(api.list_error_process_instances)
    assert callable(api.list_suspended_process_instances)
    assert callable(api.list_terminated_process_instances)
    assert callable(api.retry_process_instance)
    assert callable(api.manual_retry_limit_for_task)
    assert callable(api.run_due_scheduler_jobs)
    assert callable(api.schedule_process_instance_retry)
    assert callable(api.execute_command)
    assert callable(api.execute_query)
    assert callable(api.create_process_instance)
    assert callable(api.ClaimTaskCommand)
    assert callable(api.CompleteTaskCommand)
    assert callable(api.CreateProcessInstanceCommand)
    assert callable(api.ErrorProcessInstanceCommand)
    assert callable(api.ImportBpmnProcessDefinitionCommand)
    assert callable(api.InitializeProcessInstanceFromDefinitionCommand)
    assert callable(api.InitializeProcessInstanceWorkflowCommand)
    assert callable(api.SuspendProcessInstanceCommand)
    assert callable(api.ResumeProcessInstanceCommand)
    assert callable(api.RetryProcessInstanceCommand)
    assert callable(api.ScheduleProcessInstanceRetryCommand)
    assert callable(api.TerminateProcessInstanceCommand)
    assert callable(api.CancelProcessInstanceCommand)
    assert callable(api.RecordProcessInstanceEventCommand)
    assert callable(api.GetPendingTasksQuery)
    assert callable(api.GetProcessInstanceQuery)
    assert callable(api.GetProcessInstanceEventsQuery)
    assert callable(api.GetProcessInstanceMetadataQuery)
    assert callable(api.ListErrorProcessInstancesQuery)
    assert callable(api.ListSuspendedProcessInstancesQuery)
    assert callable(api.ListTerminatedProcessInstancesQuery)
    assert callable(api.ListProcessInstancesQuery)
    assert api.PROCESS_DEFINITION_IMPORT_COMMAND == "process_definition.import"
    assert api.PROCESS_SUSPEND_COMMAND == "process.suspend"
    assert api.PROCESS_RESUME_COMMAND == "process.resume"
    assert api.PROCESS_RETRY_COMMAND == "process.retry"
    assert api.PROCESS_TERMINATE_COMMAND == "process.terminate"
    assert api.PROCESS_CANCEL_COMMAND == "process.cancel"
    assert api.PROCESS_START_COMMAND == "process.start"
    assert api.TASK_CLAIM_COMMAND == "task.claim"
    assert api.TASK_COMPLETE_COMMAND == "task.complete"


def test_error_hierarchy_preserves_builtin_compatibility() -> None:
    # Each domain error also subclasses the matching builtin so callers
    # can catch either the domain class or the builtin.
    assert issubclass(api.ValidationError, api.BpmnCoreError)
    assert issubclass(api.ValidationError, ValueError)
    assert issubclass(api.InvalidStateError, api.ValidationError)
    assert issubclass(api.AuthorizationError, api.BpmnCoreError)
    assert issubclass(api.AuthorizationError, PermissionError)
    assert issubclass(api.NotFoundError, api.BpmnCoreError)
    assert issubclass(api.NotFoundError, LookupError)
    assert issubclass(api.ServiceTaskExecutionError, api.BpmnCoreError)
    assert issubclass(api.ServiceTaskExecutionError, RuntimeError)


@pytest.mark.parametrize(
    "fixture", ["invoice_approval_poc.bpmn", "order-fulfilment-collaboration.bpmn"]
)
def test_public_import_supports_distinct_deployment_identities(session, fixture):
    from hashlib import sha256
    from pathlib import Path

    from m8flow_core.models.tenant import M8flowTenantModel
    from m8flow_core.models.user import UserModel
    from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

    tenant_id = "deployment-contract"
    user = UserModel(
        username="importer",
        service="test",
        service_id="importer",
        realm_identifier=tenant_id,
    )
    session.add_all(
        [M8flowTenantModel(id=tenant_id, slug=tenant_id, name=tenant_id), user]
    )
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant_id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    source = (Path(__file__).parent / "fixtures" / fixture).read_bytes()

    def import_definition(digest=None):
        return api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id,
                "model",
                user.id,
                source,
                process_xml_digest=digest,
            ),
        )

    default = import_definition()
    released = import_definition("host-release")
    assert default.process_xml_digest == sha256(source).hexdigest()
    assert released.process_xml_digest == "host-release"
    assert default.id != released.id
    assert default.source_bpmn_xml == released.source_bpmn_xml == source.decode()
    assert import_definition().id == default.id
    assert import_definition("host-release").id == released.id
