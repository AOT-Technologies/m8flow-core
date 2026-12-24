#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Lock
from typing import Any

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import event, select, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import session_scope
from m8flow_core.models.group import GroupModel
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import (
    WORKFLOW_STATE_JSON_DATA_KEY,
    ProcessInstanceModel,
)
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.user_group_assignment import UserGroupAssignmentModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.lane_assignment import find_or_create_lane_group
from m8flow_core.services.workflow_runtime import (
    _build_workflow,
    _failure_state_may_use_independent_session,
    _persist_workflow_task_failure_state_in_independent_session,
    _prepare_process_instance_from_definition_in_session,
    _restore_workflow,
    _serialize_runtime_workflow,
    _service_task_execution_context,
)

SERVICE_TASK_RUNTIME_BPMN_PATH = (
    Path(__file__).with_name("fixtures") / "service_task_runtime_poc.bpmn"
)

RECOVERY_POLICY_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  id="definitions" targetNamespace="https://example.test/bpmn">
  <bpmn:signal id="signal" name="Signal"/>
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:startEvent id="start"/>
    <bpmn:sequenceFlow id="start_to_subprocess" sourceRef="start" targetRef="nested"/>
    <bpmn:subProcess id="nested">
      <bpmn:startEvent id="nested_start"/>
      <bpmn:sequenceFlow id="nested_start_to_signal" sourceRef="nested_start"
                         targetRef="signal_catch"/>
      <bpmn:intermediateCatchEvent id="signal_catch">
        <bpmn:signalEventDefinition signalRef="signal"/>
      </bpmn:intermediateCatchEvent>
      <bpmn:sequenceFlow id="signal_to_end" sourceRef="signal_catch"
                         targetRef="nested_end"/>
      <bpmn:endEvent id="nested_end"/>
    </bpmn:subProcess>
    <bpmn:sequenceFlow id="subprocess_to_end" sourceRef="nested" targetRef="end"/>
    <bpmn:endEvent id="end"/>
  </bpmn:process>
</bpmn:definitions>
"""

RECOVERY_POLICY_PLAIN_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    targetNamespace="https://example.test/bpmn">
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:startEvent id="start"/><bpmn:endEvent id="end"/>
    <bpmn:sequenceFlow id="flow" sourceRef="start" targetRef="end"/>
  </bpmn:process>
</bpmn:definitions>"""

RECOVERY_POLICY_DATA_STORE_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    targetNamespace="https://example.test/bpmn">
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:dataStore id="store" name="Store"/>
    <bpmn:startEvent id="start"/>
    <bpmn:scriptTask id="write"><bpmn:script>value = {}</bpmn:script>
      <bpmn:dataOutputAssociation id="write_output">
        <bpmn:sourceRef>output</bpmn:sourceRef>
        <bpmn:targetRef>store_reference</bpmn:targetRef>
      </bpmn:dataOutputAssociation>
    </bpmn:scriptTask>
    <bpmn:dataStoreReference id="store_reference" dataStoreRef="store"/>
    <bpmn:endEvent id="end"/>
    <bpmn:sequenceFlow id="to_write" sourceRef="start" targetRef="write"/>
    <bpmn:sequenceFlow id="to_end" sourceRef="write" targetRef="end"/>
  </bpmn:process>
</bpmn:definitions>"""

RECOVERY_POLICY_NESTED_DATA_STORE_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    targetNamespace="https://example.test/bpmn">
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:dataStore id="store" name="Store"/>
    <bpmn:startEvent id="start"/>
    <bpmn:subProcess id="nested">
      <bpmn:startEvent id="nested_start"/>
      <bpmn:scriptTask id="write"><bpmn:script>value = {}</bpmn:script>
        <bpmn:dataOutputAssociation id="write_output">
          <bpmn:sourceRef>output</bpmn:sourceRef>
          <bpmn:targetRef>store_reference</bpmn:targetRef>
        </bpmn:dataOutputAssociation>
      </bpmn:scriptTask>
      <bpmn:dataStoreReference id="store_reference" dataStoreRef="store"/>
      <bpmn:endEvent id="nested_end"/>
      <bpmn:sequenceFlow id="nested_to_write" sourceRef="nested_start"
                         targetRef="write"/>
      <bpmn:sequenceFlow id="write_to_end" sourceRef="write" targetRef="nested_end"/>
    </bpmn:subProcess>
    <bpmn:endEvent id="end"/>
    <bpmn:sequenceFlow id="start_to_nested" sourceRef="start" targetRef="nested"/>
    <bpmn:sequenceFlow id="nested_to_end" sourceRef="nested" targetRef="end"/>
  </bpmn:process>
</bpmn:definitions>"""

RECOVERY_POLICY_COMPENSATION_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    targetNamespace="https://example.test/bpmn">
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:startEvent id="start"/>
    <bpmn:scriptTask id="charge">
      <bpmn:script>charged = True</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:boundaryEvent id="undo_boundary" attachedToRef="charge"
                        cancelActivity="false">
      <bpmn:compensateEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:association id="undo_association" sourceRef="undo_boundary"
                      targetRef="undo_charge"/>
    <bpmn:scriptTask id="undo_charge" isForCompensation="true">
      <bpmn:script>undone = True</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:intermediateThrowEvent id="compensate">
      <bpmn:compensateEventDefinition waitForCompletion="true"/>
    </bpmn:intermediateThrowEvent>
    <bpmn:userTask id="after"/><bpmn:endEvent id="end"/>
    <bpmn:sequenceFlow id="start_charge" sourceRef="start" targetRef="charge"/>
    <bpmn:sequenceFlow id="charge_compensate" sourceRef="charge"
                       targetRef="compensate"/>
    <bpmn:sequenceFlow id="compensate_after" sourceRef="compensate" targetRef="after"/>
    <bpmn:sequenceFlow id="after_end" sourceRef="after" targetRef="end"/>
  </bpmn:process>
</bpmn:definitions>"""

RECOVERY_POLICY_NESTED_COMPENSATION_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    targetNamespace="https://example.test/bpmn">
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:startEvent id="start"/>
    <bpmn:subProcess id="nested">
      <bpmn:startEvent id="nested_start"/>
      <bpmn:scriptTask id="charge">
        <bpmn:script>charged = True</bpmn:script>
      </bpmn:scriptTask>
      <bpmn:boundaryEvent id="undo_boundary" attachedToRef="charge"
                          cancelActivity="false">
        <bpmn:compensateEventDefinition/>
      </bpmn:boundaryEvent>
      <bpmn:association id="undo_association" sourceRef="undo_boundary"
                        targetRef="undo_charge"/>
      <bpmn:userTask id="undo_charge" isForCompensation="true"/>
      <bpmn:endEvent id="nested_end"/>
      <bpmn:sequenceFlow id="nested_charge" sourceRef="nested_start"
                         targetRef="charge"/>
      <bpmn:sequenceFlow id="charge_end" sourceRef="charge" targetRef="nested_end"/>
    </bpmn:subProcess>
    <bpmn:endEvent id="compensate"><bpmn:compensateEventDefinition/></bpmn:endEvent>
    <bpmn:sequenceFlow id="start_nested" sourceRef="start" targetRef="nested"/>
    <bpmn:sequenceFlow id="nested_compensate" sourceRef="nested"
                       targetRef="compensate"/>
  </bpmn:process>
</bpmn:definitions>"""

RECOVERY_POLICY_MANAGED_MESSAGE_BPMN = (
    Path(__file__)
    .parent.joinpath("fixtures", "message_waiting.bpmn")
    .read_text(encoding="utf-8")
)

RECOVERY_POLICY_NESTED_MANAGED_MESSAGE_BPMN = """<bpmn:definitions
    xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    xmlns:tns="https://example.test/bpmn"
    targetNamespace="https://example.test/bpmn">
  <bpmn:message id="notice" name="Notice"/>
  <bpmn:correlationProperty id="case_number">
    <bpmn:correlationPropertyRetrievalExpression messageRef="tns:notice">
      <bpmn:messagePath>caseNumber</bpmn:messagePath>
    </bpmn:correlationPropertyRetrievalExpression>
  </bpmn:correlationProperty>
  <bpmn:collaboration id="collaboration">
    <bpmn:participant id="receiver" processRef="tns:policy"/>
    <bpmn:correlationKey id="case_key" name="Case">
      <bpmn:correlationPropertyRef>tns:case_number</bpmn:correlationPropertyRef>
    </bpmn:correlationKey>
  </bpmn:collaboration>
  <bpmn:process id="policy" isExecutable="true">
    <bpmn:startEvent id="start"/><bpmn:endEvent id="end"/>
    <bpmn:sequenceFlow id="flow" sourceRef="start" targetRef="end"/>
    <bpmn:correlationSubscription correlationKeyRef="tns:case_key">
      <bpmn:correlationPropertyBinding correlationPropertyRef="tns:case_number">
        <bpmn:dataPath>case_number</bpmn:dataPath>
      </bpmn:correlationPropertyBinding>
    </bpmn:correlationSubscription>
    <bpmn:subProcess id="message_handler" triggeredByEvent="true">
      <bpmn:startEvent id="message_start" isInterrupting="true">
        <bpmn:messageEventDefinition messageRef="tns:notice"/>
      </bpmn:startEvent>
      <bpmn:endEvent id="handler_end"/>
      <bpmn:sequenceFlow id="handler_flow" sourceRef="message_start"
                         targetRef="handler_end"/>
    </bpmn:subProcess>
  </bpmn:process>
</bpmn:definitions>"""


@dataclass
class RecordedServiceTaskRequest:
    operation_id: str
    parameters: dict[str, object]
    tenant_id: str
    process_instance_id: int | None
    process_definition_id: int | None
    task_guid: str | None
    task_name: str | None
    task_type: str | None


class RecoveryPolicyDataStoreProvider:
    def read(self, context: Any) -> api.DataStoreSnapshot:
        return api.DataStoreSnapshot({}, 0)

    def write(
        self, context: Any, value: Any, expected_version: int
    ) -> api.DataStoreSnapshot:
        return api.DataStoreSnapshot(value, expected_version + 1)


@dataclass
class DemoServiceTaskConnector:
    connector_key: str = "demo"
    recorded_requests: list[RecordedServiceTaskRequest] = field(default_factory=list)
    fail_operation_id: str | None = None

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (
            api.ServiceTaskCommandDefinition(
                connector_key=self.connector_key,
                command_name="PrepareReview",
            ),
            api.ServiceTaskCommandDefinition(
                connector_key=self.connector_key,
                command_name="FinalizeReview",
            ),
        )

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        if request.operation_id == self.fail_operation_id:
            raise RuntimeError(f"forced connector failure for {request.operation_id}")

        self.recorded_requests.append(
            RecordedServiceTaskRequest(
                operation_id=request.operation_id,
                parameters=dict(request.parameters or {}),
                tenant_id=request.context.tenant_id if request.context else "",
                process_instance_id=(
                    request.context.process_instance_id if request.context else None
                ),
                process_definition_id=(
                    request.context.process_definition_id if request.context else None
                ),
                task_guid=request.context.task_guid if request.context else None,
                task_name=request.context.task_name if request.context else None,
                task_type=request.context.task_type if request.context else None,
            )
        )
        return api.ServiceTaskResult(
            payload={
                "operation_id": request.operation_id,
                "parameters": dict(request.parameters or {}),
            }
        )


def test_service_tasks_execute_before_and_after_manual_task(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc",
                user_id=user.id,
                bpmn_name="Service Task Runtime POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                submission_metadata={"submission_message": "hello-service-task"},
                started_at=datetime.fromtimestamp(20, UTC),
            ),
        )

        pending_tasks = api.execute_query(
            session,
            api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
        )
        assert process_instance.status == api.ProcessInstanceStatus.user_input_required
        assert len(pending_tasks) == 1
        assert connector.recorded_requests == [
            RecordedServiceTaskRequest(
                operation_id="demo/PrepareReview",
                parameters={"submission_message": "hello-service-task"},
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                process_definition_id=definition.id,
                task_guid=connector.recorded_requests[0].task_guid,
                task_name="Task_prepare",
                task_type="ServiceTask",
            )
        ]
        assert process_instance.workflow_state_json is not None
        assert "service_stage_one" in process_instance.workflow_state_json

        claimed_task = api.execute_command(
            session,
            api.ClaimTaskCommand(
                tenant_id=tenant.id,
                work_item_id=pending_tasks[0].id,
                user_id=user.id,
            ),
        )
        assert claimed_task.task_status == "CLAIMED"

        api.execute_command(
            session,
            api.CompleteTaskCommand(
                tenant_id=tenant.id,
                work_item_id=pending_tasks[0].id,
                user_id=user.id,
                completed_at=datetime.fromtimestamp(30, UTC),
                task_payload={"decision": "approved"},
            ),
        )

    refreshed_process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    assert refreshed_process_instance.status == api.ProcessInstanceStatus.complete
    assert refreshed_process_instance.workflow_state_json is not None
    assert "service_stage_two" in refreshed_process_instance.workflow_state_json
    assert connector.recorded_requests[1].operation_id == "demo/FinalizeReview"
    assert connector.recorded_requests[1].parameters == {"decision": "approved"}
    assert connector.recorded_requests[1].tenant_id == tenant.id
    assert connector.recorded_requests[1].process_instance_id == process_instance.id
    assert connector.recorded_requests[1].process_definition_id == definition.id
    assert connector.recorded_requests[1].task_name == "Task_finalize"
    assert connector.recorded_requests[1].task_type == "ServiceTask"
    assert (
        api.execute_query(
            session,
            api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
        )
        == []
    )


def test_lane_group_identifier_is_case_insensitive(
    session: Session,
) -> None:
    tenant, _ = _seed_tenant_and_admin(session)

    upper_case_group = find_or_create_lane_group(
        session,
        tenant_id=tenant.id,
        lane="Operations",
    )
    lower_case_group = find_or_create_lane_group(
        session,
        tenant_id=tenant.id,
        lane=" operations ",
    )

    assert upper_case_group is not None
    assert lower_case_group is not None
    assert lower_case_group.id == upper_case_group.id
    assert lower_case_group.identifier == f"{tenant.id}:operations"


def test_lane_group_reuses_legacy_bare_identifier(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    legacy_group = GroupModel(
        name="operations",
        identifier="operations",
    )
    session.add(legacy_group)
    session.flush()
    session.add(UserGroupAssignmentModel(user_id=user.id, group_id=legacy_group.id))
    session.flush()

    resolved_group = find_or_create_lane_group(
        session,
        tenant_id=tenant.id,
        lane="operations",
    )

    assert resolved_group is not None
    assert resolved_group.id == legacy_group.id
    assert resolved_group.identifier == "operations"
    assert (
        session.scalar(
            select(UserGroupAssignmentModel.id).where(
                UserGroupAssignmentModel.user_id == user.id,
                UserGroupAssignmentModel.group_id == resolved_group.id,
            )
        )
        is not None
    )


def test_lane_group_with_mixed_case_identifier_is_normalized(
    session: Session,
) -> None:
    tenant, _ = _seed_tenant_and_admin(session)
    group_id = api.resolve_lane_assignment_id("Operations", tenant.id)
    session.add(
        GroupModel(
            id=group_id,
            name=f"{tenant.id.upper()}:Operations",
            identifier=f"{tenant.id.upper()}:Operations",
        )
    )
    session.flush()

    resolved_group = find_or_create_lane_group(
        session,
        tenant_id=tenant.id,
        lane="operations",
    )

    assert resolved_group is not None
    assert resolved_group.id == group_id
    assert resolved_group.identifier == f"{tenant.id.lower()}:operations"
    assert resolved_group.name == f"{tenant.id.lower()}:operations"


def test_lane_group_with_foreign_identifier_is_not_used(
    session: Session,
    caplog: pytest.LogCaptureFixture,
) -> None:
    tenant, _ = _seed_tenant_and_admin(session)
    group_id = api.resolve_lane_assignment_id("Operations", tenant.id)
    session.add(
        GroupModel(id=group_id, name="other:finance", identifier="other:finance")
    )
    session.flush()

    with caplog.at_level("WARNING"):
        resolved_group = find_or_create_lane_group(
            session,
            tenant_id=tenant.id,
            lane="Operations",
        )

    assert resolved_group is None
    assert "other:finance" in caplog.text
    assert session.get(GroupModel, group_id).identifier == "other:finance"


def test_group_membership_assigns_lane_tasks_without_lane_owners(
    session: Session,
) -> None:
    tenant, admin = _seed_tenant_and_admin(session)
    reviewer = UserModel(
        username="group-reviewer",
        email="group-reviewer@example.com",
        service="http://localhost:7002/realms/tenant-service-task-runtime",
        service_id="group-reviewer-keycloak",
        display_name="Group Reviewer",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )
    session.add(reviewer)
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=tenant.id,
        role_name=ROLE_ADMIN,
        user_ids=[reviewer.id],
    )
    lane_group_id = api.resolve_lane_assignment_id("Operations", tenant.id)
    session.add(
        GroupModel(
            id=lane_group_id,
            name=f"{tenant.id}:Operations",
            identifier=f"{tenant.id}:Operations",
        )
    )
    session.add(
        UserGroupAssignmentModel(
            user_id=reviewer.id,
            group_id=lane_group_id,
        )
    )
    session.flush()

    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-group-membership",
                user_id=admin.id,
                bpmn_name="Service Task Runtime Group Membership POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={},
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=admin.id,
                submission_metadata={"submission_message": "hello-group-reviewer"},
                started_at=datetime.fromtimestamp(20, UTC),
            ),
        )

    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=reviewer.id),
    )

    assert len(pending_tasks) == 1
    assert pending_tasks[0].task_name == "Task_review"
    assert [
        (assignment.user.username, assignment.added_by)
        for assignment in pending_tasks[0].work_item_users
    ] == [("group-reviewer", "lane_assignment")]


def test_empty_lane_does_not_block_process_start(
    session: Session,
) -> None:
    tenant, admin = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-empty-lane",
                user_id=admin.id,
                bpmn_name="Service Task Runtime Empty Lane POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={},
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=admin.id,
                submission_metadata={"submission_message": "hello-empty-lane"},
                started_at=datetime.fromtimestamp(20, UTC),
            ),
        )

    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id),
    )

    assert process_instance.status == api.ProcessInstanceStatus.user_input_required
    assert len(pending_tasks) == 1
    assert pending_tasks[0].lane_name == "Operations"
    assert pending_tasks[0].lane_assignment_id == api.resolve_lane_assignment_id(
        "Operations", tenant.id
    )
    assert pending_tasks[0].actual_owner_id is None
    assert pending_tasks[0].work_item_users == []

    reviewer = UserModel(
        username="late-group-reviewer",
        email="late-group-reviewer@example.com",
        service="http://localhost:7002/realms/tenant-service-task-runtime",
        service_id="late-group-reviewer-keycloak",
        display_name="Late Group Reviewer",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )
    session.add(reviewer)
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=tenant.id,
        role_name=ROLE_ADMIN,
        user_ids=[reviewer.id],
    )
    session.add(
        UserGroupAssignmentModel(
            user_id=reviewer.id,
            group_id=api.resolve_lane_assignment_id("Operations", tenant.id),
        )
    )
    session.flush()

    assigned_tasks = api.assign_pending_tasks_for_user(
        session,
        tenant_id=tenant.id,
        user_id=reviewer.id,
    )
    assert [task.id for task in assigned_tasks] == [pending_tasks[0].id]
    assert (
        api.assign_pending_tasks_for_user(
            session,
            tenant_id=tenant.id,
            user_id=reviewer.id,
        )
        == []
    )
    reviewer_pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=reviewer.id),
    )
    assert [task.id for task in reviewer_pending_tasks] == [pending_tasks[0].id]
    assert reviewer_pending_tasks[0].actual_owner_id is None


def test_missing_service_task_connector_surfaces_service_task_execution_error(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")

    with api.service_task_registry_scope(api.ServiceTaskRegistry()):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-missing-connector",
                user_id=user.id,
                bpmn_name="Service Task Runtime POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "hello-service-task"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )

    assert "demo/PrepareReview" in str(exc_info.value)
    assert exc_info.value.__cause__ is not None

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(process_instances) == 1
    assert process_instances[0].status == api.ProcessInstanceStatus.error
    assert process_instances[0].started_at.timestamp() == 20
    assert process_instances[0].ended_at.timestamp() == 20
    assert (
        api.execute_query(
            session,
            api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
        )
        == []
    )

    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instances[0].id,
        ),
    )
    assert [event.event_type for event in events] == [
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
    ]

    restored_workflow = _restore_workflow(process_instances[0].workflow_state_json)
    errored_tasks = restored_workflow.get_tasks(state=TaskState.ERROR)
    assert [task.task_spec.name for task in errored_tasks] == ["Task_prepare"]


def test_service_task_failure_persists_error_state_across_session_scope_rollback(
    engine,
) -> None:
    if engine.dialect.name == "sqlite":
        pytest.xfail(
            "SQLite cannot reliably validate autonomous failure-state "
            "persistence while the outer failing transaction is still open."
        )

    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")

    with session_scope(engine) as seed_session:
        tenant, user = _seed_tenant_and_admin(seed_session)
        definition = api.execute_command(
            seed_session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-session-scope-regression",
                user_id=user.id,
                bpmn_name="Service Task Runtime Session Scope Regression POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        tenant_id = tenant.id
        user_id = user.id
        definition_id = definition.id

    with api.service_task_registry_scope(api.ServiceTaskRegistry()):
        with pytest.raises(api.ServiceTaskExecutionError):
            with session_scope(engine) as runtime_session:
                api.execute_command(
                    runtime_session,
                    api.InitializeProcessInstanceFromDefinitionCommand(
                        tenant_id=tenant_id,
                        bpmn_process_definition_id=definition_id,
                        process_initiator_id=user_id,
                        submission_metadata={
                            "submission_message": "hello-service-task"
                        },
                        started_at=datetime.fromtimestamp(20, UTC),
                    ),
                )

    with session_scope(engine) as verification_session:
        process_instances = api.execute_query(
            verification_session,
            api.ListProcessInstancesQuery(tenant_id=tenant_id),
        )

        assert len(process_instances) == 1
        assert process_instances[0].status == api.ProcessInstanceStatus.error
        assert process_instances[0].started_at.timestamp() == 20
        assert process_instances[0].ended_at.timestamp() == 20

        events = api.execute_query(
            verification_session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instances[0].id,
            ),
        )
        assert [event.event_type for event in events] == [
            api.TaskEventType.task_failed.value,
            api.ProcessLifecycleEventType.process_instance_error.value,
        ]


@pytest.mark.parametrize("with_start_key", [False, True])
def test_connection_start_failure_rollback_keeps_only_unkeyed_error_record(
    engine, with_start_key: bool
) -> None:
    if engine.dialect.name != "postgresql":
        pytest.skip("connection failure-state rollback behavior requires PostgreSQL")

    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    with session_scope(engine) as seed_session:
        tenant, user = _seed_tenant_and_admin(seed_session)
        definition = api.execute_command(
            seed_session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier=f"connection-start-failure-{with_start_key}",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
                properties_json={"lane_owners": {"Operations": [user.username]}},
            ),
        )
        tenant_id = tenant.id
        user_id = user.id
        definition_id = definition.id

    command_values: dict[str, Any] = {
        "tenant_id": tenant_id,
        "bpmn_process_definition_id": definition_id,
        "process_initiator_id": user_id,
        "submission_metadata": {"submission_message": "hello-service-task"},
        "started_at": datetime.fromtimestamp(20, UTC),
    }
    if with_start_key:
        command_values["start_key"] = "connection-start-failure-key"
        command_values["start_caller_id"] = "service-task-test-host"

    with api.service_task_registry_scope(api.ServiceTaskRegistry()):
        with engine.connect() as connection:
            transaction = connection.begin()
            with pytest.raises(api.ServiceTaskExecutionError):
                api.execute_command(
                    connection,
                    api.InitializeProcessInstanceFromDefinitionCommand(
                        **command_values
                    ),
                )
            transaction.rollback()

    with session_scope(engine) as verification_session:
        process_instances = api.execute_query(
            verification_session,
            api.ListProcessInstancesQuery(tenant_id=tenant_id),
        )
        if with_start_key:
            assert process_instances == []
        else:
            assert len(process_instances) == 1
            assert process_instances[0].status == api.ProcessInstanceStatus.error


def test_initialize_workflow_service_task_failure_persists_error_state_across_rollback(
    engine,
) -> None:
    if engine.dialect.name == "sqlite":
        pytest.xfail(
            "SQLite cannot reliably validate autonomous failure-state "
            "persistence while the outer failing transaction is still open."
        )

    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")

    with session_scope(engine) as seed_session:
        tenant, user = _seed_tenant_and_admin(seed_session)
        definition = api.execute_command(
            seed_session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier=(
                    "service-task-runtime-poc-initialize-workflow-session-scope"
                ),
                user_id=user.id,
                bpmn_name="Service Task Runtime Initialize Workflow POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        process_model_identifier = definition.process_model_identifier or str(
            definition.id
        )
        process_instance, selected_process_id = (
            _prepare_process_instance_from_definition_in_session(
                seed_session,
                tenant_id=tenant.id,
                process_definition=definition,
                process_model_identifier=process_model_identifier,
                process_initiator_id=user.id,
                submission_metadata={"submission_message": "hello-service-task"},
                summary="initialize-workflow-session-scope",
                process_version=1,
                started_at=datetime.fromtimestamp(15, UTC),
                bpmn_process_id=None,
            )
        )
        tenant_id = tenant.id
        process_instance_id = process_instance.id

    with api.service_task_registry_scope(api.ServiceTaskRegistry()):
        with pytest.raises(api.ServiceTaskExecutionError):
            with session_scope(engine) as runtime_session:
                api.execute_command(
                    runtime_session,
                    api.InitializeProcessInstanceWorkflowCommand(
                        tenant_id=tenant_id,
                        process_instance_id=process_instance_id,
                        bpmn_xml=bpmn_xml,
                        bpmn_process_id=selected_process_id,
                        started_at=datetime.fromtimestamp(20, UTC),
                    ),
                )

    with session_scope(engine) as verification_session:
        process_instance = api.execute_query(
            verification_session,
            api.GetProcessInstanceQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )

        assert process_instance.status == api.ProcessInstanceStatus.error
        assert process_instance.started_at.timestamp() == 20
        assert process_instance.ended_at.timestamp() == 20

        events = api.execute_query(
            verification_session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance.id,
            ),
        )
        assert [event.event_type for event in events] == [
            api.TaskEventType.task_failed.value,
            api.ProcessLifecycleEventType.process_instance_error.value,
        ]


def test_retry_service_task_failure_persists_error_state_across_session_scope_rollback(
    engine,
) -> None:
    if engine.dialect.name == "sqlite":
        pytest.xfail(
            "SQLite cannot reliably validate autonomous failure-state "
            "persistence while the outer failing transaction is still open."
        )

    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")

    with session_scope(engine) as seed_session:
        tenant, user = _seed_tenant_and_admin(seed_session)
        definition = api.execute_command(
            seed_session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-retry-session-scope",
                user_id=user.id,
                bpmn_name="Service Task Runtime Retry Session Scope POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        tenant_id = tenant.id
        user_id = user.id
        definition_id = definition.id

    failing_registry = api.ServiceTaskRegistry(
        connectors=(DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview"),)
    )
    with api.service_task_registry_scope(failing_registry):
        with session_scope(engine) as initial_failure_session:
            with pytest.raises(api.ServiceTaskExecutionError):
                api.execute_command(
                    initial_failure_session,
                    api.InitializeProcessInstanceFromDefinitionCommand(
                        tenant_id=tenant_id,
                        bpmn_process_definition_id=definition_id,
                        process_initiator_id=user_id,
                        submission_metadata={
                            "submission_message": "hello-service-task"
                        },
                        started_at=datetime.fromtimestamp(20, UTC),
                    ),
                )

    with session_scope(engine) as verification_session:
        process_instances = api.execute_query(
            verification_session,
            api.ListProcessInstancesQuery(tenant_id=tenant_id),
        )
        assert len(process_instances) == 1
        process_instance_id = process_instances[0].id
        assert process_instances[0].status == api.ProcessInstanceStatus.error
        assert process_instances[0].ended_at.timestamp() == 20

    with api.service_task_registry_scope(failing_registry):
        with pytest.raises(api.ServiceTaskExecutionError):
            with session_scope(engine) as retry_session:
                api.execute_command(
                    retry_session,
                    api.RetryProcessInstanceCommand(
                        tenant_id=tenant_id,
                        process_instance_id=process_instance_id,
                        user_id=user_id,
                        retried_at=datetime.fromtimestamp(30, UTC),
                    ),
                )

    with session_scope(engine) as verification_session:
        process_instance = api.execute_query(
            verification_session,
            api.GetProcessInstanceQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )
        assert process_instance.status == api.ProcessInstanceStatus.error
        assert process_instance.started_at.timestamp() == 20
        assert process_instance.ended_at.timestamp() == 30

        events = api.execute_query(
            verification_session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )
        assert [event.event_type for event in events] == [
            api.TaskEventType.task_failed.value,
            api.ProcessLifecycleEventType.process_instance_error.value,
            api.TaskEventType.task_failed.value,
            api.ProcessLifecycleEventType.process_instance_error.value,
        ]

        restored_workflow = _restore_workflow(process_instance.workflow_state_json)
        errored_tasks = restored_workflow.get_tasks(state=TaskState.ERROR)
        assert [task.task_spec.name for task in errored_tasks] == ["Task_prepare"]


def test_autonomous_failure_persistence_skips_task_definition_sync(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="service-task-runtime-poc-recovery-only",
            user_id=user.id,
            bpmn_name="Service Task Runtime Recovery Only POC",
            source_bpmn_xml=bpmn_xml,
            properties_json={
                "lane_owners": {"Operations": [user.username]},
            },
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )
    process_model_identifier = definition.process_model_identifier or str(definition.id)
    process_instance, selected_process_id = (
        _prepare_process_instance_from_definition_in_session(
            session,
            tenant_id=tenant.id,
            process_definition=definition,
            process_model_identifier=process_model_identifier,
            process_initiator_id=user.id,
            submission_metadata={"submission_message": "recovery-only"},
            summary="recovery-only",
            process_version=1,
            started_at=datetime.fromtimestamp(15, UTC),
            bpmn_process_id=None,
        )
    )
    session.commit()

    workflow = _build_workflow(
        bpmn_xml=bpmn_xml,
        dmn_xml=None,
        bpmn_process_id=selected_process_id,
        service_task_context=_service_task_execution_context(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            process_definition_id=definition.id,
        ),
    )
    workflow.data["submission_message"] = "recovery-only"
    with api.service_task_registry_scope(api.ServiceTaskRegistry()):
        with pytest.raises(api.ServiceTaskExecutionError):
            workflow.run_all(halt_on_manual=True)

    persisted = _persist_workflow_task_failure_state_in_independent_session(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        workflow=workflow,
        occurred_at=datetime.fromtimestamp(20, UTC),
    )

    assert persisted is True
    session.expire_all()
    persisted_process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    persisted_events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    task_definitions = session.scalars(
        select(TaskDefinitionModel).where(
            TaskDefinitionModel.m8f_tenant_id == tenant.id,
            TaskDefinitionModel.bpmn_process_definition_id == definition.id,
        )
    ).all()

    assert persisted_process_instance.status == api.ProcessInstanceStatus.error
    assert persisted_process_instance.started_at.timestamp() == 20
    assert persisted_process_instance.ended_at.timestamp() == 20
    assert persisted_process_instance.workflow_state_json is not None
    assert [event.event_type for event in persisted_events] == [
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
    ]
    assert task_definitions == []


@pytest.mark.parametrize(
    ("excluded_feature", "expected"),
    [
        (None, True),
        ("collaboration", False),
        ("compensation", False),
        ("nested_compensation", False),
        ("persistent_data_store", False),
        ("nested_data_store", False),
        ("managed_message", False),
        ("nested_managed_message", False),
        ("nested_signal", False),
    ],
    ids=[
        "eligible-workflow",
        "collaboration-instance",
        "compensation-workflow",
        "compensation-in-subprocess",
        "persistent-data-store",
        "persistent-data-store-in-subprocess",
        "managed-message",
        "managed-message-in-event-subprocess",
        "signal-in-nested-subprocess",
    ],
)
@pytest.mark.parametrize("restored", [False, True], ids=["fresh", "restored"])
def test_independent_failure_recovery_eligibility_matrix(
    excluded_feature: str | None,
    expected: bool,
    restored: bool,
) -> None:
    bpmn_xml = {
        "compensation": RECOVERY_POLICY_COMPENSATION_BPMN,
        "nested_compensation": RECOVERY_POLICY_NESTED_COMPENSATION_BPMN,
        "persistent_data_store": RECOVERY_POLICY_DATA_STORE_BPMN,
        "nested_data_store": RECOVERY_POLICY_NESTED_DATA_STORE_BPMN,
        "managed_message": RECOVERY_POLICY_MANAGED_MESSAGE_BPMN,
        "nested_managed_message": RECOVERY_POLICY_NESTED_MANAGED_MESSAGE_BPMN,
        "nested_signal": RECOVERY_POLICY_BPMN,
    }.get(excluded_feature, RECOVERY_POLICY_PLAIN_BPMN)
    process_id = (
        "wait_for_payment" if excluded_feature == "managed_message" else "policy"
    )
    if excluded_feature in {"persistent_data_store", "nested_data_store"}:
        with api.data_store_provider_scope(RecoveryPolicyDataStoreProvider()):
            workflow = _build_workflow(
                bpmn_xml=bpmn_xml,
                dmn_xml=None,
                bpmn_process_id=process_id,
            )
    else:
        workflow = _build_workflow(
            bpmn_xml=bpmn_xml,
            dmn_xml=None,
            bpmn_process_id=process_id,
        )
    if restored:
        workflow = _restore_workflow(_serialize_runtime_workflow(workflow))
    process_instance = ProcessInstanceModel(
        collaboration_correlation_key=(
            "correlation" if excluded_feature == "collaboration" else None
        )
    )
    assert (
        _failure_state_may_use_independent_session(process_instance, workflow)
        is expected
    )


def test_retry_process_instance_reruns_failed_service_task(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-retry",
                user_id=user.id,
                bpmn_name="Service Task Runtime Retry POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "retry-me"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )

    process_instance = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )[0]
    connector.fail_operation_id = None

    with api.service_task_registry_scope(registry):
        retried_process_instance = api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                user_id=user.id,
                retried_at=datetime.fromtimestamp(30, UTC),
            ),
        )

    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )

    assert (
        retried_process_instance.status == api.ProcessInstanceStatus.user_input_required
    )
    assert retried_process_instance.ended_at is None
    assert len(pending_tasks) == 1
    assert pending_tasks[0].task_name == "Task_review"
    assert [request.operation_id for request in connector.recorded_requests] == [
        "demo/PrepareReview"
    ]
    assert connector.recorded_requests[0].parameters == {
        "submission_message": "retry-me"
    }
    assert [event.event_type for event in events] == [
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
        api.ProcessLifecycleEventType.process_instance_retried.value,
    ]

    restored_workflow = _restore_workflow(retried_process_instance.workflow_state_json)
    assert restored_workflow.get_tasks(state=TaskState.ERROR) == []
    assert all(
        "m8f_manual_retry_checkpoint" not in task.internal_data
        for task in restored_workflow.get_tasks()
    )


def test_retry_failed_task_uses_same_instance_and_records_attempt(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    request_task_guids: list[str | None] = []
    execute_connector = connector.execute

    def record_task_guid(request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        request_task_guids.append(
            request.context.task_guid if request.context is not None else None
        )
        return execute_connector(request)

    connector.execute = record_task_guid  # type: ignore[method-assign]
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    bpmn_xml = bpmn_xml.replace(
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
    )
    bpmn_xml = (
        bpmn_xml.replace(
            '<bpmn:startEvent id="StartEvent_1" />',
            '<bpmn:startEvent id="StartEvent_1" />'
            '<bpmn:serviceTask id="Task_upstream" name="Upstream">'
            "<bpmn:extensionElements><spiffworkflow:serviceTaskOperator "
            'id="demo/FinalizeReview" /></bpmn:extensionElements>'
            "</bpmn:serviceTask>",
            1,
        )
        .replace('targetRef="Task_prepare"', 'targetRef="Task_upstream"', 1)
        .replace(
            '<bpmn:sequenceFlow\n      id="Flow_start_to_prepare"',
            '<bpmn:sequenceFlow id="Flow_upstream_to_prepare" '
            'sourceRef="Task_upstream" targetRef="Task_prepare" />'
            '<bpmn:sequenceFlow\n      id="Flow_start_to_prepare"',
            1,
        )
        .replace(
            '<bpmn:serviceTask id="Task_prepare" name="Prepare Review">\n'
            "      <bpmn:extensionElements>",
            '<bpmn:serviceTask id="Task_prepare" name="Prepare Review">\n'
            "      <bpmn:extensionElements>"
            "<m8flow:manualRetries>1</m8flow:manualRetries>",
            1,
        )
    )
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-manual-retry",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
                properties_json={"lane_owners": {"Operations": [user.username]}},
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "once"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    restored_failed_workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_tasks = restored_failed_workflow.get_tasks(state=TaskState.ERROR)
    assert len(failed_tasks) == 1
    failed_task = failed_tasks[0]
    assert process_instance.status == api.ProcessInstanceStatus.error
    newer_bpmn_xml = bpmn_xml.replace(
        "<m8flow:manualRetries>1</m8flow:manualRetries>",
        "<m8flow:manualRetries>0</m8flow:manualRetries>",
    )
    newer_definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="service-task-manual-retry",
            user_id=user.id,
            source_bpmn_xml=newer_bpmn_xml,
        ),
    )
    assert newer_definition.id != definition.id
    connector.fail_operation_id = None

    from m8flow_core.services import workflow_state

    decode_checkpoint = workflow_state._decode_task_retry_checkpoint
    checkpoint_decode_count = 0

    def count_checkpoint_decodes(task, checkpoint):
        nonlocal checkpoint_decode_count
        checkpoint_decode_count += 1
        return decode_checkpoint(task, checkpoint)

    monkeypatch.setattr(
        workflow_state, "_decode_task_retry_checkpoint", count_checkpoint_decodes
    )
    with api.service_task_registry_scope(registry):
        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
                request_metadata={"request_id": "retry-1"},
                retried_at=datetime.fromtimestamp(30, UTC),
            ),
        )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.task_run_id == str(failed_task.id),
        )
    ).all()
    pending = api.execute_query(
        session, api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id)
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert retried.id == process_instance.id
    assert retried.bpmn_process_definition_id == definition.id
    assert retried.status == api.ProcessInstanceStatus.user_input_required
    assert len(pending) == 1
    assert [request.operation_id for request in connector.recorded_requests] == [
        "demo/FinalizeReview",
        "demo/PrepareReview",
    ]
    assert request_task_guids[-2:] == [str(failed_task.id), str(failed_task.id)]
    assert len(attempts) == 1
    assert attempts[0].attempt_number == 1
    assert attempts[0].outcome == "succeeded"
    assert attempts[0].request_metadata == {"request_id": "retry-1"}
    assert attempts[0].finished_at == datetime.fromtimestamp(30, UTC)
    assert attempts[0].started_at == attempts[0].finished_at
    assert checkpoint_decode_count == 1
    retried_events = [
        event
        for event in events
        if event.event_type
        == api.ProcessLifecycleEventType.process_instance_retried.value
    ]
    assert len(retried_events) == 1
    assert retried_events[0].user_id == user.id
    assert retried_events[0].occurred_at == datetime.fromtimestamp(30, UTC)
    assert "manualRetries" in definition.source_bpmn_xml


def test_unsupported_task_retry_checkpoint_fails_without_workflow_fallback(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="script_retry" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>2</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>raise RuntimeError('script failed')</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="unsupported-checkpoint-retry",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )
    with pytest.raises(Exception, match="script failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_task = workflow.get_tasks(state=TaskState.ERROR)[0]
    failed_task.internal_data["m8f_manual_retry_checkpoint"] = '{"old": true}'
    assert process_instance.bpmn_process is not None
    json_data = JsonDataModel.get_for_tenant(
        session,
        tenant.id,
        process_instance.bpmn_process.json_data_hash,
    )
    assert json_data is not None
    state_payload = dict(json_data.data)
    state_payload[WORKFLOW_STATE_JSON_DATA_KEY] = _serialize_runtime_workflow(workflow)
    process_instance.bpmn_process.json_data_hash = (
        JsonDataModel.create_or_update_from_payload(session, tenant.id, state_payload)
    )
    session.flush()

    import m8flow_core.services.task_retries as task_retry_service

    restore_workflow = task_retry_service._restore_workflow
    restore_calls = 0

    def count_workflow_restores(serialized_state: str, **kwargs):
        nonlocal restore_calls
        restore_calls += 1
        return restore_workflow(serialized_state, **kwargs)

    monkeypatch.setattr(
        task_retry_service, "_restore_workflow", count_workflow_restores
    )
    with pytest.raises(api.UnknownTaskRunError, match="invalid or unsupported"):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
            ),
        )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(failed_task.id),
        )
    ).all()
    # The failed task is resolved once for the preflight validation. No retry
    # attempt is reserved, and the checkpoint is never restored as a workflow.
    assert restore_calls == 1
    assert attempts == []
    assert process_instance.status == api.ProcessInstanceStatus.error
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert not any(
        event.event_type == api.ProcessLifecycleEventType.process_instance_retried.value
        for event in events
    )


def test_failed_manual_retry_consumes_attempt_and_preserves_failure_events(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-manual-retry-failure",
                user_id=user.id,
                source_bpmn_xml=SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(
                    encoding="utf-8"
                ),
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "retry-fails"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )
        process_instance = api.execute_query(
            session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
        )[0]
        failed_workflow = _restore_workflow(process_instance.workflow_state_json)
        failed_task = failed_workflow.get_tasks(state=TaskState.ERROR)[0]
        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
                retried_at=datetime.fromtimestamp(30, UTC),
            ),
        )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert retried.status == api.ProcessInstanceStatus.error
    assert len(attempts) == 1
    assert attempts[0].outcome == "failed"
    assert "demo/PrepareReview" in attempts[0].failure_message
    assert attempts[0].finished_at == datetime.fromtimestamp(30, UTC)
    assert attempts[0].started_at == attempts[0].finished_at
    retried_events = [
        event
        for event in events
        if event.event_type
        == api.ProcessLifecycleEventType.process_instance_retried.value
    ]
    assert len(retried_events) == 1
    assert retried_events[0].user_id == user.id
    assert [event.event_type for event in events].count(
        api.TaskEventType.task_failed.value
    ) == 2


def test_manual_retry_rejects_non_retryable_task_without_reserving_attempt(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-manual-retry-ineligible",
                user_id=user.id,
                source_bpmn_xml=SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(
                    encoding="utf-8"
                ),
                properties_json={"lane_owners": {"Operations": [user.username]}},
            ),
        )
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                submission_metadata={"submission_message": "eligible check"},
            ),
        )
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )
    workflow = _restore_workflow(process_instance.workflow_state_json)
    waiting_task = workflow.get_tasks(state=TaskState.READY, manual=True)[0]

    import m8flow_core.services.task_retries as task_retry_service

    lock_updates: list[str] = []

    def track_instance_lock(connection, cursor, statement, parameters, context, many):
        if statement.lstrip().lower().startswith("update process_instance"):
            lock_updates.append(statement)

    def deny_retry(*args, **kwargs):
        raise api.AuthorizationError("retry permission denied")

    engine = session.get_bind()
    event.listen(engine, "before_cursor_execute", track_instance_lock)
    try:
        with monkeypatch.context() as patcher:
            patcher.setattr(
                task_retry_service, "require_command_authorization", deny_retry
            )
            with pytest.raises(api.AuthorizationError, match="permission denied"):
                api.execute_command(
                    session,
                    api.RetryFailedTaskCommand(
                        tenant_id=tenant.id,
                        process_instance_id=process_instance.id,
                        task_run_id=str(waiting_task.id),
                        user_id=user.id,
                    ),
                )
    finally:
        event.remove(engine, "before_cursor_execute", track_instance_lock)
    assert lock_updates == []

    with pytest.raises(api.NonRetryableTaskError):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(waiting_task.id),
                user_id=user.id,
            ),
        )
    with pytest.raises(api.UnknownTaskRunError):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id="00000000-0000-0000-0000-000000000001",
                user_id=user.id,
            ),
        )
    assert session.scalar(select(TaskRetryAttemptModel.id)) is None


@pytest.mark.parametrize("commit_attempt", [False, True])
def test_concurrent_manual_retries_are_serialized_and_limited(
    session: Session, commit_attempt: bool
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    bpmn_xml = bpmn_xml.replace(
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
    ).replace(
        '<bpmn:serviceTask id="Task_prepare" name="Prepare Review">\n'
        "      <bpmn:extensionElements>",
        '<bpmn:serviceTask id="Task_prepare" name="Prepare Review">\n'
        "      <bpmn:extensionElements>"
        "<m8flow:manualRetries>1</m8flow:manualRetries>",
        1,
    )
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-manual-retry-concurrent",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
                properties_json={"lane_owners": {"Operations": [user.username]}},
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "concurrent"},
                ),
            )
    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    failed_workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_task = failed_workflow.get_tasks(state=TaskState.ERROR)[0]
    session.commit()

    first_entered = Event()
    second_started = Event()
    release_first = Event()
    active_calls = 0
    maximum_active_calls = 0
    active_lock = Lock()
    original_execute = connector.execute

    def blocking_execute(request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        nonlocal active_calls, maximum_active_calls
        if request.operation_id == "demo/PrepareReview":
            with active_lock:
                active_calls += 1
                maximum_active_calls = max(maximum_active_calls, active_calls)
            first_entered.set()
            if not release_first.wait(timeout=10):
                raise TimeoutError("concurrent retry test did not release first call")
            with active_lock:
                active_calls -= 1
        return original_execute(request)

    connector.execute = blocking_execute  # type: ignore[method-assign]

    def invoke_retry() -> str:
        from m8flow_core.db import build_session_factory

        worker_session = build_session_factory(session.get_bind())()
        try:
            with api.service_task_registry_scope(registry):
                try:
                    result = api.retry_failed_task(
                        worker_session,
                        tenant_id=tenant.id,
                        process_instance_id=process_instance.id,
                        task_run_id=str(failed_task.id),
                        user_id=user.id,
                        commit_attempt=commit_attempt,
                    )
                    worker_session.commit()
                    return str(result.status)
                except Exception as exc:
                    worker_session.rollback()
                    return type(exc).__name__
        finally:
            worker_session.close()

    def invoke_second_retry() -> str:
        second_started.set()
        return invoke_retry()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(invoke_retry)
        assert first_entered.wait(timeout=10)
        second = pool.submit(invoke_second_retry)
        assert second_started.wait(timeout=10)
        release_first.set()
        first_result = first.result(timeout=15)
        second_result = second.result(timeout=15)

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    assert first_result == api.ProcessInstanceStatus.error
    assert second_result == api.TaskRetryLimitExceededError.__name__
    assert maximum_active_calls == 1
    assert len(attempts) == 1


@pytest.mark.parametrize("session_factory_begin", [False, True])
def test_commit_attempt_rejects_managed_transaction_context_before_committing(
    engine, session_factory_begin: bool
) -> None:
    from m8flow_core.db import build_session_factory

    def assert_rejected(managed_session: Session) -> None:
        with pytest.raises(api.ValidationError, match="transaction context manager"):
            api.retry_failed_task(
                managed_session,
                tenant_id="retry-context-manager-test",
                process_instance_id=1,
                task_run_id="00000000-0000-0000-0000-000000000001",
                user_id=1,
                commit_attempt=True,
            )
        assert managed_session.execute(text("SELECT 1")).scalar_one() == 1

    if session_factory_begin:
        with build_session_factory(engine).begin() as managed_session:
            assert_rejected(managed_session)
    else:
        with Session(bind=engine) as managed_session:
            with managed_session.begin():
                assert_rejected(managed_session)


@pytest.mark.parametrize(("retry_limit", "allowed_attempts"), [("0", 0), (None, 3)])
def test_manual_retry_zero_and_default_limits_are_enforced(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    retry_limit: str | None,
    allowed_attempts: int,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    if retry_limit is not None:
        bpmn_xml = bpmn_xml.replace(
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
            'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
        ).replace(
            "<bpmn:extensionElements>",
            "<bpmn:extensionElements>"
            f"<m8flow:manualRetries>{retry_limit}</m8flow:manualRetries>",
            1,
        )
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier=f"service-task-manual-retry-limit-{retry_limit}",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
            ),
        )
        from m8flow_core.services import workflow_runtime

        serialize_checkpoint = workflow_runtime._serialize_task_retry_checkpoint
        serialized_checkpoints = 0

        def count_serialized_checkpoints(task):
            nonlocal serialized_checkpoints
            serialized_checkpoints += 1
            return serialize_checkpoint(task)

        monkeypatch.setattr(
            workflow_runtime,
            "_serialize_task_retry_checkpoint",
            count_serialized_checkpoints,
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "retry limit"},
                ),
            )
        assert serialized_checkpoints == (0 if retry_limit == "0" else 1)
        process_instance = api.execute_query(
            session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
        )[0]
        failed_task = _restore_workflow(process_instance.workflow_state_json).get_tasks(
            state=TaskState.ERROR
        )[0]
        availability_query = api.GetTaskRetryAvailabilityQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        )
        from m8flow_core.services import task_retries

        original_task_retry_usage = task_retries._task_retry_usage
        usage_lookups = 0

        def count_task_retry_usage(*args, **kwargs):
            nonlocal usage_lookups
            usage_lookups += 1
            return original_task_retry_usage(*args, **kwargs)

        monkeypatch.setattr(task_retries, "_task_retry_usage", count_task_retry_usage)
        availability = api.execute_query(session, availability_query)
        assert usage_lookups == 0
        assert availability.available is (allowed_attempts > 0)
        assert availability.attempt_limit == allowed_attempts
        assert availability.attempts_used == 0
        assert availability.attempts_remaining == allowed_attempts
        if allowed_attempts == 0:
            assert (
                availability.reason
                == api.TaskRetryUnavailableReason.retry_limit_reached
            )
        for _ in range(allowed_attempts):
            retried = api.execute_command(
                session,
                api.RetryFailedTaskCommand(
                    tenant_id=tenant.id,
                    process_instance_id=process_instance.id,
                    task_run_id=str(failed_task.id),
                    user_id=user.id,
                ),
            )
            assert retried.status == api.ProcessInstanceStatus.error
        availability = api.execute_query(session, availability_query)
        assert availability.available is False
        assert availability.reason == api.TaskRetryUnavailableReason.retry_limit_reached
        assert availability.attempt_limit == allowed_attempts
        assert availability.attempts_used == allowed_attempts
        assert availability.attempts_remaining == 0
        assert [attempt.outcome for attempt in availability.attempts] == [
            "failed"
        ] * allowed_attempts
        with pytest.raises(api.TaskRetryLimitExceededError):
            api.execute_command(
                session,
                api.RetryFailedTaskCommand(
                    tenant_id=tenant.id,
                    process_instance_id=process_instance.id,
                    task_run_id=str(failed_task.id),
                    user_id=user.id,
                ),
            )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    assert len(attempts) == allowed_attempts


def test_manual_retry_allowance_is_per_multi_instance_task_run(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    bpmn_xml = (
        bpmn_xml.replace(
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
            'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
        )
        .replace(
            "<bpmn:extensionElements>",
            "<bpmn:extensionElements><m8flow:manualRetries>1</m8flow:manualRetries>",
            1,
        )
        .replace(
            "</bpmn:serviceTask>",
            '<bpmn:multiInstanceLoopCharacteristics isSequential="true">'
            "<bpmn:loopCardinality>2</bpmn:loopCardinality>"
            "</bpmn:multiInstanceLoopCharacteristics></bpmn:serviceTask>",
            1,
        )
    )
    execute_count = 0
    original_execute = connector.execute

    def fail_first_execution_of_each_loop_run(
        request: api.ServiceTaskRequest,
    ) -> api.ServiceTaskResult:
        nonlocal execute_count
        if request.operation_id == "demo/PrepareReview":
            execute_count += 1
            if execute_count in {1, 3}:
                raise RuntimeError("failed this multi-instance run")
        return original_execute(request)

    connector.execute = fail_first_execution_of_each_loop_run  # type: ignore[method-assign]
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-manual-retry-multi-instance",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "multi-instance"},
                ),
            )
        process_instance = api.execute_query(
            session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
        )[0]
        restored = _restore_workflow(process_instance.workflow_state_json)
        first_failed_task = _all_failed_task_runs(restored)[0]
        first_retry = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(first_failed_task.id),
                user_id=user.id,
            ),
        )
        assert first_retry.status == api.ProcessInstanceStatus.error
        restored = _restore_workflow(process_instance.workflow_state_json)
        second_failed_task = _all_failed_task_runs(restored)[0]
        assert second_failed_task.id != first_failed_task.id
        second_retry = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(second_failed_task.id),
                user_id=user.id,
            ),
        )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    assert second_retry.status == api.ProcessInstanceStatus.user_input_required
    assert {attempt.task_run_id for attempt in attempts} == {
        str(first_failed_task.id),
        str(second_failed_task.id),
    }
    assert [attempt.attempt_number for attempt in attempts] == [1, 1]


@pytest.mark.parametrize("value", ["-1", "1.5", "abc", "", "9" * 5_000])
def test_manual_retry_extension_rejects_invalid_values(value: str) -> None:
    source = (
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:m8flow="urn:m8flow:bpmn:extensions"><bpmn:process id="p">'
        '<bpmn:serviceTask id="s"><bpmn:extensionElements>'
        f"<m8flow:manualRetries>{value}</m8flow:manualRetries>"
        "</bpmn:extensionElements></bpmn:serviceTask></bpmn:process></bpmn:definitions>"
    )
    with pytest.raises(api.ValidationError, match="non-negative integer"):
        api.validate_manual_retry_bpmn(source)


def test_manual_retry_extension_absence_uses_default() -> None:
    source = (
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">'
        '<bpmn:process id="p"><bpmn:serviceTask id="s"/></bpmn:process>'
        "</bpmn:definitions>"
    )
    api.validate_manual_retry_bpmn(source)
    assert api.DEFAULT_MANUAL_RETRIES == 3
    from m8flow_core.services.manual_task_retries import manual_retry_limit_for_task

    assert manual_retry_limit_for_task(source, "s") == 3
    zero_override = source.replace(
        '<bpmn:serviceTask id="s"/>',
        '<bpmn:serviceTask id="s"><bpmn:extensionElements>'
        "<m8flow:manualRetries>0</m8flow:manualRetries>"
        "</bpmn:extensionElements></bpmn:serviceTask>",
    ).replace(
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">',
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:m8flow="urn:m8flow:bpmn:extensions">',
    )
    assert manual_retry_limit_for_task(zero_override, "s") == 0


def test_manual_retry_requires_error_process_state(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="script_retry" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>2</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>raise RuntimeError('script failed')</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="script-task-manual-retry",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )
    with pytest.raises(Exception, match="script failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )
    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    failed_workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_task = failed_workflow.get_tasks(state=TaskState.ERROR)[0]
    failure_events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert [
        event.task_guid for event in failure_events if event.event_type == "task_failed"
    ] == [str(failed_task.id)]
    # Initialization already records the runtime failure on the instance. Put
    # the instance back into a non-error lifecycle state to exercise this
    # command precondition before explicitly erroring it below.
    process_instance.status = api.ProcessInstanceStatus.running.value
    session.flush()
    with pytest.raises(api.RetryInstanceStateError):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
            ),
        )
    assert session.scalar(select(TaskRetryAttemptModel.id)) is None
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )
    with pytest.raises(api.InvalidStateError, match="RetryFailedTaskCommand"):
        api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                user_id=user.id,
            ),
        )
    with pytest.raises(api.InvalidStateError, match="RetryFailedTaskCommand"):
        api.execute_command(
            session,
            api.ScheduleProcessInstanceRetryCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                user_id=user.id,
                retry_at=datetime.now(UTC),
            ),
        )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.process_instance_id == process_instance.id,
                SchedulerJobModel.job_type == "process_retry",
            )
        )
        is None
    )
    legacy_due_at = datetime.now(UTC)
    session.add(
        SchedulerJobModel(
            m8f_tenant_id=tenant.id,
            job_key=f"process_retry|pi:{process_instance.id}",
            job_type="process_retry",
            process_instance_id=process_instance.id,
            run_at=legacy_due_at,
            payload_json={"requested_by_user_id": user.id},
            updated_at=legacy_due_at,
            created_at=legacy_due_at,
        )
    )
    session.flush()
    assert api.run_due_scheduler_jobs(session, now=legacy_due_at) == 1
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.process_instance_id == process_instance.id,
                SchedulerJobModel.job_type == "process_retry",
            )
        )
        is None
    )
    assert process_instance.status == api.ProcessInstanceStatus.error
    retry_events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert [event.event_type for event in retry_events] == [
        event.event_type for event in failure_events
    ] + [api.ProcessLifecycleEventType.process_instance_error.value]
    import m8flow_core.services.task_retries as task_retry_service

    restore_workflow = task_retry_service._restore_workflow
    restore_calls = 0

    def fail_after_reservation(serialized_state: str, **kwargs):
        nonlocal restore_calls
        restore_calls += 1
        if restore_calls == 2:
            raise RuntimeError("forced checkpoint restore failure")
        return restore_workflow(serialized_state, **kwargs)

    monkeypatch.setattr(task_retry_service, "_restore_workflow", fail_after_reservation)
    first_attempt = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )
    assert first_attempt.status == api.ProcessInstanceStatus.error
    attempt_rows = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    assert len(attempt_rows) == 1
    assert attempt_rows[0].outcome == "failed"
    assert attempt_rows[0].failure_message == "forced checkpoint restore failure"
    monkeypatch.undo()

    retried = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )
    attempt = session.scalar(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    )
    assert retried.id == process_instance.id
    assert retried.status == api.ProcessInstanceStatus.error
    assert attempt is not None
    assert attempt.outcome == "failed"
    assert attempt.failure_type == "RuntimeError"
    with pytest.raises(api.TaskRetryLimitExceededError):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                # UUID accepts uppercase text too; the limit must still be
                # keyed by the canonical task-run UUID.
                task_run_id=str(failed_task.id).upper(),
                user_id=user.id,
            ),
        )
    assert (
        len(
            session.scalars(
                select(TaskRetryAttemptModel).where(
                    TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
                    TaskRetryAttemptModel.process_instance_id == process_instance.id,
                )
            ).all()
        )
        == 2
    )


def test_failed_script_task_retry_can_succeed_and_advance_process(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="script_retry_success" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>script_succeeded = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="script-task-manual-retry-success",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_first_script_execution(script_engine, task, script, external_context=None):
        nonlocal calls
        if calls == 0:
            calls += 1
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_script_execution)
    with pytest.raises(Exception, match="script failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    failed_workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_task = failed_workflow.get_tasks(state=TaskState.ERROR)[0]
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )

    from m8flow_core.services import task_retries

    original_lock_process_instance = task_retries._lock_process_instance
    lock_calls = 0

    def fail_second_instance_lock(*args: Any, **kwargs: Any):
        nonlocal lock_calls
        lock_calls += 1
        if lock_calls == 2:
            raise OperationalError(
                "UPDATE process_instance", {}, RuntimeError("lock timeout")
            )
        return original_lock_process_instance(*args, **kwargs)

    monkeypatch.setattr(
        task_retries, "_lock_process_instance", fail_second_instance_lock
    )
    with pytest.raises(OperationalError, match="lock timeout"):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
                commit_attempt=True,
            ),
        )
    assert calls == 1
    assert (
        session.scalar(
            select(TaskRetryAttemptModel.id).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
                TaskRetryAttemptModel.process_instance_id == process_instance.id,
            )
        )
        is None
    )
    events_before_retry = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert not any(
        event.event_type == api.ProcessLifecycleEventType.process_instance_retried.value
        for event in events_before_retry
    )
    monkeypatch.setattr(
        task_retries, "_lock_process_instance", original_lock_process_instance
    )

    retried = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )

    attempt = session.scalar(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(failed_task.id),
        )
    )
    completed_workflow = _restore_workflow(retried.workflow_state_json)
    assert attempt is not None
    assert attempt.outcome == "succeeded", attempt.failure_message
    assert retried.status == api.ProcessInstanceStatus.complete
    assert retried.ended_at is not None
    assert completed_workflow.data["script_succeeded"] is True
    assert not completed_workflow.get_tasks(state=TaskState.ERROR)
    assert attempt.attempt_number == 1


def test_script_failure_after_manual_task_completion_is_retryable(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    from m8flow_core.services.workflow_runtime import runtime_tasks

    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="retry_after_manual_task" isExecutable="true">
        <bpmn:laneSet><bpmn:lane id="reviewLane" name="Review">
          <bpmn:flowNodeRef>review</bpmn:flowNodeRef>
        </bpmn:lane></bpmn:laneSet>
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review"/>
        <bpmn:userTask id="review" name="Review"/>
        <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>script_succeeded = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f3" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="retry-script-after-manual-task",
            user_id=user.id,
            source_bpmn_xml=source,
            properties_json={"lane_owners": {"Review": [user.username]}},
        ),
    )
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
        ),
    )
    pending = api.execute_query(
        session, api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id)
    )
    assert len(pending) == 1
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id, work_item_id=pending[0].id, user_id=user.id
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_first_execution(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("downstream script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_execution)
    with pytest.raises(Exception, match="downstream script failed"):
        api.execute_command(
            session,
            api.CompleteTaskCommand(
                tenant_id=tenant.id,
                work_item_id=pending[0].id,
                user_id=user.id,
            ),
        )

    failed_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    failed_workflow = _restore_workflow(failed_instance.workflow_state_json)
    failed_script = next(
        task
        for task in runtime_tasks(failed_workflow, state=TaskState.ERROR)
        if task.task_spec.bpmn_id == "script"
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert failed_instance.status == api.ProcessInstanceStatus.error
    assert [event.event_type for event in events] == [
        api.ProcessLifecycleEventType.process_instance_created.value,
        api.TaskEventType.task_claimed.value,
        api.TaskEventType.task_completed.value,
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
    ]
    assert [
        event.task_guid
        for event in events
        if event.event_type == api.TaskEventType.task_failed.value
    ] == [str(failed_script.id)]
    retry_availability_query = api.GetTaskRetryAvailabilityQuery(
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        task_run_id=str(failed_script.id),
        user_id=user.id,
    )
    availability = api.execute_query(session, retry_availability_query)
    assert availability.available is True
    assert availability.reason is None
    assert availability.attempt_limit == 1
    assert availability.attempts_used == 0
    assert availability.attempts_remaining == 1
    assert availability.attempts == ()

    from m8flow_core.services import task_retries

    multiple_failed_workflow = _restore_workflow(failed_instance.workflow_state_json)
    second_failed_task = next(
        task
        for task in multiple_failed_workflow.get_tasks()
        if task.id != failed_script.id
    )
    second_failed_task._set_state(TaskState.ERROR)
    with monkeypatch.context() as patch_context:
        patch_context.setattr(
            task_retries,
            "_restore_workflow",
            lambda _serialized: multiple_failed_workflow,
        )
        availability = api.execute_query(session, retry_availability_query)
        assert availability.available is False
        assert (
            availability.reason == api.TaskRetryUnavailableReason.multiple_failed_runs
        )
        assert availability.attempt_limit == 1
        assert availability.attempts_used == 0
        assert availability.attempts_remaining == 1

    assert any(
        task.task_spec.bpmn_id == "review" and task.state == TaskState.COMPLETED
        for task in runtime_tasks(failed_workflow)
    )

    retried = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_script.id),
            user_id=user.id,
        ),
    )
    retried_workflow = _restore_workflow(retried.workflow_state_json)
    assert retried.status == api.ProcessInstanceStatus.complete
    assert retried_workflow.data["script_succeeded"] is True
    assert calls == 2
    history = api.execute_query(session, retry_availability_query)
    assert history.available is False
    assert history.reason == api.TaskRetryUnavailableReason.process_not_in_error
    assert history.attempt_limit == 1
    assert history.attempts_used == 1
    assert history.attempts_remaining == 0
    assert len(history.attempts) == 1
    assert history.attempts[0].outcome == "succeeded"
    assert history.attempts[0].failure_type is None


def test_script_failure_completion_committed_before_session_scope_rollback(
    engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="retry_after_manual_task" isExecutable="true">
        <bpmn:laneSet><bpmn:lane id="reviewLane" name="Review">
          <bpmn:flowNodeRef>review</bpmn:flowNodeRef>
        </bpmn:lane></bpmn:laneSet>
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review"/>
        <bpmn:userTask id="review" name="Review"/>
        <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>script_succeeded = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f3" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    with session_scope(engine) as seed_session:
        tenant, user = _seed_tenant_and_admin(seed_session)
        definition = api.execute_command(
            seed_session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="retry-script-after-manual-task-session-scope",
                user_id=user.id,
                source_bpmn_xml=source,
                properties_json={"lane_owners": {"Review": [user.username]}},
            ),
        )
        process_instance = api.execute_command(
            seed_session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )
        pending = api.execute_query(
            seed_session,
            api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
        )
        assert len(pending) == 1
        api.execute_command(
            seed_session,
            api.ClaimTaskCommand(
                tenant_id=tenant.id,
                work_item_id=pending[0].id,
                user_id=user.id,
            ),
        )
        tenant_id = tenant.id
        user_id = user.id
        process_instance_id = process_instance.id
        work_item_id = pending[0].id

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_first_execution(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("downstream script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_execution)
    with pytest.raises(WorkflowTaskException, match="downstream script failed"):
        with session_scope(engine) as runtime_session:
            try:
                api.execute_command(
                    runtime_session,
                    api.CompleteTaskCommand(
                        tenant_id=tenant_id,
                        work_item_id=work_item_id,
                        user_id=user_id,
                    ),
                )
            except WorkflowTaskException:
                # Preserve completion and the retryable script failure before
                # re-raising through a host scope that rolls back on exceptions.
                runtime_session.commit()
                raise

    with session_scope(engine) as verification_session:
        process_instance = api.execute_query(
            verification_session,
            api.GetProcessInstanceQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )
        events = api.execute_query(
            verification_session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
            ),
        )
        pending_after_failure = api.execute_query(
            verification_session,
            api.GetPendingTasksQuery(tenant_id=tenant_id, user_id=user_id),
        )
        assert process_instance.status == api.ProcessInstanceStatus.error
        assert pending_after_failure == []
        assert [event.event_type for event in events][-3:] == [
            api.TaskEventType.task_completed.value,
            api.TaskEventType.task_failed.value,
            api.ProcessLifecycleEventType.process_instance_error.value,
        ]
        failed_script = next(
            event
            for event in events
            if event.event_type == api.TaskEventType.task_failed.value
        )
        failed_task_run_id = failed_script.task_guid
        assert failed_task_run_id is not None

    with session_scope(engine) as retry_session:
        retried = api.execute_command(
            retry_session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
                task_run_id=failed_task_run_id,
                user_id=user_id,
            ),
        )
        assert retried.status == api.ProcessInstanceStatus.complete
    assert calls == 2


def test_script_task_retry_failure_is_persisted_for_another_attempt(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="script_retry_repeated_failure" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>2</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>script_run_count = script_run_count + 1</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="script-task-manual-retry-repeated-failure",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_twice(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError(f"script run {calls} failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_twice)
    with pytest.raises(Exception, match="script run 1 failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                submission_metadata={"script_run_count": 0},
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    workflow = _restore_workflow(process_instance.workflow_state_json)
    failed_task = workflow.get_tasks(state=TaskState.ERROR)[0]
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )

    first_retry = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )
    failed_retry_workflow = _restore_workflow(first_retry.workflow_state_json)
    assert first_retry.status == api.ProcessInstanceStatus.error
    retried_failed_task = failed_retry_workflow.get_tasks(state=TaskState.ERROR)[0]
    assert retried_failed_task.id == failed_task.id
    assert failed_retry_workflow.data["script_run_count"] == 0
    events_after_failure = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    failed_event_guids = [
        event.task_guid
        for event in events_after_failure
        if event.event_type == api.TaskEventType.task_failed.value
    ]
    assert failed_event_guids == [str(failed_task.id), str(failed_task.id)]

    second_retry = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )
    attempts = session.scalars(
        select(TaskRetryAttemptModel)
        .where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(failed_task.id),
        )
        .order_by(TaskRetryAttemptModel.attempt_number)
    ).all()
    completed_workflow = _restore_workflow(second_retry.workflow_state_json)
    assert second_retry.status == api.ProcessInstanceStatus.complete
    assert completed_workflow.data["script_run_count"] == 1
    assert not completed_workflow.get_tasks(state=TaskState.ERROR)
    assert [(attempt.attempt_number, attempt.outcome) for attempt in attempts] == [
        (1, "failed"),
        (2, "succeeded"),
    ]
    assert calls == 3


@pytest.mark.parametrize(
    ("database_error", "expected_exception", "message"),
    [
        pytest.param(
            True,
            SQLAlchemyError,
            "table_that_does_not_exist",
            id="database-error",
        ),
        pytest.param(False, RuntimeError, "unexpected runtime bug", id="runtime-bug"),
    ],
)
def test_manual_retry_propagates_unexpected_errors_after_workflow_advance(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    database_error: bool,
    expected_exception: type[Exception],
    message: str,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="script_retry_database_error" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:script>script_succeeded = True</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="script-retry-database-error",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_once(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("initial script failure")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_once)
    with pytest.raises(Exception, match="initial script failure"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    failed_task = _restore_workflow(process_instance.workflow_state_json).get_tasks(
        state=TaskState.ERROR
    )[0]
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )

    import m8flow_core.services.workflow_runtime as workflow_runtime

    def fail_database_operation(*args, **kwargs):
        if database_error:
            session.execute(text("SELECT * FROM table_that_does_not_exist"))
        raise RuntimeError("unexpected runtime bug")

    monkeypatch.setattr(
        workflow_runtime, "_sync_inactive_work_items", fail_database_operation
    )
    with pytest.raises(expected_exception, match=message):
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
            ),
        )
    session.rollback()


def test_failed_standard_loop_task_retry_advances_remaining_iterations(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="standard_loop_retry" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:standardLoopCharacteristics loopMaximum="2"/>
          <bpmn:script>loop_run_count = loop_run_count + 1</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="standard-loop-task-manual-retry",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_first_script_execution(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("first loop run failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_script_execution)
    with pytest.raises(Exception, match="first loop run failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                submission_metadata={"loop_run_count": 0},
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    failed_workflow = _restore_workflow(process_instance.workflow_state_json)
    pending = [failed_workflow.task_tree]
    all_tasks = []
    task_details = []
    while pending:
        task = pending.pop()
        all_tasks.append(task)
        task_details.append(
            (type(task.task_spec).__name__, task.task_spec.bpmn_id, task.state)
        )
        pending.extend(task.children)
    failed_tasks = [task for task in all_tasks if task.state == TaskState.ERROR]
    assert failed_tasks, task_details
    failed_task = failed_tasks[0]
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )

    retried = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )

    attempt = session.scalar(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(failed_task.id),
        )
    )
    completed_workflow = _restore_workflow(retried.workflow_state_json)
    script_runs = [
        task
        for task in completed_workflow.get_tasks()
        if type(task.task_spec).__name__ == "ScriptTask"
        and task.task_spec.bpmn_id == "script"
    ]
    assert retried.status == api.ProcessInstanceStatus.complete
    assert completed_workflow.data["loop_run_count"] == 2
    assert len(script_runs) == 2
    assert len({task.id for task in script_runs}) == 2
    assert all(task.state == TaskState.COMPLETED for task in script_runs)
    assert attempt is not None
    assert attempt.outcome == "succeeded"
    assert attempt.attempt_number == 1
    assert calls == 3


def test_failed_later_loop_iteration_is_persisted_for_a_second_retry(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    from m8flow_core.services.workflow_runtime import runtime_tasks

    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="standard_loop_retry_later_failure" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="script"/>
        <bpmn:scriptTask id="script"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:standardLoopCharacteristics loopMaximum="2"/>
          <bpmn:script>loop_run_count = loop_run_count + 1</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f2" sourceRef="script" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="standard-loop-task-manual-retry-later-failure",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_first_and_later_run(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls in {1, 3}:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError(f"script run {calls} failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_and_later_run)
    with pytest.raises(Exception, match="script run 1 failed"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                submission_metadata={"loop_run_count": 0},
            ),
        )

    process_instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    initial_workflow = _restore_workflow(process_instance.workflow_state_json)
    initial_failed_task = runtime_tasks(initial_workflow, state=TaskState.ERROR)[0]
    api.error_process_instance(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        user_id=user.id,
    )

    first_retry = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(initial_failed_task.id),
            user_id=user.id,
        ),
    )
    first_attempt = session.scalar(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(initial_failed_task.id),
        )
    )
    workflow_after_retry_failure = _restore_workflow(first_retry.workflow_state_json)
    later_failed_task = runtime_tasks(
        workflow_after_retry_failure, state=TaskState.ERROR
    )[0]
    assert later_failed_task.id != initial_failed_task.id
    assert first_retry.status == api.ProcessInstanceStatus.error
    assert first_attempt is not None
    assert first_attempt.outcome == "succeeded"
    assert [
        event.task_guid
        for event in api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant.id, process_instance_id=process_instance.id
            ),
        )
        if event.event_type == api.TaskEventType.task_failed.value
    ][-1] == str(later_failed_task.id)

    second_retry = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            task_run_id=str(later_failed_task.id),
            user_id=user.id,
        ),
    )
    second_attempt = session.scalar(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
            TaskRetryAttemptModel.task_run_id == str(later_failed_task.id),
        )
    )
    completed_workflow = _restore_workflow(second_retry.workflow_state_json)
    assert second_retry.status == api.ProcessInstanceStatus.complete
    assert second_attempt is not None
    assert second_attempt.outcome == "succeeded"
    assert completed_workflow.data["loop_run_count"] == 2
    assert not runtime_tasks(completed_workflow, state=TaskState.ERROR)
    assert calls == 4


def test_failed_standard_loop_service_task_retry_advances_remaining_iterations(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    connector = DemoServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    bpmn_xml = (
        bpmn_xml.replace(
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
            'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core" '
            'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
        )
        .replace(
            "<bpmn:extensionElements>",
            "<bpmn:extensionElements><m8flow:manualRetries>1</m8flow:manualRetries>",
            1,
        )
        .replace(
            "</bpmn:serviceTask>",
            '<bpmn:standardLoopCharacteristics loopMaximum="2"/></bpmn:serviceTask>',
            1,
        )
    )
    execute_count = 0
    original_execute = connector.execute

    def fail_first_execution(
        request: api.ServiceTaskRequest,
    ) -> api.ServiceTaskResult:
        nonlocal execute_count
        execute_count += 1
        if execute_count in {1, 3}:
            raise RuntimeError(f"loop run {execute_count} failed")
        return original_execute(request)

    connector.execute = fail_first_execution  # type: ignore[method-assign]
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="standard-loop-service-task-manual-retry",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
                properties_json={"lane_owners": {"Operations": [user.username]}},
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "standard-loop"},
                ),
            )

        process_instance = api.execute_query(
            session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
        )[0]
        failed_workflow = _restore_workflow(process_instance.workflow_state_json)
        failed_tasks = _all_failed_task_runs(failed_workflow)
        assert len(failed_tasks) == 1
        failed_task = failed_tasks[0]
        failure_events = api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant.id, process_instance_id=process_instance.id
            ),
        )
        assert [
            event.task_guid
            for event in failure_events
            if event.event_type == api.TaskEventType.task_failed.value
        ] == [str(failed_task.id)]
        first_retry = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(failed_task.id),
                user_id=user.id,
            ),
        )
        assert first_retry.status == api.ProcessInstanceStatus.error
        second_failed_tasks = _all_failed_task_runs(
            _restore_workflow(first_retry.workflow_state_json)
        )
        assert len(second_failed_tasks) == 1
        second_failed_task = second_failed_tasks[0]
        assert second_failed_task.id != failed_task.id
        second_failure_events = api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant.id, process_instance_id=process_instance.id
            ),
        )
        assert [
            event.task_guid
            for event in second_failure_events
            if event.event_type == api.TaskEventType.task_failed.value
        ] == [str(failed_task.id), str(second_failed_task.id)]
        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=str(second_failed_task.id),
                user_id=user.id,
            ),
        )

    attempts = session.scalars(
        select(TaskRetryAttemptModel).where(
            TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
            TaskRetryAttemptModel.process_instance_id == process_instance.id,
        )
    ).all()
    completed_workflow = _restore_workflow(retried.workflow_state_json)
    service_runs = [
        task
        for task in completed_workflow.get_tasks()
        if type(task.task_spec).__name__ == "ServiceTask"
        and task.task_spec.bpmn_id == "Task_prepare"
    ]
    assert retried.status == api.ProcessInstanceStatus.user_input_required
    assert len(service_runs) == 2
    assert len({task.id for task in service_runs}) == 2
    assert all(task.state == TaskState.COMPLETED for task in service_runs)
    attempts_by_task_run = {attempt.task_run_id: attempt for attempt in attempts}
    assert set(attempts_by_task_run) == {
        str(failed_task.id),
        str(second_failed_task.id),
    }
    assert all(attempt.outcome == "succeeded" for attempt in attempts)
    assert all(attempt.attempt_number == 1 for attempt in attempts)
    assert execute_count == 4


def test_scheduled_retry_reruns_failed_service_task(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-scheduled-retry",
                user_id=user.id,
                bpmn_name="Service Task Runtime Scheduled Retry POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "scheduled-retry"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )

    process_instance = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )[0]
    api.execute_command(
        session,
        api.ScheduleProcessInstanceRetryCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            user_id=user.id,
            retry_at=datetime.fromtimestamp(40, UTC),
            scheduled_at=datetime.fromtimestamp(30, UTC),
        ),
    )
    connector.fail_operation_id = None

    with api.service_task_registry_scope(registry):
        processed_count = api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(40, UTC),
            worker_id="service-task-retry-worker",
            tenant_id=tenant.id,
        )

    refreshed_process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )

    assert processed_count == 1
    assert (
        refreshed_process_instance.status
        == api.ProcessInstanceStatus.user_input_required
    )
    assert refreshed_process_instance.ended_at is None
    assert len(pending_tasks) == 1
    assert pending_tasks[0].task_name == "Task_review"
    assert [request.operation_id for request in connector.recorded_requests] == [
        "demo/PrepareReview"
    ]
    assert connector.recorded_requests[0].parameters == {
        "submission_message": "scheduled-retry"
    }
    assert [event.event_type for event in events] == [
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
        api.ProcessLifecycleEventType.process_instance_retried.value,
    ]


def test_failed_scheduled_retry_keeps_scheduler_job_available_for_retry(
    session: Session,
) -> None:
    tenant, user = _seed_tenant_and_admin(session)
    bpmn_xml = SERVICE_TASK_RUNTIME_BPMN_PATH.read_text(encoding="utf-8")
    connector = DemoServiceTaskConnector(fail_operation_id="demo/PrepareReview")
    registry = api.ServiceTaskRegistry(connectors=(connector,))

    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="service-task-runtime-poc-scheduled-retry-failure",
                user_id=user.id,
                bpmn_name="Service Task Runtime Scheduled Retry Failure POC",
                source_bpmn_xml=bpmn_xml,
                properties_json={
                    "lane_owners": {"Operations": [user.username]},
                },
                created_at=datetime.fromtimestamp(10, UTC),
                updated_at=datetime.fromtimestamp(10, UTC),
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    submission_metadata={"submission_message": "scheduled-retry"},
                    started_at=datetime.fromtimestamp(20, UTC),
                ),
            )

    process_instance = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )[0]
    scheduler_job = api.execute_command(
        session,
        api.ScheduleProcessInstanceRetryCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            user_id=user.id,
            retry_at=datetime.fromtimestamp(40, UTC),
            scheduled_at=datetime.fromtimestamp(30, UTC),
        ),
    )

    with api.service_task_registry_scope(registry):
        with pytest.raises(api.ServiceTaskExecutionError):
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(40, UTC),
                worker_id="service-task-retry-worker",
                tenant_id=tenant.id,
            )

    session.expire_all()
    refreshed_process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    persisted_scheduler_job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.id == scheduler_job.id,
        )
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )

    assert refreshed_process_instance.status == api.ProcessInstanceStatus.error
    assert persisted_scheduler_job is not None
    assert persisted_scheduler_job.job_key == scheduler_job.job_key
    assert persisted_scheduler_job.locked_by is None
    assert persisted_scheduler_job.locked_at is None
    assert [event.event_type for event in events] == [
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
        api.TaskEventType.task_failed.value,
        api.ProcessLifecycleEventType.process_instance_error.value,
    ]


def _seed_tenant_and_admin(
    session: Session,
) -> tuple[M8flowTenantModel, UserModel]:
    tenant = M8flowTenantModel(
        id="tenant-service-task-runtime",
        name="Tenant Service Task Runtime",
        slug="tenant-service-task-runtime",
    )
    user = UserModel(
        username="service-admin",
        email="service-admin@example.com",
        service="http://localhost:7002/realms/tenant-service-task-runtime",
        service_id="service-admin-keycloak",
        display_name="Service Admin",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=tenant.id,
        role_name=ROLE_ADMIN,
        user_ids=[user.id],
    )
    return tenant, user


def _all_failed_task_runs(workflow) -> list:
    tasks = []
    pending = [workflow.task_tree]
    while pending:
        task = pending.pop()
        if task.state == TaskState.ERROR:
            tasks.append(task)
        pending.extend(task.children)
    return tasks
