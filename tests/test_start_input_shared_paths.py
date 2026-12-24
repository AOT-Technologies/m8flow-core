#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from SpiffWorkflow.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services import workflow_runtime
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.workflow_engine import _restore_workflow

FIXTURES = Path(__file__).parent / "fixtures"
_DMN_RESUME_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"
  id="Definitions_dmn_resume" targetNamespace="urn:m8flow:dmn-resume">
  <bpmn:process id="dmn_resume" isExecutable="true">
    <bpmn:startEvent id="dmn_resume_start" />
    <bpmn:businessRuleTask id="dmn_resume_decision" name="Eligibility">
      <bpmn:extensionElements>
        <spiffworkflow:calledDecisionId>check_eligibility</spiffworkflow:calledDecisionId>
      </bpmn:extensionElements>
    </bpmn:businessRuleTask>
    <bpmn:userTask id="dmn_resume_review" name="Review" />
    <bpmn:endEvent id="dmn_resume_end" />
    <bpmn:sequenceFlow id="dmn_resume_flow_1" sourceRef="dmn_resume_start"
      targetRef="dmn_resume_decision" />
    <bpmn:sequenceFlow id="dmn_resume_flow_2" sourceRef="dmn_resume_decision"
      targetRef="dmn_resume_review" />
    <bpmn:sequenceFlow id="dmn_resume_flow_3" sourceRef="dmn_resume_review"
      targetRef="dmn_resume_end" />
  </bpmn:process>
</bpmn:definitions>
"""


def _deploy_and_start(
    session: Session,
    *,
    suffix: str,
    source: str,
    submission_metadata: dict[str, str] | None = None,
) -> tuple[ProcessInstanceModel, UserModel]:
    tenant = M8flowTenantModel(
        id=f"start-input-{suffix}",
        name=f"Start input {suffix}",
        slug=f"start-input-{suffix}",
    )
    user = UserModel(
        username=f"start-input-{suffix}",
        email=f"start-input-{suffix}@example.test",
        service=f"https://identity.example/realms/start-input-{suffix}",
        service_id=f"start-input-{suffix}",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier=f"start-input-{suffix}",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )
    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            submission_metadata=submission_metadata,
            start_input={"launch_value": {"typed": True}},
            start_key=f"start-input-{suffix}-key",
            start_caller_id="start-input-tests",
        ),
    )
    return result.instance, user


def _assert_start_input_saved(instance: ProcessInstanceModel) -> None:
    assert instance.workflow_state_json is not None
    workflow = _restore_workflow(instance.workflow_state_json)
    assert workflow.data["launch_value"] == {"typed": True}
    assert workflow.task_tree.data["launch_value"] == {"typed": True}


def _assert_script_observed_input(instance: ProcessInstanceModel) -> None:
    assert instance.workflow_state_json is not None
    workflow = _restore_workflow(instance.workflow_state_json)
    task = next(item for item in workflow.get_tasks() if item.task_spec.name == "after")
    assert task.data["observed"] is True


def test_keyed_start_input_reaches_script_after_signal_catch(session: Session) -> None:
    source = (
        (FIXTURES / "signal_waiting.bpmn")
        .read_text(encoding="utf-8")
        .replace("after_catch = True", 'observed = launch_value["typed"]')
    )
    instance, user = _deploy_and_start(
        session,
        suffix="signal-catch",
        source=source,
    )

    _assert_start_input_saved(instance)
    assert instance.status == api.ProcessInstanceStatus.waiting
    api.execute_command(
        session,
        api.PublishSignalCommand(
            tenant_id=instance.m8f_tenant_id,
            signal_name="Notice",
            user_id=user.id,
            occurrence_id="start-input-signal",
            published_at=datetime.now(UTC),
        ),
    )
    api.execute_command(
        session,
        api.RunSignalDeliveriesCommand(
            tenant_id=instance.m8f_tenant_id,
            now=datetime.now(UTC),
        ),
    )
    session.refresh(instance)
    assert instance.status == api.ProcessInstanceStatus.complete
    _assert_script_observed_input(instance)


def test_keyed_start_input_reaches_script_after_message_receive(
    session: Session,
) -> None:
    source = (FIXTURES / "message_waiting.bpmn").read_text(encoding="utf-8")
    source = (
        source.replace(
            '<endEvent id="end"/>',
            '<scriptTask id="after" scriptFormat="python">'
            '<script>observed = launch_value["typed"]</script></scriptTask>'
            '<endEvent id="end"/>',
        )
        .replace(
            'id="from_payment" sourceRef="payment_catch" targetRef="end"',
            'id="from_payment" sourceRef="payment_catch" targetRef="after"',
        )
        .replace(
            '    <correlationSubscription correlationKeyRef="tns:payment_key">',
            '    <sequenceFlow id="flow_after" sourceRef="after" targetRef="end" />\n'
            '    <correlationSubscription correlationKeyRef="tns:payment_key">',
        )
    )
    instance, user = _deploy_and_start(
        session,
        suffix="message-receive",
        source=source,
        submission_metadata={"case_number": "17", "region": "west"},
    )

    _assert_start_input_saved(instance)
    assert instance.status == api.ProcessInstanceStatus.waiting
    api.execute_command(
        session,
        api.CorrelateMessageCommand(
            tenant_id=instance.m8f_tenant_id,
            message_name="Payment received",
            user_id=user.id,
            delivery_id="start-input-payment",
            payload={"payment": {"caseNumber": 17, "region": "west"}},
        ),
    )
    session.refresh(instance)
    assert instance.status == api.ProcessInstanceStatus.complete
    _assert_script_observed_input(instance)


def test_interrupted_keyed_start_resume_uses_pinned_dmn_snapshot(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = M8flowTenantModel(
        id="start-input-dmn-resume",
        name="DMN resume",
        slug="start-input-dmn-resume",
    )
    user = UserModel(
        username="start-input-dmn-resume",
        email="start-input-dmn-resume@example.test",
        service="https://identity.example/realms/start-input-dmn-resume",
        service_id="start-input-dmn-resume",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    bpmn_xml = _DMN_RESUME_BPMN
    dmn_v1 = (FIXTURES / "check_eligibility.dmn").read_text(encoding="utf-8")
    dmn_v2 = dmn_v1.replace("<text>True</text>", "<text>False</text>")
    assert dmn_v2 != dmn_v1
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="dmn-resume",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
            source_dmn_xml=dmn_v1,
        ),
    )

    def stop_before_workflow_persistence(
        session: Session, *, process_instance_id: int, **_kwargs
    ) -> ProcessInstanceModel:
        return session.get(ProcessInstanceModel, process_instance_id)

    original_initializer = workflow_runtime.initialize_process_instance_workflow
    monkeypatch.setattr(
        workflow_runtime,
        "initialize_process_instance_workflow",
        stop_before_workflow_persistence,
    )
    first = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_input={"amount": 100},
            start_key="dmn-resume-key",
            start_caller_id="dmn-resume-host",
        ),
    )
    session.commit()
    instance = first.instance
    assert instance.workflow_state_json is None
    instance.execution_started_at = None
    session.commit()

    monkeypatch.setattr(
        workflow_runtime,
        "initialize_process_instance_workflow",
        original_initializer,
    )
    api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="dmn-resume",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
            source_dmn_xml=dmn_v2,
        ),
    )
    session.commit()

    repeated = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_input={"amount": 100},
            start_key="dmn-resume-key",
            start_caller_id="dmn-resume-host",
        ),
    )

    assert repeated.created is False
    assert repeated.instance.id == instance.id
    assert repeated.instance.status == api.ProcessInstanceStatus.user_input_required
    assert repeated.instance.workflow_state_json is not None
    workflow = _restore_workflow(repeated.instance.workflow_state_json)
    decision_task = next(
        task
        for task in workflow.get_tasks()
        if task.task_spec.name == "dmn_resume_decision"
    )
    review_task = next(
        task
        for task in workflow.get_tasks()
        if task.task_spec.name == "dmn_resume_review"
    )
    assert decision_task.data["is_eligible"] is True
    assert review_task.state == TaskState.READY
