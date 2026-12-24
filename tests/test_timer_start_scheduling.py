#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
import math
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.errors import (
    CallActivityResolutionError,
    StartKeyConflictError,
    ValidationError,
)
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.process_instance_metadata import ProcessInstanceMetadataModel
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services import cron_timers
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.workflow_engine import _restore_workflow
from m8flow_core.services.workflow_runtime import (
    _resume_interrupted_start,
    _sync_timer_start_scheduler_jobs_for_definition,
)

TIMER_START_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Start_Scheduling"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_start_scheduling" isExecutable="true">
    <bpmn:startEvent id="StartEvent_timer_start" name="StartEvent_timer_start">
      <bpmn:timerEventDefinition>
        <bpmn:timeDate
          xsi:type="bpmn:tFormalExpression">'2099-01-01T00:00:00+00:00'</bpmn:timeDate>
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:sequenceFlow
      id="Flow_1"
      sourceRef="StartEvent_timer_start"
      targetRef="Task_1"
    />
    <bpmn:userTask id="Task_1" name="Review Request" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_1" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
  </bpmn:process>
</bpmn:definitions>
"""

CRON_TIMER_START_BPMN = TIMER_START_BPMN.replace(
    '<bpmn:timeDate\n          xsi:type="bpmn:tFormalExpression">'
    "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>",
    '<bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'
    "'0 0/1 * * * ?'</bpmn:timeCycle>",
)


MIXED_MANUAL_TIMER_START_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Mixed_Timer_Start_Scheduling"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_mixed_timer_start_scheduling" isExecutable="true">
    <bpmn:startEvent id="ManualStart" />
    <bpmn:startEvent id="TimerStart">
      <bpmn:timerEventDefinition>
        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'R3/PT5M'</bpmn:timeCycle>
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:sequenceFlow
      id="ManualFlow"
      sourceRef="ManualStart"
      targetRef="ManualReview"
    />
    <bpmn:sequenceFlow
      id="TimerFlow"
      sourceRef="TimerStart"
      targetRef="TimerReview"
    />
    <bpmn:userTask id="ManualReview" name="Manual Review" />
    <bpmn:userTask id="TimerReview" name="Timer Review" />
    <bpmn:sequenceFlow
      id="ManualReviewFlow"
      sourceRef="ManualReview"
      targetRef="ManualEnd"
    />
    <bpmn:sequenceFlow
      id="TimerReviewFlow"
      sourceRef="TimerReview"
      targetRef="TimerEnd"
    />
    <bpmn:endEvent id="ManualEnd" />
    <bpmn:endEvent id="TimerEnd" />
  </bpmn:process>
</bpmn:definitions>
"""

MUTATING_START_INPUT_BPMN = MIXED_MANUAL_TIMER_START_BPMN.replace(
    '<bpmn:userTask id="ManualReview" name="Manual Review" />',
    '<bpmn:scriptTask id="ManualReview" scriptFormat="python">'
    '<bpmn:script>order["lines"][0]["qty"] = 99</bpmn:script>'
    "</bpmn:scriptTask>",
)

TIMER_AND_SIGNAL_START_BPMN = MIXED_MANUAL_TIMER_START_BPMN.replace(
    '<bpmn:startEvent id="ManualStart" />',
    '<bpmn:startEvent id="SignalStart">'
    '<bpmn:signalEventDefinition signalRef="Notice" />'
    "</bpmn:startEvent>",
).replace('sourceRef="ManualStart"', 'sourceRef="SignalStart"')
TIMER_AND_SIGNAL_START_BPMN = TIMER_AND_SIGNAL_START_BPMN.replace(
    "  <bpmn:process", '  <bpmn:signal id="Notice" name="Notice" />\n  <bpmn:process'
)

MULTI_PROCESS_START_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="MultiProcessStartDefinitions" targetNamespace="http://m8flow.example/start">
  <bpmn:collaboration id="StartCollaboration">
    <bpmn:participant id="FirstPool" processRef="FirstParticipant" />
    <bpmn:participant id="SecondPool" processRef="SecondParticipant" />
  </bpmn:collaboration>
  <bpmn:process id="FirstParticipant" isExecutable="true">
    <bpmn:startEvent id="FirstStart" />
    <bpmn:sequenceFlow id="FirstFlow" sourceRef="FirstStart" targetRef="FirstReview" />
    <bpmn:userTask id="FirstReview" name="First review" />
  </bpmn:process>
  <bpmn:process id="SecondParticipant" isExecutable="true">
    <bpmn:startEvent id="SecondStart" />
    <bpmn:sequenceFlow id="SecondFlow" sourceRef="SecondStart"
      targetRef="SecondObserve" />
    <bpmn:scriptTask id="SecondObserve" scriptFormat="python">
      <bpmn:script>observed = preserved["typed"]</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:sequenceFlow id="SecondReviewFlow" sourceRef="SecondObserve"
      targetRef="SecondReview" />
    <bpmn:userTask id="SecondReview" name="Second review" />
  </bpmn:process>
</bpmn:definitions>
"""

IDEMPOTENT_SCRIPT_START_BPMN = MIXED_MANUAL_TIMER_START_BPMN.replace(
    'targetRef="ManualReview"', 'targetRef="Increment"', 1
).replace(
    '    <bpmn:userTask id="ManualReview"',
    '    <bpmn:scriptTask id="Increment" scriptFormat="python">'
    "<bpmn:script>runs = runs + 1</bpmn:script></bpmn:scriptTask>\n"
    '    <bpmn:sequenceFlow id="IncrementToReview" '
    'sourceRef="Increment" targetRef="ManualReview" />\n'
    '    <bpmn:userTask id="ManualReview"',
    1,
)

MULTIPLE_TIMER_STARTS_BPMN = MIXED_MANUAL_TIMER_START_BPMN.replace(
    '<bpmn:startEvent id="TimerStart">',
    '<bpmn:startEvent id="TimerStart" name="Repeated timer">',
).replace(
    '    <bpmn:sequenceFlow\n      id="ManualFlow"',
    '    <bpmn:startEvent id="TimerStart2" name="Repeated timer">'
    "      <bpmn:timerEventDefinition>"
    '        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'
    "'R3/PT5M'"
    "</bpmn:timeCycle>"
    "      </bpmn:timerEventDefinition>"
    "    </bpmn:startEvent>\n"
    '    <bpmn:sequenceFlow id="TimerFlow2" '
    'sourceRef="TimerStart2" targetRef="TimerReview" />\n'
    '    <bpmn:sequenceFlow id="ManualFlow"',
)


def _seed_timer_start_admin(session: Session, tenant_slug: str):
    tenant = M8flowTenantModel(
        id=f"tenant-{tenant_slug}",
        name=f"Tenant {tenant_slug}",
        slug=tenant_slug,
    )
    user = UserModel(
        username=f"timer-start-admin-{tenant_slug}",
        email=f"timer-start-admin-{tenant_slug}@example.com",
        service=f"http://localhost:7002/realms/{tenant_slug}",
        service_id=f"timer-start-admin-{tenant_slug}-keycloak",
        display_name=f"Timer Start Admin {tenant_slug}",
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


@pytest.mark.parametrize(
    ("source_bpmn_xml", "timer_names"),
    [
        (MIXED_MANUAL_TIMER_START_BPMN, ["TimerStart"]),
        (TIMER_AND_SIGNAL_START_BPMN, ["TimerStart"]),
    ],
    ids=["manual-and-timer-start", "signal-and-timer-start"],
)
def test_import_mixed_start_definition_schedules_each_timer(
    session: Session, source_bpmn_xml: str, timer_names: list[str]
) -> None:
    tenant, user = _seed_timer_start_admin(session, "mixed-start-scheduling")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="mixed-start-process",
            user_id=user.id,
            source_bpmn_xml=source_bpmn_xml,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )

    jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
    )
    assert [
        job.payload_json["timer_task"]["task_spec_name"] for job in jobs
    ] == timer_names


def test_start_input_preserves_json_types_and_start_key_is_idempotent(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "typed-start-input")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="typed-start-input-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    payload = {
        "numeric_text": "123",
        "boolean_text": "true",
        "none_text": "None",
        "actual_number": 123,
        "actual_bool": True,
        "nested": {"items": [None, False, 1.5, "雪"]},
        "empty_object": {},
        "empty_list": [],
        "large_text": "x" * 200_000,
    }
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_input=payload,
        start_key="typed-start-once",
        start_caller_id="timer-tests",
    )

    first = api.execute_command(session, command)
    repeated = api.execute_command(session, command)

    assert first.created is True
    assert repeated.created is False
    assert repeated.instance.id == first.instance.id
    assert first.instance.start_input == payload
    assert first.instance.execution_started_at is not None
    assert first.instance.workflow_state_json is not None
    restored = _restore_workflow(first.instance.workflow_state_json)
    assert {key: restored.data[key] for key in payload} == payload
    assert (
        session.scalar(
            select(ProcessInstanceMetadataModel.id).where(
                ProcessInstanceMetadataModel.m8f_tenant_id == tenant.id,
                ProcessInstanceMetadataModel.process_instance_id == first.instance.id,
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.start_key == "typed-start-once",
            )
        )
        == first.instance.id
    )


def test_script_task_cannot_mutate_caller_start_input_or_change_retry_digest(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "isolated-start-input")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="isolated-start-input-process",
            user_id=user.id,
            source_bpmn_xml=MUTATING_START_INPUT_BPMN,
        ),
    )
    payload = {"order": {"lines": [{"qty": 1}]}}
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_input=payload,
        start_key="isolated-start-input-key",
        start_caller_id="timer-tests",
    )

    first = api.execute_command(session, command)
    repeated = api.execute_command(session, command)

    assert payload == {"order": {"lines": [{"qty": 1}]}}
    assert first.instance.start_input == payload
    restored = _restore_workflow(first.instance.workflow_state_json)
    assert restored.data["order"]["lines"][0]["qty"] == 99
    assert repeated.created is False
    assert repeated.instance.id == first.instance.id


def test_start_without_key_keeps_process_instance_return_type(session: Session) -> None:
    tenant, user = _seed_timer_start_admin(session, "unkeyed-start-return")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="unkeyed-start-return-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
        ),
    )

    assert isinstance(result, ProcessInstanceModel)


def test_repeated_key_does_not_run_workflow_steps_again(session: Session) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-key-single-execution")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-key-single-execution-process",
            user_id=user.id,
            source_bpmn_xml=IDEMPOTENT_SCRIPT_START_BPMN,
        ),
    )
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_input={"runs": 0},
        start_key="single-execution-key",
        start_caller_id="timer-tests",
    )

    first = api.execute_command(session, command)
    initial_workflow_state = first.instance.workflow_state_json
    repeated = api.execute_command(session, command)

    assert first.created is True
    assert repeated.created is False
    assert repeated.instance.id == first.instance.id
    restored = _restore_workflow(first.instance.workflow_state_json)
    increment_task = next(
        task for task in restored.get_tasks() if task.task_spec.name == "Increment"
    )
    assert increment_task.data["runs"] == 1
    assert repeated.instance.workflow_state_json == initial_workflow_state
    assert (
        len(
            list(
                session.scalars(
                    select(WorkItemModel).where(
                        WorkItemModel.m8f_tenant_id == tenant.id,
                        WorkItemModel.process_instance_id == first.instance.id,
                    )
                )
            )
        )
        == 1
    )


def test_interrupted_start_resumes_the_stored_bpmn_participant(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_start_admin(session, "resume-participant")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="resume-participant-process",
            user_id=user.id,
            source_bpmn_xml=MULTI_PROCESS_START_BPMN,
        ),
    )
    started = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            bpmn_process_id="SecondParticipant",
            collaboration_correlation_key="resume-participant-key",
            start_input={"preserved": {"typed": True}},
            start_key="resume-selected-participant",
            start_caller_id="timer-tests",
        ),
    )
    instance = started.instance
    assert instance.workflow_state_json is not None
    restored = _restore_workflow(instance.workflow_state_json)
    observed_task = next(
        task for task in restored.get_tasks() if task.task_spec.name == "SecondObserve"
    )
    assert observed_task.data["observed"] is True
    bpmn_process = instance.bpmn_process
    assert bpmn_process is not None
    json_data = JsonDataModel.get_for_tenant(
        session, tenant.id, bpmn_process.json_data_hash
    )
    assert json_data is not None
    json_data.data.pop("__m8f_workflow_state_json")
    instance.execution_started_at = None
    session.flush()
    assert instance.workflow_state_json is None
    # The recovery call uses another session to claim the marker on PostgreSQL;
    # commit the simulated interrupted state as a real process crash would.
    session.commit()

    captured: dict[str, object] = {}

    def capture_resume(_session: Session, **kwargs: object) -> ProcessInstanceModel:
        captured.update(kwargs)
        return instance

    import m8flow_core.services.workflow_runtime as runtime

    monkeypatch.setattr(runtime, "initialize_process_instance_workflow", capture_resume)
    resumed = _resume_interrupted_start(
        session,
        process_instance=instance,
        call_activity_resolver=None,
    )

    assert resumed is instance
    assert captured["bpmn_process_id"] == "SecondParticipant"
    assert instance.start_input == {"preserved": {"typed": True}}


def test_reusing_start_key_with_different_input_raises_typed_conflict(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-key-conflict")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-key-conflict-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    common = {
        "tenant_id": tenant.id,
        "bpmn_process_definition_id": definition.id,
        "process_initiator_id": user.id,
        "start_key": "same-start-key",
        "start_caller_id": "start-key-conflict-test",
    }
    api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **common, start_input={"value": 1}
        ),
    )

    with pytest.raises(StartKeyConflictError, match="different request inputs"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                **common, start_input={"value": 2}
            ),
        )


@pytest.mark.parametrize(
    "index_name",
    [
        "uq_process_instance_start_scope_key",
        "uq_process_instance_tenant_start_key",
    ],
)
def test_mysql_duplicate_key_message_is_recognized_for_start_idempotency(
    index_name: str,
) -> None:
    error = IntegrityError(
        "INSERT INTO process_instance ...",
        {},
        Exception(f"Duplicate entry 'value' for key 'process_instance.{index_name}'"),
    )

    import m8flow_core.services.workflow_runtime as runtime

    assert runtime._is_start_key_unique_violation(error)


def test_repeated_key_does_not_resume_an_error_instance(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-key-error")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-key-error-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_key="error-instance-key",
        start_caller_id="timer-tests",
    )
    first = api.execute_command(session, command)
    instance = first.instance
    bpmn_process = instance.bpmn_process
    assert bpmn_process is not None
    json_data = JsonDataModel.get_for_tenant(
        session, tenant.id, bpmn_process.json_data_hash
    )
    assert json_data is not None
    json_data.data.pop("__m8f_workflow_state_json")
    instance.execution_started_at = None
    instance.status = "error"
    session.flush()

    repeated = api.execute_command(session, command)

    assert repeated.created is False
    assert repeated.instance.id == instance.id
    assert repeated.instance.status == "error"
    assert repeated.instance.workflow_state_json is None


@pytest.mark.parametrize(
    "force_unique_violation",
    [False, True],
    ids=["initial-lookup", "unique-race-recovery"],
)
def test_repeated_key_does_not_resume_a_suspended_interrupted_start(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    force_unique_violation: bool,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "suspended-interrupted-start")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="suspended-interrupted-start-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    import m8flow_core.services.workflow_runtime as runtime

    def interrupt_before_workflow_persistence(
        session: Session, *, process_instance_id: int, **_kwargs: object
    ) -> ProcessInstanceModel:
        instance = session.get(ProcessInstanceModel, process_instance_id)
        assert instance is not None
        return instance

    original_initializer = runtime.initialize_process_instance_workflow
    monkeypatch.setattr(
        runtime,
        "initialize_process_instance_workflow",
        interrupt_before_workflow_persistence,
    )
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_key="suspended-interrupted-key",
        start_caller_id="suspended-interrupted-host",
    )
    first = api.execute_command(session, command)
    instance = first.instance
    assert instance.workflow_state_json is None
    instance.execution_started_at = None
    instance.status = api.ProcessInstanceStatus.suspended.value
    session.flush()
    session.commit()

    monkeypatch.setattr(
        runtime, "initialize_process_instance_workflow", original_initializer
    )
    if force_unique_violation:
        original_find = runtime._find_start_key
        first_lookup = True

        def miss_initial_lookup(*args: object, **kwargs: object):
            nonlocal first_lookup
            if first_lookup:
                first_lookup = False
                return None
            return original_find(*args, **kwargs)

        monkeypatch.setattr(runtime, "_find_start_key", miss_initial_lookup)
    repeated = api.execute_command(session, command)

    assert repeated.created is False
    assert repeated.instance.id == instance.id
    assert repeated.instance.status == api.ProcessInstanceStatus.suspended
    assert repeated.instance.workflow_state_json is None
    assert (
        session.scalar(
            select(WorkItemModel.id).where(
                WorkItemModel.m8f_tenant_id == tenant.id,
                WorkItemModel.process_instance_id == instance.id,
            )
        )
        is None
    )


def test_start_input_custom_size_limit_persists_json_payload(session: Session) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-input-custom-limit")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-input-custom-limit-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    payload = {"large": "x" * 1_048_577}

    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_input=payload,
            start_input_max_bytes=1_100_000,
        ),
    )
    session.expire_all()
    reloaded = session.get(ProcessInstanceModel, result.id)

    assert reloaded is not None
    assert reloaded.start_input == payload


def test_start_input_custom_size_limit_uses_serialized_utf8_bytes(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-input-utf8-boundary")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-input-utf8-boundary-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    exact_payload = {"text": "\u00e9"}
    exact_size = len(
        json.dumps(exact_payload, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    )
    base = {
        "tenant_id": tenant.id,
        "bpmn_process_definition_id": definition.id,
        "process_initiator_id": user.id,
        "start_input_max_bytes": exact_size,
    }

    accepted = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **base, start_input=exact_payload
        ),
    )
    with pytest.raises(ValidationError, match=f"{exact_size} bytes"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                **base, start_input={"text": "\u00e9x"}
            ),
        )

    assert accepted.start_input == exact_payload
    assert (
        session.scalar(
            select(ProcessInstanceModel.id)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
            .order_by(ProcessInstanceModel.id.desc())
        )
        == accepted.id
    )


@pytest.mark.parametrize("max_bytes", [0, -1, True, "100", 1.5])
def test_invalid_start_input_limit_is_rejected_without_input_or_instance(
    session: Session, max_bytes: object
) -> None:
    tenant, user = _seed_timer_start_admin(session, f"invalid-input-limit-{max_bytes}")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="invalid-input-limit-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    with pytest.raises(ValidationError, match="start_input_max_bytes"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_input=None,
                start_input_max_bytes=max_bytes,  # type: ignore[arg-type]
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_repeated_start_revalidates_current_size_limit_without_changing_instance(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "repeat-start-input-limit")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="repeat-start-input-limit-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    payload = {"large": "x" * 100}
    base = {
        "tenant_id": tenant.id,
        "bpmn_process_definition_id": definition.id,
        "process_initiator_id": user.id,
        "start_input": payload,
        "start_key": "limit-retry-key",
        "start_caller_id": "timer-tests",
    }
    first = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **base, start_input_max_bytes=200
        ),
    )
    accepted_repeat = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            **base, start_input_max_bytes=300
        ),
    )
    original_state = first.instance.workflow_state_json

    with pytest.raises(ValidationError, match="1 bytes"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                **base, start_input_max_bytes=1
            ),
        )

    session.expire_all()
    unchanged = session.get(ProcessInstanceModel, first.instance.id)
    assert accepted_repeat.created is False
    assert accepted_repeat.instance.id == first.instance.id
    assert unchanged is not None
    assert unchanged.start_input == payload
    assert unchanged.workflow_state_json == original_state


@pytest.mark.parametrize(
    "rollback_kind",
    [
        "explicit",
        "close",
        "session_savepoint",
        "connection_rollback",
        "connection_savepoint",
        "connection_commit_error",
    ],
)
def test_independent_start_claim_is_cleared_after_caller_rollback(
    engine, session: Session, rollback_kind: str
) -> None:
    tenant, user = _seed_timer_start_admin(
        session, f"rollback-independent-claim-{rollback_kind}"
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier=f"rollback-independent-claim-{rollback_kind}-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_key=f"rollback-independent-claim-{rollback_kind}-key",
            start_caller_id="timer-tests",
        ),
    )
    session.commit()
    claimed_at = datetime.now(UTC)
    with Session(bind=session.get_bind()) as claim_session:
        persisted = claim_session.get(ProcessInstanceModel, result.instance.id)
        assert persisted is not None
        persisted.execution_started_at = claimed_at
        assert persisted.bpmn_process is not None
        persisted.bpmn_process.json_data_hash = (
            JsonDataModel.create_or_update_from_payload(claim_session, tenant.id, {})
        )
        claim_session.commit()

    session.expire_all()
    process_instance = session.get(ProcessInstanceModel, result.instance.id)
    assert process_instance is not None
    from m8flow_core.services import workflow_runtime

    if rollback_kind == "explicit":
        workflow_runtime._track_independent_start_claim(
            session,
            tenant_id=tenant.id,
            process_instance=process_instance,
            claimed_at=claimed_at,
        )
        session.rollback()
    elif rollback_kind == "close":
        workflow_runtime._track_independent_start_claim(
            session,
            tenant_id=tenant.id,
            process_instance=process_instance,
            claimed_at=claimed_at,
        )
        session.close()
    elif rollback_kind == "session_savepoint":
        savepoint = session.begin_nested()
        workflow_runtime._track_independent_start_claim(
            session,
            tenant_id=tenant.id,
            process_instance=process_instance,
            claimed_at=claimed_at,
        )
        savepoint.rollback()
        session.commit()
    elif rollback_kind in {"connection_rollback", "connection_savepoint"}:
        with engine.connect() as connection:
            transaction = connection.begin()
            # Hold a row lock while rollback callbacks run. Cleanup must not
            # block the caller before its rollback can release this lock.
            connection.execute(
                update(ProcessInstanceModel)
                .where(ProcessInstanceModel.id == process_instance.id)
                .values(execution_started_at=claimed_at)
            )
            savepoint = (
                connection.begin_nested()
                if rollback_kind == "connection_savepoint"
                else None
            )
            connection_session = Session(bind=connection)
            workflow_runtime._track_independent_start_claim(
                connection_session,
                tenant_id=tenant.id,
                process_instance=process_instance,
                claimed_at=claimed_at,
            )
            connection_session.close()
            if savepoint is not None:
                savepoint.rollback()
                transaction.commit()
            else:
                transaction.rollback()
    else:
        parent_table = "start_claim_commit_parent"
        child_table = "start_claim_commit_child"
        with engine.begin() as setup:
            setup.exec_driver_sql(
                f"CREATE TABLE {parent_table} (id INTEGER PRIMARY KEY)"
            )
            setup.exec_driver_sql(
                f"CREATE TABLE {child_table} (parent_id INTEGER, "
                f"FOREIGN KEY(parent_id) REFERENCES {parent_table}(id) "
                "DEFERRABLE INITIALLY DEFERRED)"
            )
        try:
            with engine.connect() as connection:
                transaction = connection.begin()
                connection_session = Session(bind=connection)
                workflow_runtime._track_independent_start_claim(
                    connection_session,
                    tenant_id=tenant.id,
                    process_instance=process_instance,
                    claimed_at=claimed_at,
                )
                connection_session.close()
                connection.exec_driver_sql(
                    f"INSERT INTO {child_table} (parent_id) VALUES (999999)"
                )
                with pytest.raises(IntegrityError):
                    transaction.commit()
        finally:
            with engine.begin() as cleanup:
                cleanup.exec_driver_sql(f"DROP TABLE {child_table}")
                cleanup.exec_driver_sql(f"DROP TABLE {parent_table}")

    deadline = time.monotonic() + 5
    while True:
        with Session(bind=engine) as verifier:
            rolled_back = verifier.get(ProcessInstanceModel, result.instance.id)
            assert rolled_back is not None
            cleared = rolled_back.execution_started_at is None
            assert rolled_back.workflow_state_json is None
        if cleared or time.monotonic() >= deadline:
            break
        time.sleep(0.02)
    assert cleared


def test_start_claim_rollback_cleanup_thread_is_not_daemon(
    engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from m8flow_core.services import workflow_runtime

    cleanup_finished = False

    def finish_cleanup(_engine, _claims) -> None:
        nonlocal cleanup_finished
        cleanup_finished = True

    monkeypatch.setattr(
        workflow_runtime, "_finish_pending_start_claims", finish_cleanup
    )
    real_thread = workflow_runtime.Thread
    cleanup_threads = []

    def capture_thread(*args, **kwargs):
        thread = real_thread(*args, **kwargs)
        cleanup_threads.append(thread)
        return thread

    monkeypatch.setattr(workflow_runtime, "Thread", capture_thread)

    workflow_runtime._schedule_pending_start_claim_cleanup(engine, [])

    assert len(cleanup_threads) == 1
    cleanup_thread = cleanup_threads[0]
    assert cleanup_thread.daemon is False
    cleanup_thread.join(timeout=1)
    assert not cleanup_thread.is_alive()
    assert cleanup_finished


def test_connection_keyed_start_stays_in_caller_transaction(
    engine, session: Session
) -> None:
    tenant, user = _seed_timer_start_admin(session, "connection-keyed-rollback")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="connection-keyed-rollback-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    session.commit()

    with engine.connect() as connection:
        transaction = connection.begin()
        started = api.execute_command(
            connection,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_key="connection-keyed-rollback-key",
                start_caller_id="timer-tests",
            ),
        )
        assert (
            connection.scalar(
                select(ProcessInstanceModel.id).where(
                    ProcessInstanceModel.m8f_tenant_id == tenant.id,
                    ProcessInstanceModel.id == started.instance.id,
                )
            )
            == started.instance.id
        )
        transaction.rollback()

    session.expire_all()
    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.start_key == "connection-keyed-rollback-key",
            )
        )
        is None
    )


def test_workflow_build_failure_leaves_keyed_start_retryable(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_start_admin(session, "keyed-start-build-failure")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="keyed-start-build-failure-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    import m8flow_core.services.workflow_runtime as runtime

    original_build = runtime._build_workflow

    def fail_workflow_build(**_kwargs: object):
        raise RuntimeError("workflow build failed")

    monkeypatch.setattr(runtime, "_build_workflow", fail_workflow_build)
    process_model_identifier = definition.process_model_identifier
    request_digest = runtime._start_request_digest(
        process_model_identifier=process_model_identifier,
        participant=None,
        start_input=None,
        submission_metadata=None,
    )
    command = api.InitializeProcessInstanceFromDefinitionCommand(
        tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        process_initiator_id=user.id,
        start_key="build-failure-key",
        start_caller_id="build-failure-host",
    )

    with pytest.raises(RuntimeError, match="workflow build failed"):
        runtime._initialize_process_instance_from_definition(
            session,
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_key=command.start_key,
            start_caller_id=command.start_caller_id,
            start_request_digest=request_digest,
        )

    session.flush()
    instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == tenant.id,
            ProcessInstanceModel.start_caller_id == "build-failure-host",
            ProcessInstanceModel.start_key == "build-failure-key",
        )
    )
    assert instance is not None
    assert instance.status == api.ProcessInstanceStatus.not_started
    assert instance.execution_started_at is None
    assert instance.workflow_state_json is None

    monkeypatch.setattr(runtime, "_build_workflow", original_build)
    repeated = api.execute_command(session, command)

    assert repeated.created is False
    assert repeated.instance.id == instance.id
    assert repeated.instance.workflow_state_json is not None


def test_start_key_is_scoped_by_tenant_caller_model_and_survives_updates(
    session: Session,
) -> None:
    tenant_a, user_a = _seed_timer_start_admin(session, "start-key-tenant-a")
    tenant_b, user_b = _seed_timer_start_admin(session, "start-key-tenant-b")
    other_user_a = UserModel(
        username="start-key-tenant-a-other-user",
        email="start-key-tenant-a-other-user@example.test",
        service="https://identity.example/start-key-tenant-a",
        service_id="start-key-tenant-a-other-user",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add(other_user_a)
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=tenant_a.id,
        role_name=ROLE_ADMIN,
        user_ids=[other_user_a.id],
    )
    definition_a = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_identifier="shared-start-key-model",
            user_id=user_a.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    definition_b = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_b.id,
            bpmn_identifier="shared-start-key-model",
            user_id=user_b.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    other_model = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_identifier="different-start-key-model",
            user_id=user_a.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN.replace(
                'name="Manual Review"', 'name="Different Model Review"'
            ),
        ),
    )
    first_a = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_process_definition_id=definition_a.id,
            process_initiator_id=user_a.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-a",
        ),
    )
    same_host_different_user = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_process_definition_id=definition_a.id,
            process_initiator_id=other_user_a.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-a",
        ),
    )
    different_caller = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_process_definition_id=definition_a.id,
            process_initiator_id=other_user_a.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-b",
        ),
    )
    different_model = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_process_definition_id=other_model.id,
            process_initiator_id=user_a.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-a",
        ),
    )
    first_b = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_b.id,
            bpmn_process_definition_id=definition_b.id,
            process_initiator_id=user_b.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-a",
        ),
    )
    updated_xml = MIXED_MANUAL_TIMER_START_BPMN.replace(
        'id="Process_mixed_timer_start_scheduling"',
        'id="Renamed_timer_start_process"',
    ).replace('name="Manual Review"', 'name="Updated Manual Review"')
    updated_definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_identifier="shared-start-key-model",
            user_id=user_a.id,
            source_bpmn_xml=updated_xml,
        ),
    )
    repeated_a = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_a.id,
            bpmn_process_definition_id=updated_definition.id,
            process_initiator_id=user_a.id,
            start_input={"start_key": "form-value"},
            start_key="tenant-scoped-key",
            start_caller_id="host-client-a",
        ),
    )

    assert first_a.instance.id != first_b.instance.id
    assert first_a.instance.start_key == "tenant-scoped-key"
    assert same_host_different_user.created is False
    assert same_host_different_user.instance.id == first_a.instance.id
    assert same_host_different_user.instance.process_initiator_id == user_a.id
    assert different_caller.created is True
    assert different_caller.instance.id != first_a.instance.id
    assert different_model.created is True
    assert different_model.instance.id != first_a.instance.id
    assert repeated_a.created is False
    assert repeated_a.instance.id == first_a.instance.id


def test_existing_key_does_not_bypass_process_start_authorization(
    session: Session,
) -> None:
    tenant, admin = _seed_timer_start_admin(session, "start-key-auth")
    caller = UserModel(
        username="start-key-unauthorized",
        email="start-key-unauthorized@example.com",
        service="http://localhost:7002/realms/start-key-auth",
        service_id="start-key-unauthorized-id",
    )
    session.add(caller)
    session.flush()
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-key-auth-process",
            user_id=admin.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    _ = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=admin.id,
            start_key="protected-key",
            start_caller_id="timer-tests",
        ),
    )

    with pytest.raises(api.AuthorizationError):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=caller.id,
                start_key="protected-key",
                start_caller_id="timer-tests",
            ),
        )


@pytest.mark.parametrize(
    "start_input",
    [
        {1: "non-string key"},
        {"nested": {2: "non-string key"}},
        {"not_json": object()},
        {"not_json": (1, 2)},
        {"not_finite": float("nan")},
        {"not_finite": float("inf")},
        {"invalid_utf8": "\ud800"},
        {"lane_owners": {"Finance": ["someone"]}},
        {"data_objects": "text"},
        {"data_objects": {"invoice": {"total": 100}}},
        {"__m8f_internal": True},
    ],
)
def test_invalid_start_input_is_rejected_before_instance_creation(
    session: Session, start_input: dict[object, object]
) -> None:
    tenant, user = _seed_timer_start_admin(session, "invalid-start-input")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="invalid-start-input-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    with pytest.raises(ValidationError):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_input=start_input,  # type: ignore[arg-type]
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_deep_start_input_is_a_validation_error_before_instance_creation(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "deep-start-input")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="deep-start-input-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    nested: object = "small value"
    for _ in range(101):
        nested = [nested]

    with pytest.raises(ValidationError, match="100 nested JSON levels"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_input={"nested": nested},  # type: ignore[dict-item]
                start_key="deep-start-input-key",
                start_caller_id="timer-tests",
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_start_input_rejects_size_overflow_and_metadata_key_overlap(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "start-input-limits")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-input-limits-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    base = {
        "tenant_id": tenant.id,
        "bpmn_process_definition_id": definition.id,
        "process_initiator_id": user.id,
    }

    for start_input, metadata in (
        ({"large": "x" * 1_048_576}, None),
        ({"same": 1}, {"same": "1"}),
    ):
        with pytest.raises(ValidationError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    **base,
                    start_input=start_input,
                    submission_metadata=metadata,
                ),
            )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_circular_start_input_is_a_validation_error_before_instance_creation(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "circular-start-input")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="circular-start-input-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )
    circular: dict[str, object] = {}
    circular["self"] = circular

    with pytest.raises(ValidationError, match="finite-depth JSON"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_input=circular,
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


@pytest.mark.parametrize("start_key", ["", "  ", "x" * 256, "bad\x00key", "\ud800"])
def test_invalid_start_key_is_rejected_before_instance_creation(
    session: Session, start_key: str
) -> None:
    tenant, user = _seed_timer_start_admin(session, "invalid-start-key")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="invalid-start-key-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    with pytest.raises(ValidationError, match="start key"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_key=start_key,
                start_caller_id="timer-tests",
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_start_key_requires_host_caller_scope(session: Session) -> None:
    tenant, user = _seed_timer_start_admin(session, "missing-start-caller")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="missing-start-caller-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    with pytest.raises(ValidationError, match="start_caller_id"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_key="missing-caller-key",
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


def test_invalid_utf8_start_caller_is_rejected_before_instance_creation(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "invalid-start-caller-utf8")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="invalid-start-caller-utf8-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
        ),
    )

    with pytest.raises(ValidationError, match="valid UTF-8"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                start_key="valid-key",
                start_caller_id="\ud800",
            ),
        )

    assert (
        session.scalar(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
        is None
    )


@pytest.mark.parametrize(
    "source_bpmn_xml",
    [
        MULTIPLE_TIMER_STARTS_BPMN.replace(' name="Repeated timer"', ""),
        MULTIPLE_TIMER_STARTS_BPMN,
    ],
    ids=["missing-event-names", "repeated-event-names"],
)
def test_import_multiple_timer_starts_creates_distinct_jobs(
    session: Session, source_bpmn_xml: str
) -> None:
    tenant, user = _seed_timer_start_admin(session, "multiple-timer-starts")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="multiple-timer-start-process",
            user_id=user.id,
            source_bpmn_xml=source_bpmn_xml,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )

    jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
    )
    assert len(jobs) == 2
    assert {job.payload_json["timer_task"]["task_spec_name"] for job in jobs} == {
        "TimerStart",
        "TimerStart2",
    }
    assert len({job.job_key for job in jobs}) == 2


def test_manual_start_keeps_recurring_timer_and_timer_occurrence_starts_instance(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "mixed-start-runtime")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="mixed-start-runtime-process",
            user_id=user.id,
            source_bpmn_xml=MIXED_MANUAL_TIMER_START_BPMN,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )
    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    original_run_at = job.run_at
    original_payload = dict(job.payload_json)

    manual_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    assert manual_instance.status == api.ProcessInstanceStatus.user_input_required.value
    manual_task = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == manual_instance.id,
        )
    )
    assert manual_task is not None
    assert manual_task.task_name == "ManualReview"
    session.refresh(job)
    assert job.run_at == original_run_at
    assert job.payload_json == original_payload

    timer_task = dict(job.payload_json["timer_task"])
    timer_event_value = dict(timer_task["event_value"])
    timer_event_value["next"] = "1970-01-01T00:00:00+00:00"
    timer_task["event_value"] = timer_event_value
    timer_task["run_at_in_seconds"] = 0
    job.payload_json = {**job.payload_json, "timer_task": timer_task}
    job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    for _ in range(2):
        assert (
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(0, UTC),
                tenant_id=tenant.id,
            )
            == 1
        )
    session.expire_all()

    first_fire_job = session.get(SchedulerJobModel, job.id)
    assert first_fire_job is not None
    assert first_fire_job.run_at == datetime.fromtimestamp(300, UTC)
    assert first_fire_job.payload_json["timer_task"]["event_value"]["next"] == (
        "1970-01-01T00:05:00+00:00"
    )

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    assert len(instances) == 2
    first_timer_instance = next(
        instance for instance in instances if instance.id != manual_instance.id
    )
    first_timer_task = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == first_timer_instance.id,
        )
    )
    assert first_timer_task is not None
    assert first_timer_task.task_name == "TimerReview"
    assert {instance.status for instance in instances} == {
        api.ProcessInstanceStatus.user_input_required.value
    }

    for _ in range(2):
        assert (
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(300, UTC),
                tenant_id=tenant.id,
            )
            == 1
        )
    session.expire_all()

    timer_instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
                ProcessInstanceModel.id != manual_instance.id,
            )
        )
    )
    assert len(timer_instances) == 2
    assert len({instance.id for instance in timer_instances}) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required.value
        for instance in timer_instances
    )
    timer_tasks = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id.in_(
                    [instance.id for instance in timer_instances]
                ),
            )
        )
    )
    assert len(timer_tasks) == 2
    assert {task.task_name for task in timer_tasks} == {"TimerReview"}
    next_timer_job = session.get(SchedulerJobModel, job.id)
    assert next_timer_job is not None
    assert next_timer_job.run_at == datetime.fromtimestamp(600, UTC)
    assert next_timer_job.payload_json["timer_task"]["event_value"]["next"] == (
        "1970-01-01T00:10:00+00:00"
    )


def test_timer_start_cancels_unselected_signal_start_in_instance(
    session: Session,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "timer-and-signal-runtime")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="timer-and-signal-runtime-process",
            user_id=user.id,
            source_bpmn_xml=TIMER_AND_SIGNAL_START_BPMN,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )
    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    timer_task = dict(job.payload_json["timer_task"])
    timer_event_value = dict(timer_task["event_value"])
    timer_event_value["next"] = "1970-01-01T00:00:00+00:00"
    timer_task["event_value"] = timer_event_value
    timer_task["run_at_in_seconds"] = 0
    job.payload_json = {**job.payload_json, "timer_task": timer_task}
    job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    assert (
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(0, UTC),
            tenant_id=tenant.id,
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(0, UTC),
            tenant_id=tenant.id,
        )
        == 1
    )
    session.expire_all()

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    assert len(instances) == 1
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
            )
        )
    )
    assert {item.task_name for item in work_items} == {"TimerReview"}
    workflow = _restore_workflow(instances[0].workflow_state_json)
    signal_starts = [
        task
        for task in workflow.get_tasks()
        if task.workflow is workflow and task.task_spec.name == "SignalStart"
    ]
    assert len(signal_starts) == 1
    assert signal_starts[0].state == TaskState.CANCELLED


def test_import_definition_schedules_timer_start_job(session: Session) -> None:
    tenant = M8flowTenantModel(
        id="tenant-timer-start-scheduling",
        name="Tenant Timer Start Scheduling",
        slug="tenant-timer-start-scheduling",
    )
    user = UserModel(
        username="timer-start-admin",
        email="timer-start-admin@example.com",
        service="http://localhost:7002/realms/tenant-timer-start-scheduling",
        service_id="timer-start-admin-keycloak",
        display_name="Timer Start Admin",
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

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="timer-start-scheduling-process",
            user_id=user.id,
            bpmn_name="Timer Start Scheduling Process",
            source_bpmn_xml=TIMER_START_BPMN,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )

    scheduler_jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
    )
    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )

    assert process_instances == []
    assert len(scheduler_jobs) == 1

    scheduler_job = scheduler_jobs[0]
    expected_run_at = math.ceil(
        datetime.fromisoformat("2099-01-01T00:00:00+00:00").timestamp()
    )
    assert (
        scheduler_job.job_key
        == f"timer_start|pd:{definition.id}|q:StartEvent_timer_start"
    )
    assert scheduler_job.job_type == "timer_start"
    assert scheduler_job.process_instance_id is None
    assert scheduler_job.bpmn_process_definition_id == definition.id
    assert scheduler_job.run_at.timestamp() == expected_run_at
    assert scheduler_job.locked_by is None
    assert scheduler_job.locked_at is None
    assert scheduler_job.payload_json == {
        "scheduled_from": "process_definition_import",
        "timer_task": {
            "event_definition_type": "TimeDateEventDefinition",
            "event_value": "2099-01-01T00:00:00+00:00",
            "run_at_in_seconds": expected_run_at,
            "task_guid": scheduler_job.payload_json["timer_task"]["task_guid"],
            "task_spec_name": "StartEvent_timer_start",
            "task_spec_type": "StartEvent",
        },
    }


@pytest.mark.parametrize(
    "timer_bpmn", [TIMER_START_BPMN, CRON_TIMER_START_BPMN], ids=["date", "cron"]
)
@pytest.mark.parametrize("nested", [False, True], ids=["direct", "embedded"])
def test_import_timer_start_with_call_activity_needs_no_resolver(
    session: Session, timer_bpmn: str, nested: bool
) -> None:
    tenant, user = _seed_timer_start_admin(session, "timer-external-call")
    call = '<bpmn:callActivity id="Task_1" calledElement="child_process" />'
    if nested:
        call = """
        <bpmn:subProcess id="Task_1">
          <bpmn:startEvent id="embedded_start"/>
          <bpmn:callActivity id="embedded_call" calledElement="child_process"/>
          <bpmn:endEvent id="embedded_end"/>
          <bpmn:sequenceFlow id="embedded_f1"
              sourceRef="embedded_start" targetRef="embedded_call"/>
          <bpmn:sequenceFlow id="embedded_f2"
              sourceRef="embedded_call" targetRef="embedded_end"/>
        </bpmn:subProcess>
        """
    source = timer_bpmn.replace(
        '<bpmn:userTask id="Task_1" name="Review Request" />', call
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="timer-call",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )

    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
        )
    )
    assert job is not None
    assert job.job_type == "timer_start"
    assert job.payload_json["timer_task"]["task_spec_name"] == "StartEvent_timer_start"
    assert (
        api.execute_query(session, api.ListProcessInstancesQuery(tenant_id=tenant.id))
        == []
    )


@pytest.mark.parametrize(
    "timer_bpmn", [TIMER_START_BPMN, CRON_TIMER_START_BPMN], ids=["date", "cron"]
)
def test_timer_start_occurrence_resolves_child_and_retries_atomically(
    session: Session,
    timer_bpmn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "timer-call-occurrence")
    child_bpmn = (
        Path(__file__).with_name("fixtures") / "call-activity-child.bpmn"
    ).read_text(encoding="utf-8")
    monkeypatch.setattr(
        cron_timers, "utc_now", lambda: datetime(2026, 12, 9, 8, 0, tzinfo=UTC)
    )
    source = timer_bpmn.replace(
        '<bpmn:userTask id="Task_1" name="Review Request" />',
        '<bpmn:callActivity id="Task_1" calledElement="child_process" />',
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="timer-call-occurrence",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )
    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
        )
    )
    assert job is not None
    due_at = job.run_at
    assert api.run_due_scheduler_jobs(session, now=due_at, tenant_id=tenant.id) == 1
    with pytest.raises(CallActivityResolutionError, match="no call_activity_resolver"):
        api.run_due_scheduler_jobs(session, now=due_at, tenant_id=tenant.id)
    # A caller may commit after a failed job in a batch. No orphan parent
    # should survive, and the occurrence must be available for another poll.
    session.commit()
    assert (
        api.execute_query(session, api.ListProcessInstancesQuery(tenant_id=tenant.id))
        == []
    )
    occurrence = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.job_type == "timer_start_occurrence",
        )
    )
    assert occurrence is not None
    assert occurrence.locked_by is None

    contexts: list[api.CallActivityContext] = []

    def resolver(context: api.CallActivityContext) -> api.CallActivityDefinition:
        contexts.append(context)
        return api.CallActivityDefinition("child_process", child_bpmn)

    assert (
        api.run_due_scheduler_jobs(
            session, now=due_at, tenant_id=tenant.id, call_activity_resolver=resolver
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=due_at, tenant_id=tenant.id, call_activity_resolver=resolver
        )
        == 0
    )
    instances = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )
    assert len(instances) == 1
    instance = instances[0]
    assert instance.status == api.ProcessInstanceStatus.user_input_required.value
    assert contexts == [
        api.CallActivityContext(
            tenant_id=tenant.id,
            called_element="child_process",
            parent_process_instance_id=instance.id,
            parent_process_definition_id=definition.id,
        )
    ]
    work_item = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == instance.id,
        )
    )
    assert work_item is not None
    assert work_item.task_name == "child_wait"


def test_import_cron_timer_start_schedules_first_fire_from_fixed_clock(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_start_admin(session, "cron-start-import")
    fixed_now = datetime(2026, 12, 9, 8, 0, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: fixed_now)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="cron-start-process",
            user_id=user.id,
            source_bpmn_xml=CRON_TIMER_START_BPMN,
            created_at=fixed_now,
            updated_at=fixed_now,
        ),
    )

    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    assert job.run_at == datetime(2026, 12, 9, 8, 1, tzinfo=UTC)
    assert job.payload_json["timer_task"]["event_value"] == {
        "cycles": -1,
        "cron": "0 0/1 * * * ?",
        "next": "2026-12-09T08:01:00+00:00",
        "timezone": "UTC",
    }


def test_delayed_cron_timer_poll_catches_up_each_missed_occurrence(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_start_admin(session, "cron-start-catch-up")
    first_fire = datetime(2026, 12, 9, 8, 1, tzinfo=UTC)
    poll_time = datetime(2026, 12, 9, 8, 3, 30, tzinfo=UTC)
    monkeypatch.setattr(
        cron_timers, "utc_now", lambda: first_fire - timedelta(minutes=1)
    )

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="cron-start-catch-up-process",
            user_id=user.id,
            source_bpmn_xml=CRON_TIMER_START_BPMN,
            created_at=first_fire - timedelta(minutes=1),
            updated_at=first_fire - timedelta(minutes=1),
        ),
    )

    # The scheduler separates cadence advancement from starting an occurrence.
    # Polling after three scheduled minutes must therefore replay all three
    # due fires, one cadence/occurrence pair at a time.
    for _ in range(6):
        assert (
            api.run_due_scheduler_jobs(
                session,
                now=poll_time,
                tenant_id=tenant.id,
            )
            == 1
        )
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=poll_time,
            tenant_id=tenant.id,
        )
        == 0
    )
    session.expire_all()

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    assert len(instances) == 3

    jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    cadence_job = next(job for job in jobs if job.job_type == "timer_start")
    assert cadence_job.run_at == datetime(2026, 12, 9, 8, 4, tzinfo=UTC)
    assert cadence_job.payload_json["timer_task"]["event_value"]["next"] == (
        "2026-12-09T08:04:00+00:00"
    )
    assert all(job.job_type != "timer_start_occurrence" for job in jobs)


@pytest.mark.parametrize(
    ("cycle_expression", "expected_duration"),
    [
        ("'R/PT5M' if not False else 'R/PT1H'", 300),
        ("R3/PT5M", 300),
        ("0 if False else 'R/PT5M'", 300),
        ("1 * 'R/PT5M'", 300),
        ("'R/PT' + '5M'", 300),
        ("f'R/PT{5}M'", 300),
        ("'R/PT' + str(5) + 'M'", 300),
    ],
)
def test_import_expression_iso_time_cycle_keeps_expression_evaluation(
    session: Session,
    cycle_expression: str,
    expected_duration: int,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "conditional-cycle-import")
    source = CRON_TIMER_START_BPMN.replace("'0 0/1 * * * ?'", cycle_expression)

    api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="conditional-cycle-process",
            user_id=user.id,
            source_bpmn_xml=source,
            created_at=datetime(2026, 12, 9, 8, 0, tzinfo=UTC),
            updated_at=datetime(2026, 12, 9, 8, 0, tzinfo=UTC),
        ),
    )

    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    event_value = job.payload_json["timer_task"]["event_value"]
    assert event_value["duration"] == expected_duration
    assert "cron" not in event_value

    # Reload the durable schedule before firing it to prove that the evaluated
    # ISO cycle is used by the scheduler after the import transaction.
    definition_id = job.bpmn_process_definition_id
    session.commit()
    session.expire_all()
    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition_id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    due_at = datetime.fromtimestamp(0, UTC)
    timer_task = dict(job.payload_json["timer_task"])
    timer_event_value = dict(timer_task["event_value"])
    timer_event_value["next"] = due_at.isoformat()
    timer_task["event_value"] = timer_event_value
    timer_task["run_at_in_seconds"] = 0
    job.payload_json = {**job.payload_json, "timer_task": timer_task}
    job.run_at = due_at
    session.flush()

    assert api.run_due_scheduler_jobs(session, now=due_at, tenant_id=tenant.id) == 1
    assert api.run_due_scheduler_jobs(session, now=due_at, tenant_id=tenant.id) == 1
    session.expire_all()

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition_id,
            )
        )
    )
    assert len(instances) == 1
    work_item = session.scalar(
        select(WorkItemModel).where(
            WorkItemModel.process_instance_id == instances[0].id,
        )
    )
    assert work_item is not None
    assert work_item.task_name == "Task_1"
    next_job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.bpmn_process_definition_id == definition_id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert next_job is not None
    assert next_job.run_at == due_at + timedelta(seconds=expected_duration)
    assert (
        next_job.payload_json["timer_task"]["event_value"]["duration"]
        == expected_duration
    )


@pytest.mark.parametrize(
    "expression",
    [
        "0 * * * ?",
        "60 0/1 * * * ?",
        "0 0 9 ? * 8",
        "0 0 9 ? * ?",
        "0 0 9 1,? * ?",
        "0 0 9 ? ? MON",
        "0 0 9 1 * MON",
        "0 0 9 1 * *",
        "0 0 9 ? * MON#1,FRI#3",
        "@daily",
    ],
)
def test_import_invalid_cron_timer_fails_with_validation_error(
    session: Session,
    expression: str,
) -> None:
    tenant, user = _seed_timer_start_admin(session, "cron-start-invalid")
    source = CRON_TIMER_START_BPMN.replace("0 0/1 * * * ?", expression)

    with pytest.raises(api.ValidationError, match="(?i)cron"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier=f"cron-start-invalid-{expression}",
                user_id=user.id,
                source_bpmn_xml=source,
                created_at=datetime(2026, 12, 9, 8, 0, tzinfo=UTC),
                updated_at=datetime(2026, 12, 9, 8, 0, tzinfo=UTC),
            ),
        )


def test_cron_timer_job_is_removed_when_reconciliation_drops_it(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_start_admin(session, "cron-start-cleanup")
    fixed_now = datetime(2026, 12, 9, 8, 0, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: fixed_now)
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="cron-start-cleanup-process",
            user_id=user.id,
            source_bpmn_xml=CRON_TIMER_START_BPMN,
            created_at=fixed_now,
            updated_at=fixed_now,
        ),
    )
    assert (
        session.scalar(
            select(SchedulerJobModel).where(
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is not None
    )

    # Core has no public pause/unpublish command; exercise its real schedule
    # reconciliation cleanup with an empty desired timer set.
    _sync_timer_start_scheduler_jobs_for_definition(
        session,
        process_definition=definition,
        occurred_at=fixed_now,
        timer_start_payloads=[],
    )

    assert (
        session.scalar(
            select(SchedulerJobModel).where(
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is None
    )
