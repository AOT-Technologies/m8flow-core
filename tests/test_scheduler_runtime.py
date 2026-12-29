#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import session_scope
from m8flow_core.models.bpmn_process import BpmnProcessModel
from m8flow_core.models.bpmn_process_definition import (
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.future_task import FutureTaskModel
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import (
    WORKFLOW_STATE_JSON_DATA_KEY,
    ProcessInstanceModel,
)
from m8flow_core.models.scheduler_job import SchedulerJobModel, SchedulerJobType
from m8flow_core.models.task import TaskModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.models.work_item_user import WorkItemUserModel
from m8flow_core.services import cron_timers, scheduler_runtime, workflow_runtime
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.error_escalation_runtime import ERROR_DETAILS_KEY
from m8flow_core.services.scheduler_jobs import (
    delete_scheduler_job,
    upsert_scheduler_job,
)
from m8flow_core.services.workflow_engine import _restore_workflow

INTERMEDIATE_TIMER_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Runtime"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_runtime" isExecutable="true">
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_1" targetRef="TimerCatch_1" />
    <bpmn:intermediateCatchEvent id="TimerCatch_1" name="TimerCatch_1">
      <bpmn:incoming>Flow_1</bpmn:incoming>
      <bpmn:outgoing>Flow_2</bpmn:outgoing>
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
      </bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="Flow_2" sourceRef="TimerCatch_1" targetRef="Task_1" />
    <bpmn:userTask id="Task_1" name="Review Request" />
    <bpmn:sequenceFlow id="Flow_3" sourceRef="Task_1" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
  </bpmn:process>
</bpmn:definitions>
"""
)

INTERMEDIATE_TIMER_FAILING_SCRIPT_BPMN = INTERMEDIATE_TIMER_BPMN.replace(
    'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
    'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"\n'
    '  xmlns:m8flow="urn:m8flow:bpmn:extensions"',
).replace(
    '<bpmn:userTask id="Task_1" name="Review Request" />',
    """<bpmn:scriptTask id="Task_1" name="Fail after timer">
      <bpmn:extensionElements><m8flow:manualRetries>1</m8flow:manualRetries>
      </bpmn:extensionElements>
      <bpmn:script>script_succeeded = True</bpmn:script>
    </bpmn:scriptTask>""",
)

INTERMEDIATE_CRON_TIMER_LOOP_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"
  id="Definitions_Intermediate_Cron_Loop"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_intermediate_cron_loop" isExecutable="true">
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow
      id="Flow_1"
      sourceRef="StartEvent_1"
      targetRef="TimerCatch_1" />
    <bpmn:intermediateCatchEvent id="TimerCatch_1" name="TimerCatch_1">
      <bpmn:incoming>Flow_1</bpmn:incoming>
      <bpmn:incoming>Flow_3</bpmn:incoming>
      <bpmn:outgoing>Flow_2</bpmn:outgoing>
      <bpmn:timerEventDefinition>
        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">
          '0 0/5 * * * ?'
        </bpmn:timeCycle>
      </bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow
      id="Flow_2"
      sourceRef="TimerCatch_1"
      targetRef="CountBoundary" />
    <bpmn:serviceTask id="CountBoundary" name="CountBoundary">
      <bpmn:extensionElements>
        <spiffworkflow:serviceTaskOperator id="timer-test/Count" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow
      id="Flow_2a"
      sourceRef="CountBoundary"
      targetRef="LoopGateway" />
    <bpmn:exclusiveGateway id="LoopGateway" />
    <bpmn:sequenceFlow
      id="Flow_3"
      sourceRef="LoopGateway"
      targetRef="TimerCatch_1" />
  </bpmn:process>
</bpmn:definitions>
"""

TIMER_START_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Start_Runtime"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_start_runtime" isExecutable="true">
    <bpmn:startEvent id="StartEvent_timer_start" name="StartEvent_timer_start">
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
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
)

TIMER_START_LANE_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Start_Lane_Runtime"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_start_lane_runtime" isExecutable="true">
    <bpmn:laneSet id="LaneSet_1">
      <bpmn:lane id="Lane_Operations" name="Operations">
        <bpmn:flowNodeRef>Task_1</bpmn:flowNodeRef>
      </bpmn:lane>
    </bpmn:laneSet>
    <bpmn:startEvent id="StartEvent_timer_start" name="StartEvent_timer_start">
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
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
)

TIMER_START_CYCLE_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Start_Cycle_Runtime"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_start_cycle_runtime" isExecutable="true">
    <bpmn:startEvent id="StartEvent_timer_cycle" name="StartEvent_timer_cycle">
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'
        "'R3/PT5M'</bpmn:timeCycle>\n"
    )
    + """
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:sequenceFlow
      id="Flow_1"
      sourceRef="StartEvent_timer_cycle"
      targetRef="Task_1"
    />
    <bpmn:userTask id="Task_1" name="Review Request" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_1" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
  </bpmn:process>
</bpmn:definitions>
"""
)

TIMER_START_CRON_REVIEW_BPMN = (
    TIMER_START_CYCLE_BPMN.replace("'R3/PT5M'", "'0 0/5 * * * ?'")
    .replace('targetRef="Task_1"', 'targetRef="PrepareReview"', 1)
    .replace(
        '<bpmn:userTask id="Task_1" name="Review Request" />',
        """<bpmn:scriptTask id="PrepareReview" name="Prepare review">
      <bpmn:script>review_ready = True</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:sequenceFlow id="Flow_prepare_review" sourceRef="PrepareReview"
                       targetRef="Task_1" />
    <bpmn:userTask id="Task_1" name="Review Request" />""",
    )
    .replace(
        "</bpmn:process>",
        """<bpmn:startEvent id="Start_manual" />
    <bpmn:sequenceFlow id="Flow_manual" sourceRef="Start_manual"
                       targetRef="OtherTask" />
    <bpmn:userTask id="OtherTask" name="Other review" />
    <bpmn:sequenceFlow id="Flow_other_end" sourceRef="OtherTask"
                       targetRef="EndEvent_manual" />
    <bpmn:endEvent id="EndEvent_manual" />
  </bpmn:process>""",
    )
)

TIMER_START_CYCLE_FAILING_SERVICE_BPMN = TIMER_START_CYCLE_BPMN.replace(
    'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
    'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"\n'
    '  xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
).replace(
    '<bpmn:userTask id="Task_1" name="Review Request" />',
    """<bpmn:serviceTask id="Task_1" name="Failing automatic task">
      <bpmn:extensionElements>
        <spiffworkflow:serviceTaskOperator id="timer-test/Fail" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>""",
)

TIMER_START_CYCLE_FAILING_SCRIPT_BPMN = TIMER_START_CYCLE_BPMN.replace(
    '<bpmn:userTask id="Task_1" name="Review Request" />',
    """<bpmn:scriptTask id="Task_1" name="Failing automatic script">
      <bpmn:script>raise Exception("timer automatic script failed")</bpmn:script>
    </bpmn:scriptTask>""",
)


class FailingTimerServiceTaskConnector:
    connector_key = "timer-test"

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (api.ServiceTaskCommandDefinition("timer-test", "Fail"),)

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        raise RuntimeError("automatic timer task failed")


class CountingTimerServiceTaskConnector:
    connector_key = "timer-test"

    def __init__(self) -> None:
        self.call_count = 0

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (api.ServiceTaskCommandDefinition("timer-test", "Count"),)

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        self.call_count += 1
        return api.ServiceTaskResult(payload={"operation_id": request.operation_id})


BOUNDARY_TIMER_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Boundary_Timer_Runtime"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_boundary_timer_runtime" isExecutable="true">
    <bpmn:laneSet id="LaneSet_1">
      <bpmn:lane id="Lane_Operations" name="Operations">
        <bpmn:flowNodeRef>Task_review</bpmn:flowNodeRef>
        <bpmn:flowNodeRef>Task_timeout</bpmn:flowNodeRef>
      </bpmn:lane>
    </bpmn:laneSet>
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_1" targetRef="Task_review" />
    <bpmn:userTask id="Task_review" name="Review Request" />
    <bpmn:boundaryEvent
      id="BoundaryEvent_timeout"
      attachedToRef="Task_review"
      cancelActivity="true">
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
      </bpmn:timerEventDefinition>
    </bpmn:boundaryEvent>
    <bpmn:sequenceFlow
      id="Flow_timeout"
      sourceRef="BoundaryEvent_timeout"
      targetRef="Task_timeout"
    />
    <bpmn:userTask id="Task_timeout" name="Handle Timeout" />
    <bpmn:sequenceFlow
      id="Flow_2"
      sourceRef="Task_review"
      targetRef="EndEvent_review"
    />
    <bpmn:endEvent id="EndEvent_review" />
    <bpmn:sequenceFlow
      id="Flow_3"
      sourceRef="Task_timeout"
      targetRef="EndEvent_timeout"
    />
    <bpmn:endEvent id="EndEvent_timeout" />
  </bpmn:process>
</bpmn:definitions>
"""
)

NON_INTERRUPT_CRON_BOUNDARY_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"
  id="Definitions_Noninterrupting_Cron_Boundary"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_noninterrupting_cron_boundary" isExecutable="true">
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_1" targetRef="Task_review" />
    <bpmn:userTask id="Task_review" name="Review Request" />
    <bpmn:boundaryEvent
      id="BoundaryEvent_reminder"
      attachedToRef="Task_review"
      cancelActivity="false">
      <bpmn:timerEventDefinition>
        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">
          '0 0/5 * * * ?'
        </bpmn:timeCycle>
      </bpmn:timerEventDefinition>
    </bpmn:boundaryEvent>
    <bpmn:sequenceFlow
      id="Flow_reminder"
      sourceRef="BoundaryEvent_reminder"
      targetRef="Task_count_reminder" />
    <bpmn:serviceTask id="Task_count_reminder" name="Count Reminder">
      <bpmn:extensionElements>
        <spiffworkflow:serviceTaskOperator id="timer-test/Count" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow
      id="Flow_reminder_end"
      sourceRef="Task_count_reminder"
      targetRef="EndEvent_reminder" />
    <bpmn:endEvent id="EndEvent_reminder" />
    <bpmn:sequenceFlow
      id="Flow_review"
      sourceRef="Task_review"
      targetRef="EndEvent_review" />
    <bpmn:endEvent id="EndEvent_review" />
  </bpmn:process>
</bpmn:definitions>
"""

TIMER_EVENT_SUBPROCESS_BPMN = (
    """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Timer_Event_Subprocess"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_timer_event_subprocess" isExecutable="true">
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_1" targetRef="TimerCatch_1" />
    <bpmn:intermediateCatchEvent id="TimerCatch_1" name="TimerCatch_1">
      <bpmn:timerEventDefinition>
"""
    + (
        '        <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2099-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
      </bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="Flow_2" sourceRef="TimerCatch_1" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
    <bpmn:subProcess id="Reminder" triggeredByEvent="true">
      <bpmn:startEvent id="ReminderStart" isInterrupting="false">
        <bpmn:timerEventDefinition>
"""
    + (
        '          <bpmn:timeDate xsi:type="bpmn:tFormalExpression">'
        "'2098-01-01T00:00:00+00:00'</bpmn:timeDate>\n"
    )
    + """
        </bpmn:timerEventDefinition>
      </bpmn:startEvent>
      <bpmn:sequenceFlow
        id="Flow_r1"
        sourceRef="ReminderStart"
        targetRef="Task_reminder"
      />
      <bpmn:scriptTask id="Task_reminder" name="Send Reminder">
        <bpmn:script>reminder_sent = True</bpmn:script>
      </bpmn:scriptTask>
      <bpmn:sequenceFlow
        id="Flow_r2"
        sourceRef="Task_reminder"
        targetRef="ReminderEnd"
      />
      <bpmn:endEvent id="ReminderEnd" />
    </bpmn:subProcess>
  </bpmn:process>
</bpmn:definitions>
"""
)

CRON_TIMER_EVENT_SUBPROCESS_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"
  id="Definitions_Cron_Timer_Event_Subprocess"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="Process_cron_timer_event_subprocess" isExecutable="true">
    <bpmn:startEvent id="StartEvent_1" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="StartEvent_1" targetRef="Task_review" />
    <bpmn:userTask id="Task_review" name="Review Request" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_review" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
    <bpmn:subProcess id="Reminder" triggeredByEvent="true">
      <bpmn:startEvent id="ReminderStart" isInterrupting="false">
        <bpmn:timerEventDefinition>
          <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">
            '0 0/5 * * * ?'
          </bpmn:timeCycle>
        </bpmn:timerEventDefinition>
      </bpmn:startEvent>
      <bpmn:sequenceFlow
        id="Flow_reminder"
        sourceRef="ReminderStart"
        targetRef="Task_count_reminder" />
      <bpmn:serviceTask id="Task_count_reminder" name="Count Reminder">
        <bpmn:extensionElements>
          <spiffworkflow:serviceTaskOperator id="timer-test/Count" />
        </bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:sequenceFlow
        id="Flow_reminder_end"
        sourceRef="Task_count_reminder"
        targetRef="EndEvent_reminder" />
      <bpmn:endEvent id="EndEvent_reminder" />
    </bpmn:subProcess>
  </bpmn:process>
</bpmn:definitions>
"""


def test_run_due_scheduler_jobs_reschedules_stale_due_timer(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    process_instance = _initialize_waiting_timer_process(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    expected_run_at = scheduler_job.run_at
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-worker",
        tenant_id=tenant.id,
    )

    assert processed_count == 1
    session.expire_all()

    process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    assert process_instance.status == api.ProcessInstanceStatus.waiting.value
    assert scheduler_job.run_at == expected_run_at
    assert scheduler_job.locked_by is None
    assert scheduler_job.locked_at is None
    assert (
        api.execute_query(
            session,
            api.GetPendingTasksQuery(
                tenant_id=tenant.id,
                user_id=user.id,
            ),
        )
        == []
    )


def test_run_due_scheduler_jobs_advances_past_due_intermediate_timer(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    process_instance = _initialize_waiting_timer_process(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
    )
    timer_task = next(
        task
        for task in process_instance.tasks
        if task.task_definition.bpmn_identifier == "TimerCatch_1"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=timer_task.guid,
        event_value="1970-01-01T00:00:00+00:00",
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-worker",
        tenant_id=tenant.id,
    )

    assert processed_count == 1
    session.expire_all()

    process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )
    scheduler_jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
    )

    assert process_instance.status == api.ProcessInstanceStatus.user_input_required
    assert len(pending_tasks) == 1
    assert pending_tasks[0].task_name == "Task_1"
    assert scheduler_jobs == []


def test_delayed_intermediate_cron_timer_skips_missed_boundaries(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant, user = _seed_timer_actor(session)
    poll_time = datetime(2026, 12, 15, 12, 17, tzinfo=UTC)
    scheduled_at = datetime(2026, 12, 14, 12, 5, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: poll_time)
    connector = CountingTimerServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        definition = _import_process_definition(
            session,
            tenant_id=tenant.id,
            user_id=user.id,
            bpmn_identifier="intermediate-cron-timer-loop",
            bpmn_name="Intermediate Cron Timer Loop",
            source_bpmn_xml=INTERMEDIATE_CRON_TIMER_LOOP_BPMN,
        )
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                started_at=scheduled_at - timedelta(minutes=5),
            ),
        )
    timer_task = next(
        task
        for task in process_instance.tasks
        if task.task_definition.bpmn_identifier == "TimerCatch_1"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=timer_task.guid,
        event_value={
            "cycles": -1,
            "cron": "0 0/5 * * * ?",
            "next": scheduled_at.isoformat(),
            "timezone": "UTC",
        },
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = scheduled_at
    session.flush()

    observed: list[tuple[int, datetime]] = []
    with api.service_task_registry_scope(registry):
        for _ in range(2):
            processed = api.run_due_scheduler_jobs(
                session,
                now=poll_time,
                tenant_id=tenant.id,
            )
            session.commit()
            session.expire_all()

            scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
            observed.append((processed, scheduler_job.run_at))

    next_boundary = poll_time.replace(minute=20, second=0)
    assert observed == [(1, next_boundary), (0, next_boundary)]

    process_instance = session.get(ProcessInstanceModel, process_instance.id)
    assert process_instance is not None
    assert process_instance.status == api.ProcessInstanceStatus.waiting.value
    assert connector.call_count == 1


@pytest.mark.parametrize(
    ("bpmn_identifier", "bpmn_name", "source_bpmn_xml", "timer_task_spec_name"),
    [
        pytest.param(
            "noninterrupting-cron-boundary",
            "Noninterrupting Cron Boundary",
            NON_INTERRUPT_CRON_BOUNDARY_BPMN,
            "BoundaryEvent_reminder",
            id="noninterrupting-boundary",
        ),
        pytest.param(
            "cron-timer-event-subprocess",
            "Cron Timer Event Subprocess",
            CRON_TIMER_EVENT_SUBPROCESS_BPMN,
            "ReminderStart",
            id="event-subprocess",
        ),
    ],
)
def test_delayed_noninterrupting_cron_timer_skips_missed_boundaries(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    bpmn_identifier: str,
    bpmn_name: str,
    source_bpmn_xml: str,
    timer_task_spec_name: str,
) -> None:
    tenant, user = _seed_timer_actor(session)
    poll_time = datetime(2026, 12, 15, 12, 17, tzinfo=UTC)
    scheduled_at = datetime(2026, 12, 14, 12, 5, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: poll_time)
    connector = CountingTimerServiceTaskConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        definition = _import_process_definition(
            session,
            tenant_id=tenant.id,
            user_id=user.id,
            bpmn_identifier=bpmn_identifier,
            bpmn_name=bpmn_name,
            source_bpmn_xml=source_bpmn_xml,
        )
        process_instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                started_at=scheduled_at - timedelta(minutes=5),
            ),
        )

    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_task = next(
        payload
        for payload in scheduler_job.payload_json["timer_tasks"]
        if payload["task_spec_name"] == timer_task_spec_name
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=timer_task["task_guid"],
        event_value={
            "cycles": -1,
            "cron": "0 0/5 * * * ?",
            "next": scheduled_at.isoformat(),
            "timezone": "UTC",
        },
    )
    scheduler_job.run_at = scheduled_at
    session.flush()

    observed: list[tuple[int, datetime]] = []
    with api.service_task_registry_scope(registry):
        for _ in range(2):
            processed = api.run_due_scheduler_jobs(
                session,
                now=poll_time,
                tenant_id=tenant.id,
            )
            session.commit()
            session.expire_all()

            scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
            observed.append((processed, scheduler_job.run_at))

    next_boundary = poll_time.replace(minute=20, second=0)
    assert observed == [(1, next_boundary), (0, next_boundary)]

    process_instance = session.get(ProcessInstanceModel, process_instance.id)
    assert process_instance is not None
    assert process_instance.status == api.ProcessInstanceStatus.user_input_required
    assert connector.call_count == 1


def test_intermediate_timer_script_failure_records_retryable_task_run(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="intermediate-timer-script-failure",
        bpmn_name="Intermediate Timer Script Failure",
        source_bpmn_xml=INTERMEDIATE_TIMER_FAILING_SCRIPT_BPMN,
    )
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    timer_task = next(
        task
        for task in process_instance.tasks
        if task.task_definition.bpmn_identifier == "TimerCatch_1"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=timer_task.guid,
        event_value="1970-01-01T00:00:00+00:00",
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_once(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("timer script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_once)

    with pytest.raises(api.BpmnCoreError, match="Scheduled job"):
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(0, UTC),
            tenant_id=tenant.id,
        )

    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    failed_events = [
        event
        for event in events
        if event.event_type == api.TaskEventType.task_failed.value
    ]
    assert process_instance.status == api.ProcessInstanceStatus.error.value
    assert len(failed_events) == 1
    assert failed_events[0].task_guid is not None
    details = _saved_error_details(process_instance, failed_events[0].task_guid)
    assert details is not None
    assert "timer script failed" in details["message"]
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == SchedulerJobType.intermediate_timer,
            )
        )
        is None
    )
    assert (
        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=process_instance.id,
                task_run_id=failed_events[0].task_guid,
                user_id=user.id,
            ),
        ).status
        == api.ProcessInstanceStatus.complete.value
    )
    assert calls == 2
    assert _saved_error_details(process_instance, failed_events[0].task_guid) is None


def _saved_error_details(
    process_instance: ProcessInstanceModel, task_guid: str
) -> dict[str, str] | None:
    workflow = _restore_workflow(process_instance.workflow_state_json)
    task = workflow.get_task_from_id(UUID(task_guid))
    return task.internal_data.get(ERROR_DETAILS_KEY)


def test_intermediate_timer_script_failure_survives_session_rollback(
    engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    if engine.dialect.name == "sqlite":
        pytest.xfail(
            "SQLite cannot reliably validate autonomous failure-state "
            "persistence while the scheduler transaction is still open."
        )

    with session_scope(engine) as setup_session:
        tenant, user = _seed_timer_actor(setup_session)
        definition = _import_process_definition(
            setup_session,
            tenant_id=tenant.id,
            user_id=user.id,
            bpmn_identifier="intermediate-timer-script-rollback",
            bpmn_name="Intermediate Timer Script Rollback",
            source_bpmn_xml=INTERMEDIATE_TIMER_FAILING_SCRIPT_BPMN,
        )
        process_instance = api.execute_command(
            setup_session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                started_at=datetime.fromtimestamp(20, UTC),
            ),
        )
        timer_task = next(
            task
            for task in process_instance.tasks
            if task.task_definition.bpmn_identifier == "TimerCatch_1"
        )
        _set_waiting_timer_event_value(
            setup_session,
            process_instance=process_instance,
            task_guid=timer_task.guid,
            event_value="1970-01-01T00:00:00+00:00",
        )
        scheduler_job = _load_scheduler_job(setup_session, tenant_id=tenant.id)
        scheduler_job.run_at = datetime.fromtimestamp(1000, UTC)
        tenant_id = tenant.id
        user_id = user.id
        process_instance_id = process_instance.id

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_once(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("timer script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_once)
    with pytest.raises(api.BpmnCoreError, match="Scheduled job"):
        with session_scope(engine) as runtime_session:
            api.run_due_scheduler_jobs(
                runtime_session,
                now=datetime.fromtimestamp(1000, UTC),
                tenant_id=tenant_id,
            )

    with session_scope(engine) as verification_session:
        failed_instance = api.execute_query(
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
        failed_events = [
            event
            for event in events
            if event.event_type == api.TaskEventType.task_failed.value
        ]
        assert failed_instance.status == api.ProcessInstanceStatus.error
        assert len(failed_events) == 1
        assert failed_events[0].task_guid is not None
        details = _saved_error_details(failed_instance, failed_events[0].task_guid)
        assert details is not None
        assert "timer script failed" in details["message"]
        assert (
            api.run_due_scheduler_jobs(
                verification_session,
                now=datetime.fromtimestamp(1010, UTC),
                tenant_id=tenant_id,
            )
            == 1
        )
        assert calls == 1

        retried = api.execute_command(
            verification_session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
                task_run_id=failed_events[0].task_guid,
                user_id=user_id,
                retried_at=datetime.fromtimestamp(1010, UTC),
            ),
        )
        assert retried.status == api.ProcessInstanceStatus.complete
        assert calls == 2


def test_signal_workflow_timer_failure_remains_caller_transactional(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = INTERMEDIATE_TIMER_FAILING_SCRIPT_BPMN.replace(
        '<bpmn:process id="Process_timer_runtime" isExecutable="true">',
        '<bpmn:signal id="unused_signal" name="Unused signal"/>\n'
        '<bpmn:process id="Process_timer_runtime" isExecutable="true">',
    ).replace(
        '<bpmn:startEvent id="StartEvent_1" />',
        '<bpmn:startEvent id="StartEvent_1" />\n'
        '<bpmn:startEvent id="SignalStart">'
        '<bpmn:signalEventDefinition signalRef="unused_signal"/>'
        "</bpmn:startEvent>\n"
        '<bpmn:sequenceFlow id="signal_flow" sourceRef="SignalStart" '
        'targetRef="SignalEnd"/>\n'
        '<bpmn:endEvent id="SignalEnd"/>',
    )
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="signal-timer-script-rollback",
        bpmn_name="Signal Timer Script Rollback",
        source_bpmn_xml=source,
    )
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    timer_task = next(
        task
        for task in process_instance.tasks
        if task.task_definition.bpmn_identifier == "TimerCatch_1"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=timer_task.guid,
        event_value="1970-01-01T00:00:00+00:00",
    )
    _load_scheduler_job(session, tenant_id=tenant.id).run_at = datetime.fromtimestamp(
        1000, UTC
    )
    session.commit()

    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    calls = 0

    def fail_once(script_engine, task, script, external_context=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise script_engine.create_task_exec_exception(
                task, script, RuntimeError("timer script failed")
            )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_once)
    with pytest.raises(api.BpmnCoreError, match="Scheduled job"):
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(1000, UTC),
            tenant_id=tenant.id,
        )
    assert process_instance.status == api.ProcessInstanceStatus.error.value
    session.rollback()
    session.expire_all()

    restored = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id, process_instance_id=process_instance.id
        ),
    )
    assert restored.status == api.ProcessInstanceStatus.waiting.value
    assert not any(
        event.event_type == api.TaskEventType.task_failed.value for event in events
    )
    assert _load_scheduler_job(session, tenant_id=tenant.id).locked_by is None

    assert (
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(1010, UTC),
            tenant_id=tenant.id,
        )
        == 1
    )
    assert calls == 2
    assert restored.status == api.ProcessInstanceStatus.complete.value


def test_run_due_scheduler_jobs_executes_interrupting_boundary_timer(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="boundary-timer-runtime-process",
        bpmn_name="Boundary Timer Runtime Process",
        source_bpmn_xml=BOUNDARY_TIMER_BPMN,
        properties_json={
            "lane_owners": {
                "Operations": [user.username],
            }
        },
    )
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    boundary_task = next(
        task
        for task in process_instance.tasks
        if task.task_definition.bpmn_identifier == "BoundaryEvent_timeout"
    )
    original_pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )
    original_review_human_task = next(
        task for task in original_pending_tasks if task.task_name == "Task_review"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=boundary_task.guid,
        event_value="1970-01-01T00:00:00+00:00",
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-boundary-timer-worker",
        tenant_id=tenant.id,
    )

    assert processed_count == 1
    session.expire_all()

    process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )
    scheduler_jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )

    cancelled_review_human_task = session.get(
        WorkItemModel,
        original_review_human_task.id,
    )
    assert cancelled_review_human_task is not None

    assert (
        process_instance.status == api.ProcessInstanceStatus.user_input_required.value
    )
    assert [task.task_name for task in pending_tasks] == ["Task_timeout"]
    assert pending_tasks[0].task_status == "READY"
    assert scheduler_jobs == []
    assert cancelled_review_human_task.completed is True
    assert cancelled_review_human_task.task_status == "CANCELLED"
    assert [event.event_type for event in events] == [
        api.ProcessLifecycleEventType.process_instance_created.value,
        api.TaskEventType.task_cancelled.value,
    ]


def test_timer_event_subprocess_is_scheduled_as_an_intermediate_timer(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-event-subprocess-process",
        bpmn_name="Timer Event Subprocess Process",
        source_bpmn_xml=TIMER_EVENT_SUBPROCESS_BPMN,
    )

    # The event subprocess start is not a process start: importing must not
    # create a timer_start job that would start new instances.
    assert (
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
        == []
    )

    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )

    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    assert process_instance.status == api.ProcessInstanceStatus.waiting.value
    assert scheduler_job.job_type == "intermediate_timer"
    assert scheduler_job.run_at == datetime(2098, 1, 1, tzinfo=UTC)
    assert sorted(
        payload["task_spec_name"]
        for payload in scheduler_job.payload_json["timer_tasks"]
    ) == ["ReminderStart", "TimerCatch_1"]


def test_run_due_scheduler_jobs_fires_timer_event_subprocess(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-event-subprocess-process",
        bpmn_name="Timer Event Subprocess Process",
        source_bpmn_xml=TIMER_EVENT_SUBPROCESS_BPMN,
    )
    process_instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    reminder_start_guid = next(
        payload["task_guid"]
        for payload in scheduler_job.payload_json["timer_tasks"]
        if payload["task_spec_name"] == "ReminderStart"
    )
    _set_waiting_timer_event_value(
        session,
        process_instance=process_instance,
        task_guid=reminder_start_guid,
        event_value="1970-01-01T00:00:00+00:00",
    )
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-event-subprocess-worker",
        tenant_id=tenant.id,
    )

    assert processed_count == 1
    session.expire_all()

    process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)

    # Non-interrupting: the reminder runs to completion and only the main
    # timer is left waiting.
    assert process_instance.status == api.ProcessInstanceStatus.waiting.value
    assert scheduler_job.run_at == datetime(2099, 1, 1, tzinfo=UTC)
    assert [
        payload["task_spec_name"]
        for payload in scheduler_job.payload_json["timer_tasks"]
    ] == ["TimerCatch_1"]


def test_run_due_scheduler_jobs_executes_scheduled_process_retry(
    session: Session,
) -> None:
    tenant, user, process_instance, human_task = _seed_errored_retry_process(session)
    api.execute_command(
        session,
        api.ScheduleProcessInstanceRetryCommand(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
            user_id=user.id,
            retry_at=datetime.fromtimestamp(200, UTC),
            scheduled_at=datetime.fromtimestamp(190, UTC),
        ),
    )

    processed_count = api.run_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(200, UTC),
        worker_id="inline-retry-worker",
        tenant_id=tenant.id,
    )

    assert processed_count == 1
    session.expire_all()

    process_instance = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )
    scheduler_jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
    )
    events = api.execute_query(
        session,
        api.GetProcessInstanceEventsQuery(
            tenant_id=tenant.id,
            process_instance_id=process_instance.id,
        ),
    )

    assert process_instance.status == api.ProcessInstanceStatus.running.value
    assert process_instance.ended_at is None
    assert len(pending_tasks) == 1
    assert pending_tasks[0].id == human_task.id
    assert pending_tasks[0].task_status == "READY"
    assert scheduler_jobs == []
    assert [event.event_type for event in events] == [
        api.ProcessLifecycleEventType.process_instance_error.value,
        api.ProcessLifecycleEventType.process_instance_retried.value,
    ]


def test_run_due_scheduler_jobs_executes_timer_start_job(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-runtime-process",
        bpmn_name="Timer Start Runtime Process",
        source_bpmn_xml=TIMER_START_BPMN,
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    scheduled_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )
    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )

    assert scheduled_count == 1
    assert processed_count == 1
    session.expire_all()

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    scheduler_jobs = list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id
            )
        ).all()
    )

    assert len(process_instances) == 1
    assert process_instances[0].bpmn_process_definition_id == definition.id
    assert process_instances[0].process_initiator_id != user.id
    assert process_instances[0].status == api.ProcessInstanceStatus.user_input_required
    assert len(process_instances[0].work_items) == 1
    assert process_instances[0].work_items[0].task_status == "READY"
    assert process_instances[0].work_items[0].lane_assignment_id is None
    assert [
        (assignment.user_id, assignment.added_by)
        for assignment in process_instances[0].work_items[0].work_item_users
    ] == [(process_instances[0].process_initiator_id, "process_initiator")]
    assert scheduler_jobs == []


def test_run_due_scheduler_jobs_uses_definition_lane_owners_for_timer_start(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-lane-runtime-process",
        bpmn_name="Timer Start Lane Runtime Process",
        source_bpmn_xml=TIMER_START_LANE_BPMN,
        properties_json={
            "lane_owners": {
                "Operations": [user.username],
            }
        },
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    scheduled_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )
    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )

    assert scheduled_count == 1
    assert processed_count == 1
    session.expire_all()

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )

    assert len(process_instances) == 1
    assert process_instances[0].bpmn_process_definition_id == definition.id
    assert process_instances[0].work_items[0].lane_name == "Operations"
    assert process_instances[0].work_items[0].json_metadata["lane_owners"] == {
        "Operations": [user.username]
    }
    assert len(pending_tasks) == 1
    assert pending_tasks[0].process_instance_id == process_instances[0].id


def test_run_due_scheduler_jobs_executes_past_due_timer_start_definition(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-past-due-runtime-process",
        bpmn_name="Timer Start Past Due Runtime Process",
        source_bpmn_xml=TIMER_START_LANE_BPMN,
        properties_json={
            "lane_owners": {
                "Operations": [user.username],
            }
        },
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    definition.source_bpmn_xml = TIMER_START_LANE_BPMN.replace(
        "2099-01-01T00:00:00+00:00",
        "1970-01-01T00:00:00+00:00",
    )
    session.flush()

    scheduled_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )
    processed_count = api.run_due_scheduler_jobs(
        session,
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )

    assert scheduled_count == 1
    assert processed_count == 1
    session.expire_all()

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    pending_tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(
            tenant_id=tenant.id,
            user_id=user.id,
        ),
    )

    assert len(process_instances) == 1
    assert process_instances[0].bpmn_process_definition_id == definition.id
    assert process_instances[0].status == api.ProcessInstanceStatus.user_input_required
    assert len(process_instances[0].work_items) == 1
    assert len(pending_tasks) == 1
    assert pending_tasks[0].process_instance_id == process_instances[0].id


def test_run_due_scheduler_jobs_reschedules_recurring_timer_start_job(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-cycle-runtime-process",
        bpmn_name="Timer Start Cycle Runtime Process",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    scheduler_job = _load_scheduler_job(session, tenant_id=tenant.id)
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    scheduler_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-cycle-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    session.flush()

    scheduled_count = api.run_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(0, UTC),
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )
    assert scheduled_count == 1
    assert (
        api.execute_query(
            session,
            api.ListProcessInstancesQuery(tenant_id=tenant.id),
        )
        == []
    )

    queued_count = api.run_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(0, UTC),
        worker_id="inline-timer-start-worker",
        tenant_id=tenant.id,
    )

    assert queued_count == 1
    session.expire_all()

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    scheduler_job = _load_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_type="timer_start",
    )
    human_tasks = list(
        session.scalars(select(WorkItemModel).order_by(WorkItemModel.id)).all()
    )

    assert len(process_instances) == 1
    assert len(human_tasks) == 1
    assert human_tasks[0].process_instance_id == process_instances[0].id
    assert human_tasks[0].task_name == "Task_1"
    assert scheduler_job.job_type == "timer_start"
    assert scheduler_job.run_at.timestamp() == 300
    assert scheduler_job.payload_json == {
        "scheduled_from": "timer_start_runtime",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 2,
                "duration": 300.0,
                "next": "1970-01-01T00:05:00+00:00",
            },
            "run_at_in_seconds": 300,
            "task_guid": "timer-start-cycle-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }


def test_cron_timer_start_occurrence_creates_instance_and_advances_schedule(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    clock = [datetime(2026, 12, 9, 8, 0, tzinfo=UTC)]
    monkeypatch.setattr(cron_timers, "utc_now", lambda: clock[0])
    source = TIMER_START_CYCLE_BPMN.replace("'R3/PT5M'", "'0 0/1 * * * ?'")
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-cron-runtime",
        bpmn_name="Timer Start Cron Runtime",
        source_bpmn_xml=source,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    assert timer_job.bpmn_process_definition_id == definition.id
    assert timer_job.run_at == datetime(2026, 12, 9, 8, 1, tzinfo=UTC)

    fire_at = datetime(2026, 12, 9, 8, 1, tzinfo=UTC)
    clock[0] = fire_at
    assert api.run_due_scheduler_jobs(session, now=fire_at, tenant_id=tenant.id) == 1
    timer_job = _load_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_type=SchedulerJobType.timer_start.value,
    )
    assert timer_job.run_at == datetime(2026, 12, 9, 8, 2, tzinfo=UTC)
    event_value = timer_job.payload_json["timer_task"]["event_value"]
    assert event_value["cron"] == "0 0/1 * * * ?"
    assert event_value["next"] == "2026-12-09T08:02:00+00:00"
    session.commit()
    session.expire_all()

    clock[0] = datetime(2026, 12, 9, 8, 1, 1, tzinfo=UTC)
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=clock[0],
            tenant_id=tenant.id,
        )
        == 1
    )
    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 1
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(work_items) == 1
    restored_workflow = _restore_workflow(instances[0].workflow_state_json)
    assert (
        restored_workflow.spec.task_specs[
            "StartEvent_timer_cycle"
        ].event_definition.__class__.__name__
        == "CronCycleTimerEventDefinition"
    )
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
            )
        )
    )
    assert len(work_items) == 1
    assert work_items[0].task_name == "Task_1"

    # Leave the first timer-started instance open, persist it, then make the
    # next cadence due. The recurring schedule must create a distinct second
    # instance without waiting for work on the first one to finish.
    session.commit()
    session.expire_all()
    second_fire_at = datetime(2026, 12, 9, 8, 2, tzinfo=UTC)
    clock[0] = second_fire_at
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=second_fire_at,
            tenant_id=tenant.id,
        )
        == 1
    )
    timer_job = _load_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_type=SchedulerJobType.timer_start.value,
    )
    assert timer_job.run_at == datetime(2026, 12, 9, 8, 3, tzinfo=UTC)
    session.commit()
    session.expire_all()

    clock[0] = second_fire_at + timedelta(seconds=1)
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=clock[0],
            tenant_id=tenant.id,
        )
        == 1
    )
    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in instances
    )
    open_work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id.in_(
                    [instance.id for instance in instances]
                ),
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(open_work_items) == 2
    assert {item.task_name for item in open_work_items} == {"Task_1"}


def test_cron_timer_start_occurrences_fire_once_using_the_real_cron_clock(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    now = datetime.now(UTC)
    current_boundary = now.replace(
        minute=(now.minute // 5) * 5,
        second=0,
        microsecond=0,
    )
    first_fire = current_boundary - timedelta(minutes=5)
    second_fire = current_boundary
    calculate_next_cron_datetime = cron_timers.next_cron_datetime

    def reject_historical_catch_up(expression: str, after: datetime) -> datetime | None:
        assert after.year > 2000, "timer-start cron recurrence replayed from 1970"
        return calculate_next_cron_datetime(expression, after)

    # Keep utc_now() real; guard only against the historical-date recurrence
    # loop so a regression fails promptly instead of hanging the test worker.
    monkeypatch.setattr(
        cron_timers,
        "next_cron_datetime",
        reject_historical_catch_up,
    )
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-cron-real-clock",
        bpmn_name="Timer Start Cron Real Clock",
        source_bpmn_xml=TIMER_START_CRON_REVIEW_BPMN,
    )

    timer_job = _load_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_type=SchedulerJobType.timer_start.value,
    )
    timer_task_payload = dict(timer_job.payload_json["timer_task"])
    event_value = dict(timer_task_payload["event_value"])
    assert event_value["cron"] == "0 0/5 * * * ?"
    event_value["next"] = first_fire.isoformat()
    timer_task_payload["event_value"] = event_value
    timer_task_payload["run_at_in_seconds"] = int(first_fire.timestamp())
    timer_job.payload_json = {
        **timer_job.payload_json,
        "timer_task": timer_task_payload,
    }
    timer_job.run_at = first_fire
    session.flush()

    # The core cron clock is real. Move only the persisted schedule to due
    # boundaries so the test can exercise two occurrences without waiting.
    assert api.run_due_scheduler_jobs(session, now=now, tenant_id=tenant.id) == 1
    session.commit()
    session.expire_all()
    assert api.run_due_scheduler_jobs(session, now=now, tenant_id=tenant.id) == 1
    session.commit()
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
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    open_work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(open_work_items) == 1
    assert open_work_items[0].task_name == "Task_1"

    assert api.run_due_scheduler_jobs(session, now=now, tenant_id=tenant.id) == 1
    session.commit()
    session.expire_all()
    assert api.run_due_scheduler_jobs(session, now=now, tenant_id=tenant.id) == 1
    session.commit()
    session.expire_all()

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    assert len(instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in instances
    )
    open_work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id.in_(
                    [instance.id for instance in instances]
                ),
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(open_work_items) == 2
    assert {item.task_name for item in open_work_items} == {"Task_1"}

    timer_job = _load_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_type=SchedulerJobType.timer_start.value,
    )
    next_fire = second_fire + timedelta(minutes=5)
    assert timer_job.run_at == next_fire
    assert timer_job.payload_json["timer_task"]["event_value"]["next"] == (
        next_fire.isoformat()
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type
                == SchedulerJobType.timer_start_occurrence.value,
            )
        )
        is None
    )


def test_forced_due_cron_timer_uses_occurrence_time_instead_of_epoch() -> None:
    occurred_at = datetime.now(UTC) - timedelta(minutes=1)

    event_value = workflow_runtime._forced_due_timer_event_value(
        {
            "cron": "0 0/5 * * * ?",
            "next": "1970-01-01T00:00:00+00:00",
        },
        due_at=occurred_at,
        timer_start_occurrence=True,
    )

    assert isinstance(event_value, dict)
    assert event_value["next"] == occurred_at.isoformat()
    assert event_value["timer_start_occurrence_once"] is True


def test_forced_due_timer_uses_cron_clock_for_future_occurrences(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cron_now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: cron_now)
    future_due_at = cron_now + timedelta(days=1)

    event_value = workflow_runtime._forced_due_timer_event_value(
        "2099-01-01T00:00:00+00:00",
        due_at=future_due_at,
    )

    assert isinstance(event_value, str)
    assert datetime.fromisoformat(event_value) == cron_now - timedelta(seconds=1)


def test_timer_start_occurrence_fires_when_due_time_is_ahead_of_cron_clock(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant, user = _seed_timer_actor(session)
    cron_now = datetime(2026, 12, 9, 8, 0, tzinfo=UTC)
    monkeypatch.setattr(cron_timers, "utc_now", lambda: cron_now)
    source = TIMER_START_CYCLE_BPMN.replace("'R3/PT5M'", "'0 0/1 * * * ?'")
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-cron-clock-seam",
        bpmn_name="Timer Start Cron Clock Seam",
        source_bpmn_xml=source,
    )
    fire_at = cron_now + timedelta(minutes=1)

    # The poll declares this occurrence due while the cron clock seam remains
    # behind it. The forced BPMN event must still become ready under that clock.
    assert api.run_due_scheduler_jobs(session, now=fire_at, tenant_id=tenant.id) == 1
    assert api.run_due_scheduler_jobs(session, now=fire_at, tenant_id=tenant.id) == 1

    instances = list(
        session.scalars(
            select(ProcessInstanceModel).where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.bpmn_process_definition_id == definition.id,
            )
        )
    )
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    open_work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(open_work_items) == 1
    assert open_work_items[0].task_name == "Task_1"


def test_forced_due_recurring_timer_preserves_its_scheduled_boundary() -> None:
    scheduled_at = datetime(2026, 12, 14, 12, 5, tzinfo=UTC)
    original_event_value = {
        "cron": "0 0/5 * * * ?",
        "next": scheduled_at.isoformat(),
    }

    forced_event_value = workflow_runtime._forced_due_timer_event_value(
        original_event_value,
        due_at=workflow_runtime._timer_event_due_at(original_event_value),
    )

    assert isinstance(forced_event_value, dict)
    assert forced_event_value["next"] == scheduled_at.isoformat()
    assert "timer_start_occurrence_once" not in forced_event_value


def test_cron_timer_start_removes_schedule_after_last_year_occurrence(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    clock = [datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC)]
    monkeypatch.setattr(cron_timers, "utc_now", lambda: clock[0])
    source = TIMER_START_CYCLE_BPMN.replace("'R3/PT5M'", "'0 0 0 1 1 ? 2027'")
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-cron-final-year",
        bpmn_name="Timer Start Cron Final Year",
        source_bpmn_xml=source,
    )
    due_at = datetime(2027, 1, 1, tzinfo=UTC)
    clock[0] = due_at

    assert api.run_due_scheduler_jobs(session, now=due_at, tenant_id=tenant.id) == 1
    assert (
        session.scalar(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == SchedulerJobType.timer_start.value,
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type
                == SchedulerJobType.timer_start_occurrence.value,
            )
        )
        is not None
    )

    clock[0] = due_at + timedelta(seconds=1)
    assert (
        api.run_due_scheduler_jobs(
            session,
            now=clock[0],
            tenant_id=tenant.id,
        )
        == 1
    )
    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 1
    final_occurrence_work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert len(final_occurrence_work_items) == 1


def test_unbounded_timer_start_cycle_keeps_rescheduling_after_multiple_fires(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    source = TIMER_START_CYCLE_BPMN.replace("'R3/PT5M'", "'R/PT5M'")
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-unbounded-cycle",
        bpmn_name="Timer Start Unbounded Cycle",
        source_bpmn_xml=source,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_task = dict(timer_job.payload_json["timer_task"])
    event_value = dict(timer_task["event_value"])
    assert event_value["cycles"] == -1
    event_value["next"] = "1970-01-01T00:00:00+00:00"
    timer_task["event_value"] = event_value
    timer_task["run_at_in_seconds"] = 0
    timer_job.payload_json = {
        **timer_job.payload_json,
        "timer_task": timer_task,
    }
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    session.commit()

    for occurrence_number, now_in_seconds in enumerate((0, 300, 600), start=1):
        assert (
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(now_in_seconds, UTC),
                tenant_id=tenant.id,
            )
            == 1
        )
        session.commit()

        timer_job = _load_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_type=SchedulerJobType.timer_start.value,
        )
        assert timer_job.run_at.timestamp() == now_in_seconds + 300
        next_event_value = timer_job.payload_json["timer_task"]["event_value"]
        assert (
            next_event_value["next"]
            == datetime.fromtimestamp(now_in_seconds + 300, UTC).isoformat()
        )

        assert (
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(now_in_seconds, UTC),
                tenant_id=tenant.id,
            )
            == 1
        )
        session.commit()
        instances = api.execute_query(
            session,
            api.ListProcessInstancesQuery(tenant_id=tenant.id),
        )
        assert len(instances) == occurrence_number


def test_recurring_timer_creates_later_occurrence_while_first_instance_waits(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-overlapping-occurrences",
        bpmn_name="Timer Start Overlapping Occurrences",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-cycle-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    session.flush()

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    assert (
        api.execute_query(
            session,
            api.ListProcessInstancesQuery(tenant_id=tenant.id),
        )
        == []
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    first_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(first_instances) == 1
    assert first_instances[0].status == api.ProcessInstanceStatus.user_input_required
    recurring_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type="timer_start"
    )
    assert recurring_job.run_at.timestamp() == 300
    assert recurring_job.locked_by is None

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
        )
        == 1
    )
    assert (
        _load_scheduler_job(
            session, tenant_id=tenant.id, job_type="timer_start"
        ).run_at.timestamp()
        == 600
    )
    assert (
        len(
            api.execute_query(
                session,
                api.ListProcessInstancesQuery(tenant_id=tenant.id),
            )
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
        )
        == 1
    )

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(process_instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in process_instances
    )


def test_overdue_timer_and_occurrences_both_make_progress(session: Session) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-overdue-progress",
        bpmn_name="Timer Start Overdue Progress",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-overdue-progress-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    session.flush()

    # Queue the first occurrence, then poll at t=600 with both it and the
    # next cadence due. Repeated late polls must run occurrences and advance
    # cadence rather than letting either class starve the other.
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    for _ in range(5):
        assert (
            api.run_due_scheduler_jobs(
                session, now=datetime.fromtimestamp(600, UTC), tenant_id=tenant.id
            )
            == 1
        )

    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 3
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in instances
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
        )
        is None
    )


def test_scheduler_claim_survives_database_truncating_lock_timestamp(
    session: Session,
) -> None:
    if session.get_bind().dialect.name != "sqlite":
        pytest.skip(
            "The trigger simulates a database that truncates fractional seconds"
        )
    tenant, _ = _seed_timer_actor(session)
    now = datetime.fromtimestamp(10.123456, UTC)
    upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key="test|q:truncated-lock-time",
        job_type=SchedulerJobType.process_retry,
        run_at=datetime.fromtimestamp(10, UTC),
        payload_json={},
        updated_at=datetime.fromtimestamp(1, UTC),
        created_at=datetime.fromtimestamp(1, UTC),
    )
    session.execute(
        text(
            """
            CREATE TRIGGER truncate_scheduler_locked_at
            AFTER UPDATE OF locked_at ON scheduler_job
            WHEN NEW.locked_at IS NOT NULL
            BEGIN
              UPDATE scheduler_job
              SET locked_at = substr(NEW.locked_at, 1, 19)
              WHERE id = NEW.id;
            END
            """
        )
    )
    session.flush()

    claimed = scheduler_runtime.claim_due_scheduler_jobs(
        session,
        now=now,
        worker_id="precision-worker",
        tenant_id=tenant.id,
    )

    assert len(claimed) == 1
    assert claimed[0].locked_by == "precision-worker"
    persisted = session.get(SchedulerJobModel, claimed[0].id)
    assert persisted is not None
    assert persisted.locked_at == datetime.fromtimestamp(10, UTC)


def test_persistently_overdue_cadence_alternates_with_execution_jobs(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    other_tenant = M8flowTenantModel(
        id="tenant-scheduler-overdue-other",
        name="Other Scheduler Tenant",
        slug="tenant-scheduler-overdue-other",
    )
    other_user = UserModel(
        username="other-scheduler-overdue-admin",
        email="other-scheduler-overdue-admin@example.com",
        service="http://localhost:7002/realms/tenant-scheduler-overdue-other",
        service_id="other-scheduler-overdue-admin-keycloak",
        display_name="Other Scheduler Admin",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )
    session.add_all([other_tenant, other_user])
    session.flush()
    ensure_v1_role(
        session,
        tenant_id=other_tenant.id,
        role_name=ROLE_ADMIN,
        user_ids=[other_user.id],
    )
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-persistently-overdue",
        bpmn_name="Timer Start Persistently Overdue",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 99,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 1.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-overdue-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    failed_instance = _create_stub_process_instance(
        session,
        tenant_id=other_tenant.id,
        user_id=other_user.id,
        process_model_identifier="scheduler-overdue-intermediate-timer",
    )
    upsert_scheduler_job(
        session,
        tenant_id=other_tenant.id,
        job_key=f"intermediate_timer|pi:{failed_instance.id}|q:overdue",
        job_type=SchedulerJobType.intermediate_timer,
        process_instance_id=failed_instance.id,
        run_at=datetime.fromtimestamp(0, UTC),
        updated_at=datetime.fromtimestamp(0, UTC),
        created_at=datetime.fromtimestamp(0, UTC),
    )
    session.commit()

    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(0, UTC)) == 1
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(2, UTC)) == 2
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(4, UTC)) == 1
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(6, UTC)) == 1
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(8, UTC)) == 1
    session.commit()
    assert api.run_due_scheduler_jobs(session, now=datetime.fromtimestamp(10, UTC)) == 1
    session.commit()

    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 3
    assert all(
        instance.status == api.ProcessInstanceStatus.user_input_required
        for instance in instances
    )
    assert failed_instance.status == api.ProcessInstanceStatus.error
    assert session.get(ProcessInstanceModel, failed_instance.id) is failed_instance
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == other_tenant.id,
                SchedulerJobModel.job_type == SchedulerJobType.intermediate_timer,
            )
        )
        is None
    )
    recurring_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type=SchedulerJobType.timer_start.value
    )
    assert recurring_job.run_at.timestamp() == 3


def test_due_cadence_poll_keeps_all_execution_job_types_eligible(
    session: Session, monkeypatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-execution-job-fairness",
        bpmn_name="Timer Start Execution Job Fairness",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(10, UTC)
    failed_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="execution-job-fairness",
    )
    run_at = datetime.fromtimestamp(0, UTC)
    execution_jobs = (
        (
            "timer_start_occurrence|test:fairness",
            SchedulerJobType.timer_start_occurrence,
        ),
        ("intermediate_timer|test:fairness", SchedulerJobType.intermediate_timer),
        ("process_retry|test:fairness", SchedulerJobType.process_retry),
        ("collaboration_message|test:fairness", SchedulerJobType.collaboration_message),
    )
    for job_key, job_type in execution_jobs:
        upsert_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_key=job_key,
            job_type=job_type,
            process_instance_id=(
                failed_instance.id
                if job_type
                in {
                    SchedulerJobType.intermediate_timer,
                    SchedulerJobType.process_retry,
                }
                else None
            ),
            bpmn_process_definition_id=(
                definition.id
                if job_type
                in {
                    SchedulerJobType.timer_start_occurrence,
                    SchedulerJobType.collaboration_message,
                }
                else None
            ),
            run_at=run_at,
            payload_json={},
            updated_at=run_at,
            created_at=run_at,
        )
    session.flush()

    processed_types: list[str] = []

    def process_and_delete(session, *, job, occurred_at, call_activity_resolver=None):
        processed_types.append(job.job_type)
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )
        return True

    monkeypatch.setattr(
        scheduler_runtime, "_execute_claimed_scheduler_job", process_and_delete
    )

    assert api.run_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(10, UTC),
        tenant_id=tenant.id,
    ) == len(execution_jobs)

    assert set(processed_types) == {job_type.value for _, job_type in execution_jobs}
    assert timer_job.job_type == SchedulerJobType.timer_start.value
    assert timer_job.run_at.timestamp() == 10


def test_repeated_execution_failure_cannot_starve_overdue_timer_cadence(
    session: Session, monkeypatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-failing-retry-fairness",
        bpmn_name="Timer Start Failing Retry Fairness",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 99,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 1.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-failing-retry-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    failed_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="repeatedly-failing-scheduler-retry",
    )
    retry_job = upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key=f"process_retry|pi:{failed_instance.id}|q:repeat",
        job_type=SchedulerJobType.process_retry,
        process_instance_id=failed_instance.id,
        run_at=datetime.fromtimestamp(-1, UTC),
        payload_json={"requested_by_user_id": user.id},
        updated_at=datetime.fromtimestamp(0, UTC),
        created_at=datetime.fromtimestamp(0, UTC),
    )
    session.commit()

    execute_job = scheduler_runtime._execute_claimed_scheduler_job

    def fail_retry(session, *, job, occurred_at, call_activity_resolver=None):
        if job.job_type == SchedulerJobType.process_retry.value:
            raise api.ValidationError("retry keeps failing")
        return execute_job(session, job=job, occurred_at=occurred_at)

    monkeypatch.setattr(scheduler_runtime, "_execute_claimed_scheduler_job", fail_retry)

    with pytest.raises(api.ValidationError, match="retry keeps failing"):
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(2, UTC), tenant_id=tenant.id
        )
    session.commit()
    session.expire_all()
    retry_job = session.get(SchedulerJobModel, retry_job.id)
    assert retry_job is not None
    assert retry_job.run_at == datetime.fromtimestamp(3, UTC)
    assert retry_job.locked_by is None

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(4, UTC), tenant_id=tenant.id
        )
        == 1
    )
    session.commit()
    for now_in_seconds in (6, 10, 14):
        with pytest.raises(api.ValidationError, match="retry keeps failing"):
            api.run_due_scheduler_jobs(
                session,
                now=datetime.fromtimestamp(now_in_seconds, UTC),
                tenant_id=tenant.id,
            )
        session.commit()
        if now_in_seconds < 14:
            assert (
                api.run_due_scheduler_jobs(
                    session,
                    now=datetime.fromtimestamp(now_in_seconds + 2, UTC),
                    tenant_id=tenant.id,
                )
                == 1
            )
            session.commit()

    session.expire_all()
    recurring_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type=SchedulerJobType.timer_start.value
    )
    assert recurring_job.run_at == datetime.fromtimestamp(3, UTC)
    retry_job = session.get(SchedulerJobModel, retry_job.id)
    assert retry_job is not None
    assert retry_job.run_at == datetime.fromtimestamp(15, UTC)
    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert (
        sum(
            instance.status == api.ProcessInstanceStatus.user_input_required
            for instance in instances
        )
        == 3
    )


def test_failed_automatic_timer_task_does_not_block_later_cycles(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-failing-automatic-task",
        bpmn_name="Timer Start Failing Automatic Task",
        source_bpmn_xml=TIMER_START_CYCLE_FAILING_SERVICE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-cycle-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    session.flush()

    with api.service_task_registry_scope(
        api.ServiceTaskRegistry(connectors=(FailingTimerServiceTaskConnector(),))
    ):
        assert (
            api.run_due_scheduler_jobs(
                session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
            )
            == 1
        )
        assert (
            api.run_due_scheduler_jobs(
                session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
            )
            == 1
        )
        first_instances = api.execute_query(
            session,
            api.ListProcessInstancesQuery(tenant_id=tenant.id),
        )
        assert len(first_instances) == 1
        assert first_instances[0].status == api.ProcessInstanceStatus.error

        assert (
            api.run_due_scheduler_jobs(
                session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
            )
            == 1
        )
        assert (
            api.run_due_scheduler_jobs(
                session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
            )
            == 1
        )

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(process_instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.error
        for instance in process_instances
    )
    assert (
        _load_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_type="timer_start",
        ).run_at.timestamp()
        == 600
    )


def test_failed_automatic_timer_script_is_consumed_and_later_cycles_run(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-failing-automatic-script",
        bpmn_name="Timer Start Failing Automatic Script",
        source_bpmn_xml=TIMER_START_CYCLE_FAILING_SCRIPT_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    timer_job.payload_json = {
        "scheduled_from": "test",
        "timer_task": {
            "event_definition_type": "TimeCycleEventDefinition",
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-start-cycle-guid",
            "task_spec_name": "StartEvent_timer_cycle",
            "task_spec_type": "StartEvent",
        },
    }
    session.flush()

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    first_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(first_instances) == 1
    assert first_instances[0].status == api.ProcessInstanceStatus.error
    failed_instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == tenant.id,
            ProcessInstanceModel.id == first_instances[0].id,
        )
    )
    assert failed_instance is not None
    assert failed_instance.workflow_state_json is not None
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
        )
        is None
    )

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(350, UTC), tenant_id=tenant.id
        )
        == 1
    )

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(process_instances) == 2
    assert all(
        instance.status == api.ProcessInstanceStatus.error
        for instance in process_instances
    )
    assert (
        _load_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_type="timer_start",
        ).run_at.timestamp()
        == 600
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
        )
        is None
    )


def test_timer_start_occurrence_claim_and_poll_retry_is_idempotent(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-poll-retry",
        bpmn_name="Timer Start Poll Retry",
        source_bpmn_xml=TIMER_START_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(0, UTC)
    session.flush()

    first_claim = scheduler_runtime.claim_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(0, UTC),
        worker_id="timer-worker-one",
        tenant_id=tenant.id,
    )
    competing_claim = scheduler_runtime.claim_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(0, UTC),
        worker_id="timer-worker-two",
        tenant_id=tenant.id,
    )
    assert len(first_claim) == 1
    assert competing_claim == []

    timer_job.locked_by = None
    timer_job.locked_at = None
    session.flush()
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )

    occurrence_attempt = session.begin_nested()
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    occurrence_attempt.rollback()
    session.expunge_all()
    assert (
        api.execute_query(
            session,
            api.ListProcessInstancesQuery(tenant_id=tenant.id),
        )
        == []
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
        )
        is not None
    )

    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 1
    )
    assert (
        api.run_due_scheduler_jobs(
            session, now=datetime.fromtimestamp(0, UTC), tenant_id=tenant.id
        )
        == 0
    )
    assert (
        len(
            api.execute_query(
                session,
                api.ListProcessInstancesQuery(tenant_id=tenant.id),
            )
        )
        == 1
    )


def test_due_occurrence_is_claimed_separately_from_due_timer_start(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-separate-cadence-claim",
        bpmn_name="Timer Start Separate Cadence Claim",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(300, UTC)
    upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key="timer_start_occurrence|test:due-at-zero",
        job_type="timer_start_occurrence",
        bpmn_process_definition_id=definition.id,
        run_at=datetime.fromtimestamp(0, UTC),
        payload_json={},
        updated_at=datetime.fromtimestamp(0, UTC),
    )
    session.flush()

    claimed_jobs = scheduler_runtime.claim_due_scheduler_jobs(
        session,
        now=datetime.fromtimestamp(350, UTC),
        worker_id="timer-cadence-worker",
        tenant_id=tenant.id,
    )

    assert [job.job_type for job in claimed_jobs] == ["timer_start_occurrence"]
    occurrence_job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == tenant.id,
            SchedulerJobModel.job_type == "timer_start_occurrence",
        )
    )
    assert occurrence_job is not None
    assert occurrence_job.locked_by == "timer-cadence-worker"
    assert timer_job.locked_by is None


def test_due_timer_and_occurrence_are_processed_in_separate_polls(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="timer-start-due-cadence-and-occurrence",
        bpmn_name="Timer Start Due Cadence and Occurrence",
        source_bpmn_xml=TIMER_START_CYCLE_BPMN,
    )
    timer_task_payload = {
        "event_definition_type": "TimeCycleEventDefinition",
        "event_value": {
            "cycles": 2,
            "next": "1970-01-01T00:05:00+00:00",
            "duration": 300.0,
        },
        "run_at_in_seconds": 300,
        "task_guid": "timer-start-cycle-guid",
        "task_spec_name": "StartEvent_timer_cycle",
        "task_spec_type": "StartEvent",
    }
    timer_job = _load_scheduler_job(session, tenant_id=tenant.id)
    timer_job.run_at = datetime.fromtimestamp(300, UTC)
    timer_job.payload_json = {"timer_task": timer_task_payload}
    upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key="timer_start_occurrence|test:due-at-zero",
        job_type="timer_start_occurrence",
        bpmn_process_definition_id=definition.id,
        run_at=datetime.fromtimestamp(0, UTC),
        payload_json={
            "occurrence_at": "1970-01-01T00:00:00+00:00",
            "timer_task": {
                **timer_task_payload,
                "event_value": {
                    "cycles": 3,
                    "next": "1970-01-01T00:00:00+00:00",
                    "duration": 300.0,
                },
                "run_at_in_seconds": 0,
            },
        },
        updated_at=datetime.fromtimestamp(0, UTC),
    )
    session.flush()

    assert (
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(350, UTC),
            tenant_id=tenant.id,
        )
        == 1
    )

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(process_instances) == 1
    assert process_instances[0].status == api.ProcessInstanceStatus.user_input_required
    assert (
        _load_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_type="timer_start",
        ).run_at.timestamp()
        == 300
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
        )
        is None
    )

    assert (
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(350, UTC),
            tenant_id=tenant.id,
        )
        == 1
    )

    assert (
        _load_scheduler_job(
            session,
            tenant_id=tenant.id,
            job_type="timer_start",
        ).run_at.timestamp()
        == 600
    )
    occurrence_jobs = list(
        session.scalars(
            select(SchedulerJobModel)
            .where(
                SchedulerJobModel.m8f_tenant_id == tenant.id,
                SchedulerJobModel.job_type == "timer_start_occurrence",
            )
            .order_by(SchedulerJobModel.run_at)
        ).all()
    )
    assert [job.run_at.timestamp() for job in occurrence_jobs] == [300]
    assert all(job.locked_by is None for job in occurrence_jobs)


def test_run_due_scheduler_jobs_continues_batch_after_job_error(
    session: Session,
    monkeypatch,
) -> None:
    tenant, user = _seed_timer_actor(session)
    first_process_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="scheduler-runtime-first",
    )
    first_job_key = f"process_retry|pi:{first_process_instance.id}|q:first"
    second_process_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="scheduler-runtime-second",
    )
    second_job_key = f"process_retry|pi:{second_process_instance.id}|q:second"
    first_job = upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key=first_job_key,
        job_type="process_retry",
        process_instance_id=first_process_instance.id,
        run_at=datetime.fromtimestamp(10, UTC),
        payload_json={"requested_by_user_id": user.id},
        updated_at=datetime.fromtimestamp(10, UTC),
        created_at=datetime.fromtimestamp(10, UTC),
    )
    second_job = upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key=second_job_key,
        job_type="process_retry",
        process_instance_id=second_process_instance.id,
        run_at=datetime.fromtimestamp(10, UTC),
        payload_json={"requested_by_user_id": user.id},
        updated_at=datetime.fromtimestamp(10, UTC),
        created_at=datetime.fromtimestamp(10, UTC),
    )

    executed_job_keys: list[str] = []

    def _execute_with_first_failure(
        session, *, job, occurred_at, call_activity_resolver=None
    ) -> None:
        executed_job_keys.append(job.job_key)
        if job.id == first_job.id:
            raise api.ValidationError("boom")
        delete_scheduler_job(
            session,
            tenant_id=job.m8f_tenant_id,
            job_key=job.job_key,
        )

    monkeypatch.setattr(
        scheduler_runtime,
        "_execute_claimed_scheduler_job",
        _execute_with_first_failure,
    )

    with pytest.raises(api.ValidationError, match="boom"):
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(10, UTC),
            worker_id="inline-failure-worker",
            tenant_id=tenant.id,
        )

    session.expire_all()
    first_job = session.get(SchedulerJobModel, first_job.id)
    second_job = session.get(SchedulerJobModel, second_job.id)
    assert first_job is not None
    assert second_job is None
    assert executed_job_keys == [first_job_key, second_job_key]
    assert first_job.locked_by is None
    assert first_job.locked_at is None


def test_run_due_scheduler_jobs_raises_summary_for_multiple_job_errors(
    session: Session,
    monkeypatch,
) -> None:
    tenant, user = _seed_timer_actor(session)
    first_process_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="scheduler-runtime-summary-first",
    )
    first_job_key = f"process_retry|pi:{first_process_instance.id}|q:first"
    second_process_instance = _create_stub_process_instance(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        process_model_identifier="scheduler-runtime-summary-second",
    )
    second_job_key = f"process_retry|pi:{second_process_instance.id}|q:second"
    first_job = upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key=first_job_key,
        job_type="process_retry",
        process_instance_id=first_process_instance.id,
        run_at=datetime.fromtimestamp(10, UTC),
        payload_json={"requested_by_user_id": user.id},
        updated_at=datetime.fromtimestamp(10, UTC),
        created_at=datetime.fromtimestamp(10, UTC),
    )
    second_job = upsert_scheduler_job(
        session,
        tenant_id=tenant.id,
        job_key=second_job_key,
        job_type="process_retry",
        process_instance_id=second_process_instance.id,
        run_at=datetime.fromtimestamp(10, UTC),
        payload_json={"requested_by_user_id": user.id},
        updated_at=datetime.fromtimestamp(10, UTC),
        created_at=datetime.fromtimestamp(10, UTC),
    )

    executed_job_keys: list[str] = []

    def _fail_both_jobs(
        session, *, job, occurred_at, call_activity_resolver=None
    ) -> None:
        executed_job_keys.append(job.job_key)
        if job.id == first_job.id:
            raise api.ValidationError("first failure")
        if job.id == second_job.id:
            raise api.NotFoundError("second failure")

    monkeypatch.setattr(
        scheduler_runtime,
        "_execute_claimed_scheduler_job",
        _fail_both_jobs,
    )

    with pytest.raises(api.BpmnCoreError) as exc_info:
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(10, UTC),
            worker_id="inline-failure-worker",
            tenant_id=tenant.id,
        )

    session.expire_all()
    first_job = session.get(SchedulerJobModel, first_job.id)
    second_job = session.get(SchedulerJobModel, second_job.id)
    assert first_job is not None
    assert second_job is not None
    assert executed_job_keys == [first_job_key, second_job_key]
    assert first_job.locked_by is None
    assert first_job.locked_at is None
    assert second_job.locked_by is None
    assert second_job.locked_at is None
    assert (
        str(exc_info.value) == "2 scheduler jobs failed in one batch: "
        f"{first_job_key}: ValidationError: first failure, "
        f"{second_job_key}: NotFoundError: second failure"
    )
    assert isinstance(exc_info.value.__cause__, api.ValidationError)


def _seed_timer_actor(
    session: Session,
) -> tuple[M8flowTenantModel, UserModel]:
    tenant = M8flowTenantModel(
        id="tenant-scheduler-runtime",
        name="Tenant Scheduler Runtime",
        slug="tenant-scheduler-runtime",
    )
    user = UserModel(
        username="timer-runtime-admin",
        email="timer-runtime-admin@example.com",
        service="http://localhost:7002/realms/tenant-scheduler-runtime",
        service_id="timer-runtime-admin-keycloak",
        display_name="Timer Runtime Admin",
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


def _create_stub_process_instance(
    session: Session,
    *,
    tenant_id: str,
    user_id: int,
    process_model_identifier: str,
) -> ProcessInstanceModel:
    process_instance = ProcessInstanceModel(
        m8f_tenant_id=tenant_id,
        process_model_identifier=process_model_identifier,
        process_model_display_name=process_model_identifier,
        process_initiator_id=user_id,
        status=api.ProcessInstanceStatus.error.value,
        started_at=datetime.fromtimestamp(10, UTC),
        ended_at=datetime.fromtimestamp(10, UTC),
        task_updated_at=datetime.fromtimestamp(10, UTC),
        created_at=datetime.fromtimestamp(10, UTC),
        updated_at=datetime.fromtimestamp(10, UTC),
    )
    session.add(process_instance)
    session.flush()
    return process_instance


def _initialize_waiting_timer_process(
    session: Session,
    *,
    tenant_id: str,
    user_id: int,
):
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_identifier="timer-runtime-process",
            user_id=user_id,
            bpmn_name="Timer Runtime Process",
            source_bpmn_xml=INTERMEDIATE_TIMER_BPMN,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user_id,
            started_at=datetime.fromtimestamp(20, UTC),
        ),
    )


def _import_process_definition(
    session: Session,
    *,
    tenant_id: str,
    user_id: int,
    bpmn_identifier: str,
    bpmn_name: str,
    source_bpmn_xml: str,
    properties_json: dict[str, object] | None = None,
) -> BpmnProcessDefinitionModel:
    return api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_identifier=bpmn_identifier,
            user_id=user_id,
            bpmn_name=bpmn_name,
            source_bpmn_xml=source_bpmn_xml,
            properties_json=properties_json,
            created_at=datetime.fromtimestamp(10, UTC),
            updated_at=datetime.fromtimestamp(10, UTC),
        ),
    )


def _load_scheduler_job(
    session: Session,
    *,
    tenant_id: str,
    job_type: str | None = None,
) -> SchedulerJobModel:
    stmt = select(SchedulerJobModel).where(SchedulerJobModel.m8f_tenant_id == tenant_id)
    if job_type is not None:
        stmt = stmt.where(SchedulerJobModel.job_type == job_type)
    scheduler_job = session.scalar(stmt)
    assert scheduler_job is not None
    return scheduler_job


def _set_waiting_timer_event_value(
    session: Session,
    *,
    process_instance,
    task_guid: str,
    event_value: str | dict[str, object],
) -> None:
    if process_instance.bpmn_process is None:
        raise AssertionError("Process instance is missing its BPMN process")

    json_data = session.get(
        JsonDataModel,
        (
            process_instance.bpmn_process.m8f_tenant_id,
            process_instance.bpmn_process.json_data_hash,
        ),
    )
    assert json_data is not None
    payload = dict(json_data.data)
    serialized_workflow = json.loads(payload[WORKFLOW_STATE_JSON_DATA_KEY])
    # Event subprocess tasks live in their subprocess, not the top level.
    tasks = next(
        workflow["tasks"]
        for workflow in [
            serialized_workflow,
            *serialized_workflow.get("subprocesses", {}).values(),
        ]
        if task_guid in workflow["tasks"]
    )
    tasks[task_guid]["internal_data"]["event_value"] = event_value
    payload[WORKFLOW_STATE_JSON_DATA_KEY] = json.dumps(serialized_workflow)
    process_instance.bpmn_process.json_data_hash = (
        JsonDataModel.create_or_update_from_payload(
            session, process_instance.m8f_tenant_id, payload
        )
    )
    session.flush()


def _seed_errored_retry_process(
    session: Session,
) -> tuple[M8flowTenantModel, UserModel, ProcessInstanceModel, WorkItemModel]:
    tenant = M8flowTenantModel(
        id="tenant-scheduler-retry-runtime",
        name="Tenant Scheduler Retry Runtime",
        slug="tenant-scheduler-retry-runtime",
    )
    user = UserModel(
        username="retry-runtime-admin",
        email="retry-runtime-admin@example.com",
        service="http://localhost:7002/realms/tenant-scheduler-retry-runtime",
        service_id="retry-runtime-admin-keycloak",
        display_name="Retry Runtime Admin",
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

    definition = BpmnProcessDefinitionModel(
        m8f_tenant_id=tenant.id,
        process_xml_digest="test-definition-digest",
        bpmn_identifier="retry-runtime-process",
        bpmn_name="Retry Runtime Process",
        properties_json={},
        created_at=datetime.fromtimestamp(10, UTC),
        updated_at=datetime.fromtimestamp(10, UTC),
    )
    session.add(definition)
    session.flush()

    bpmn_process = BpmnProcessModel(
        m8f_tenant_id=tenant.id,
        guid="retry-runtime-process-guid",
        bpmn_process_definition_id=definition.id,
        top_level_process_id=None,
        direct_parent_process_id=None,
        properties_json={"root": "retry-runtime-root"},
        json_data_hash="retry-runtime-json",
        started_at=datetime.fromtimestamp(20.0, UTC),
        ended_at=datetime.fromtimestamp(130.0, UTC),
    )
    session.add(bpmn_process)
    session.flush()

    task_definition = TaskDefinitionModel(
        m8f_tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        bpmn_identifier="Task_retry_runtime",
        bpmn_name="Retry Runtime Task",
        typename="UserTask",
        properties_json={"allowGuest": False},
        created_at=datetime.fromtimestamp(30, UTC),
        updated_at=datetime.fromtimestamp(30, UTC),
    )
    session.add(task_definition)
    session.flush()

    process_instance = ProcessInstanceModel(
        m8f_tenant_id=tenant.id,
        process_model_identifier="retry-runtime-process",
        process_model_display_name="retry-runtime-process",
        process_initiator_id=user.id,
        bpmn_process_definition_id=definition.id,
        bpmn_process_id=bpmn_process.id,
        status="error",
        started_at=datetime.fromtimestamp(20, UTC),
        ended_at=datetime.fromtimestamp(130, UTC),
        task_updated_at=datetime.fromtimestamp(130, UTC),
        created_at=datetime.fromtimestamp(20, UTC),
        updated_at=datetime.fromtimestamp(130, UTC),
    )
    session.add(process_instance)
    session.flush()

    task = TaskModel(
        m8f_tenant_id=tenant.id,
        guid="retry-runtime-task-guid",
        bpmn_process_id=bpmn_process.id,
        process_instance_id=process_instance.id,
        task_definition_id=task_definition.id,
        state="TERMINATED",
        properties_json={"task_spec": "Retry Runtime Task"},
        json_data_hash="retry-runtime-task-json",
        python_env_data_hash="retry-runtime-task-env",
        started_at=datetime.fromtimestamp(20.0, UTC),
        ended_at=datetime.fromtimestamp(130.0, UTC),
    )
    session.add(task)
    session.flush()

    future_task = FutureTaskModel(
        m8f_tenant_id=tenant.id,
        guid=task.guid,
        run_at=datetime.fromtimestamp(130, UTC),
        queued_to_run_at=datetime.fromtimestamp(130, UTC),
        completed=True,
        archived_for_process_instance_status=True,
        updated_at=datetime.fromtimestamp(130, UTC),
    )
    session.add(future_task)
    session.flush()

    human_task = WorkItemModel(
        m8f_tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        task_guid=task.guid,
        lane_assignment_id=None,
        completed_by_user_id=user.id,
        actual_owner_id=user.id,
        task_status="TERMINATED",
        completed=True,
        updated_at=datetime.fromtimestamp(130, UTC),
        created_at=datetime.fromtimestamp(20, UTC),
    )
    session.add(human_task)
    session.flush()

    session.add(
        WorkItemUserModel(
            m8f_tenant_id=tenant.id,
            work_item_id=human_task.id,
            user_id=user.id,
            added_by=None,
        )
    )
    session.flush()

    api.record_process_instance_event(
        session,
        tenant_id=tenant.id,
        process_instance_id=process_instance.id,
        event_type=api.ProcessLifecycleEventType.process_instance_error,
        occurred_at=datetime.fromtimestamp(130.0, UTC),
        user_id=user.id,
    )
    session.flush()

    return tenant, user, process_instance, human_task


MULTIPLE_TIMER_START_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="Definitions_Multiple_Timer_Start"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:signal id="Signal_restock" name="restock_requested" />
  <bpmn:process id="Process_multiple_timer_start" isExecutable="true">
    <bpmn:startEvent id="StartEvent_timer_or_signal">
      <bpmn:timerEventDefinition>
        <bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'R3/PT5M'</bpmn:timeCycle>
      </bpmn:timerEventDefinition>
      <bpmn:signalEventDefinition signalRef="Signal_restock" />
    </bpmn:startEvent>
    <bpmn:sequenceFlow
      id="Flow_1"
      sourceRef="StartEvent_timer_or_signal"
      targetRef="Task_1"
    />
    <bpmn:userTask id="Task_1" name="Review Request" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_1" targetRef="EndEvent_1" />
    <bpmn:endEvent id="EndEvent_1" />
  </bpmn:process>
</bpmn:definitions>
"""


def test_multiple_start_with_a_timer_schedules_and_starts_instances(
    session: Session,
) -> None:
    tenant, user = _seed_timer_actor(session)
    _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="multiple-timer-start-process",
        bpmn_name="Multiple Timer Start Process",
        source_bpmn_xml=MULTIPLE_TIMER_START_BPMN,
    )
    scheduler_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type="timer_start"
    )
    assert (
        scheduler_job.payload_json["timer_task"]["task_spec_name"]
        == "StartEvent_timer_or_signal"
    )
    scheduler_job.run_at = datetime.fromtimestamp(0, UTC)
    scheduler_job.payload_json = {
        **scheduler_job.payload_json,
        "timer_task": {
            **scheduler_job.payload_json["timer_task"],
            "event_value": {
                "cycles": 3,
                "next": "1970-01-01T00:00:00+00:00",
                "duration": 300.0,
            },
            "run_at_in_seconds": 0,
        },
    }
    session.flush()

    for _ in range(2):
        api.run_due_scheduler_jobs(
            session,
            now=datetime.fromtimestamp(0, UTC),
            worker_id="inline-multiple-timer-worker",
            tenant_id=tenant.id,
        )
    session.expire_all()

    process_instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    human_tasks = list(session.scalars(select(WorkItemModel)).all())
    assert len(process_instances) == 1
    assert [task.task_name for task in human_tasks] == ["Task_1"]
    rescheduled = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type="timer_start"
    )
    assert rescheduled.run_at.timestamp() == 300


def test_multiple_start_with_a_cron_timer_schedules(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, user = _seed_timer_actor(session)
    clock = [datetime(2026, 12, 9, 8, 0, tzinfo=UTC)]
    monkeypatch.setattr(cron_timers, "utc_now", lambda: clock[0])
    source = MULTIPLE_TIMER_START_BPMN.replace("'R3/PT5M'", "'0 0/5 * * * ?'")

    definition = _import_process_definition(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        bpmn_identifier="multiple-cron-timer-start-process",
        bpmn_name="Multiple Cron Timer Start Process",
        source_bpmn_xml=source,
    )

    scheduler_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type="timer_start"
    )
    assert scheduler_job.bpmn_process_definition_id == definition.id
    timer_value = scheduler_job.payload_json["timer_task"]["event_value"]
    assert timer_value["cron"] == "0 0/5 * * * ?"
    assert datetime.fromisoformat(timer_value["next"]) == scheduler_job.run_at

    fire_at = datetime(2026, 12, 9, 8, 5, tzinfo=UTC)
    clock[0] = fire_at
    assert api.run_due_scheduler_jobs(session, now=fire_at, tenant_id=tenant.id) == 1
    scheduler_job = _load_scheduler_job(
        session, tenant_id=tenant.id, job_type=SchedulerJobType.timer_start.value
    )
    assert scheduler_job.run_at == datetime(2026, 12, 9, 8, 10, tzinfo=UTC)
    session.commit()
    session.expire_all()

    clock[0] = fire_at + timedelta(seconds=1)
    assert api.run_due_scheduler_jobs(session, now=clock[0], tenant_id=tenant.id) == 1
    instances = api.execute_query(
        session,
        api.ListProcessInstancesQuery(tenant_id=tenant.id),
    )
    assert len(instances) == 1
    assert instances[0].status == api.ProcessInstanceStatus.user_input_required
    work_items = list(
        session.scalars(
            select(WorkItemModel).where(
                WorkItemModel.process_instance_id == instances[0].id,
                WorkItemModel.completed.is_(False),
            )
        )
    )
    assert [item.task_name for item in work_items] == ["Task_1"]
