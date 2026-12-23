#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.errors import CallActivityResolutionError
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services import cron_timers
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.workflow_engine import _restore_workflow
from m8flow_core.services.workflow_runtime import (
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

TIMER_AND_SIGNAL_START_BPMN = MIXED_MANUAL_TIMER_START_BPMN.replace(
    '<bpmn:startEvent id="ManualStart" />',
    '<bpmn:startEvent id="SignalStart">'
    '<bpmn:signalEventDefinition signalRef="Notice" />'
    "</bpmn:startEvent>",
).replace('sourceRef="ManualStart"', 'sourceRef="SignalStart"')
TIMER_AND_SIGNAL_START_BPMN = TIMER_AND_SIGNAL_START_BPMN.replace(
    "  <bpmn:process", '  <bpmn:signal id="Notice" name="Notice" />\n  <bpmn:process'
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
