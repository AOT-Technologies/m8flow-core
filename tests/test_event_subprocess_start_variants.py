#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Timer, conditional, Multiple and Parallel Multiple event subprocess starts.

Every scenario goes through the public API and a database. "Restart" commits,
drops the engine and continues on a new one, so the waiting state must come
back from the stored workflow alone.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from SpiffWorkflow.bpmn.exceptions import WorkflowTaskException
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_engine, build_session_factory
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import WORKFLOW_STATE_JSON_DATA_KEY
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.signals import SignalSubscriptionModel
from m8flow_core.models.task import TaskModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.authorization import ensure_v1_role
from m8flow_core.services.workflow_engine import _restore_workflow

NOW = datetime(2030, 1, 1, tzinfo=UTC)
TENANT = "esp-starts"

TIMER = (
    '<timerEventDefinition><timeDuration xsi:type="tFormalExpression">'
    "'PT1H'</timeDuration></timerEventDefinition>"
)
SIGNAL = '<signalEventDefinition signalRef="Sig_alert"/>'


def conditional(expression: str) -> str:
    return (
        '<conditionalEventDefinition><condition xsi:type="tFormalExpression">'
        f"{expression}</condition></conditionalEventDefinition>"
    )


def model(
    start: str, *, interrupting: bool, parallel: bool = False, steps: int = 2
) -> str:
    """Main flow Step1..StepN; the event subprocess records what it saw."""
    attrs = f'isInterrupting="{str(interrupting).lower()}"'
    if parallel:
        attrs += ' parallelMultiple="true"'
    ids = [f"Step{i}" for i in range(1, steps + 1)]
    chain = ["MainStart", *ids, "MainEnd"]
    tasks = "".join(f'<userTask id="{i}" name="{i}"/>' for i in ids)
    flows = "".join(
        f'<sequenceFlow id="f{n}" sourceRef="{a}" targetRef="{b}"/>'
        for n, (a, b) in enumerate(zip(chain, chain[1:], strict=False))
    )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  id="Defs" targetNamespace="urn:esp-starts">
  <signal id="Sig_alert" name="Alert"/>
  <process id="esp_starts" isExecutable="true">
    <startEvent id="MainStart"/>{tasks}<endEvent id="MainEnd"/>{flows}
    <subProcess id="Handler" triggeredByEvent="true">
      <startEvent id="HandlerStart" {attrs}>{start}</startEvent>
      <sequenceFlow id="h1" sourceRef="HandlerStart" targetRef="HandlerWork"/>
      <scriptTask id="HandlerWork">
        <script>try:
    handler_saw = ref
except NameError:
    handler_saw = 'nothing'</script>
      </scriptTask>
      <sequenceFlow id="h2" sourceRef="HandlerWork" targetRef="HandlerEnd"/>
      <endEvent id="HandlerEnd"/>
    </subProcess>
  </process>
</definitions>"""


class Run:
    """One tenant, one model, one instance, driven through the public API."""

    def __init__(self, engine, xml: str) -> None:
        self.url = engine.url.render_as_string(hide_password=False)
        self.engine = engine
        self.session: Session = build_session_factory(engine)()
        user = UserModel(
            username="esp-admin",
            service=f"app/realms/{TENANT}",
            service_id="esp-admin",
            created_at=NOW,
            updated_at=NOW,
        )
        self.session.add_all(
            [M8flowTenantModel(id=TENANT, name=TENANT, slug=TENANT), user]
        )
        self.session.flush()
        ensure_v1_role(
            self.session, tenant_id=TENANT, role_name="admin", user_ids=[user.id]
        )
        self.user = user.id
        definition = api.execute_command(
            self.session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT,
                bpmn_identifier="esp",
                user_id=self.user,
                source_bpmn_xml=xml,
            ),
        )
        self.id = api.execute_command(
            self.session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=self.user,
                started_at=NOW,
            ),
        ).id
        self.session.commit()

    def restart(self) -> None:
        self.session.commit()
        self.session.close()
        if self.engine is not None and self.engine.url.get_backend_name() == "sqlite":
            self.engine.dispose()
        self.engine = build_engine(self.url)
        self.session = build_session_factory(self.engine)()

    def complete(self, element_id: str, **payload: str) -> None:
        (item,) = [
            item
            for item, identifier in self.session.execute(
                select(WorkItemModel, TaskDefinitionModel.bpmn_identifier)
                .join(TaskModel, WorkItemModel.task_guid == TaskModel.guid)
                .join(
                    TaskDefinitionModel,
                    TaskModel.task_definition_id == TaskDefinitionModel.id,
                )
                .where(
                    WorkItemModel.process_instance_id == self.id,
                    WorkItemModel.completed.is_(False),
                )
            )
            if identifier.rpartition("::")[2] == element_id
        ]
        api.execute_command(
            self.session, api.ClaimTaskCommand(TENANT, item.id, self.user)
        )
        api.execute_command(
            self.session,
            api.CompleteTaskCommand(
                TENANT, item.id, self.user, task_payload=payload or None
            ),
        )
        self.session.commit()

    def fire_timers(self) -> None:
        """Make every waiting timer due, as an hour passing would; run the scheduler."""
        bpmn_process = self.instance().bpmn_process
        json_data = self.session.get(
            JsonDataModel, (bpmn_process.m8f_tenant_id, bpmn_process.json_data_hash)
        )
        payload = dict(json_data.data)
        state = json.loads(payload[WORKFLOW_STATE_JSON_DATA_KEY])
        for workflow in [state, *state.get("subprocesses", {}).values()]:
            for task in workflow["tasks"].values():
                if isinstance(task["internal_data"].get("event_value"), str):
                    task["internal_data"]["event_value"] = "1970-01-01T00:00:00+00:00"
        payload[WORKFLOW_STATE_JSON_DATA_KEY] = json.dumps(state)
        bpmn_process.json_data_hash = JsonDataModel.create_or_update_from_payload(
            self.session, TENANT, payload
        )
        for job in self.session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.process_instance_id == self.id
            )
        ):
            job.run_at = datetime.fromtimestamp(0, UTC)
        self.session.flush()
        api.run_due_scheduler_jobs(self.session, tenant_id=TENANT)
        self.session.commit()

    def signal(self, occurrence: str) -> None:
        api.execute_command(
            self.session,
            api.PublishSignalCommand(
                TENANT, "Alert", self.user, occurrence, published_at=NOW
            ),
        )
        api.execute_command(
            self.session, api.RunSignalDeliveriesCommand(TENANT, now=NOW)
        )
        self.session.commit()

    def instance(self):
        self.session.expire_all()
        return api.execute_query(
            self.session,
            api.GetProcessInstanceQuery(tenant_id=TENANT, process_instance_id=self.id),
        )

    def open_tasks(self) -> list[str]:
        self.session.expire_all()
        return sorted(
            identifier.rpartition("::")[2]
            for identifier in self.session.scalars(
                select(TaskDefinitionModel.bpmn_identifier)
                .join(TaskModel, TaskModel.task_definition_id == TaskDefinitionModel.id)
                .join(WorkItemModel, WorkItemModel.task_guid == TaskModel.guid)
                .where(
                    WorkItemModel.process_instance_id == self.id,
                    WorkItemModel.completed.is_(False),
                )
            )
        )

    def states(self, element_id: str) -> list[str]:
        # Tasks of a subprocess are stored as "<subprocess>::<element>".
        return sorted(
            state
            for identifier, state in self.session.execute(
                select(TaskDefinitionModel.bpmn_identifier, TaskModel.state)
                .join(
                    TaskDefinitionModel,
                    TaskModel.task_definition_id == TaskDefinitionModel.id,
                )
                .where(TaskModel.process_instance_id == self.id)
            )
            if identifier.rpartition("::")[2] == element_id
        )

    def handled(self) -> int:
        return self.states("HandlerWork").count("COMPLETED")

    def leftovers(self) -> tuple[list[str], list[str]]:
        jobs = self.session.scalars(
            select(SchedulerJobModel.job_type).where(
                SchedulerJobModel.process_instance_id == self.id
            )
        ).all()
        subscriptions = self.session.scalars(
            select(SignalSubscriptionModel.signal_name).where(
                SignalSubscriptionModel.process_instance_id == self.id,
                SignalSubscriptionModel.active.is_(True),
            )
        ).all()
        return list(jobs), list(subscriptions)

    def assert_complete(self) -> None:
        assert self.instance().status == "complete"
        assert self.leftovers() == ([], [])

    def data(self) -> dict:
        return _restore_workflow(self.instance().workflow_state_json).data


@pytest.fixture()
def run(engine):
    runs: list[Run] = []

    def make(xml: str) -> Run:
        runs.append(Run(engine, xml))
        return runs[-1]

    yield make
    for r in runs:
        r.session.close()


def test_interrupting_timer_start_cancels_its_scope_after_restart(run) -> None:
    r = run(model(TIMER, interrupting=True))
    r.complete("Step1", ref="APP-1")
    assert r.open_tasks() == ["Step2"]
    assert r.leftovers()[0] == ["intermediate_timer"]

    r.restart()
    r.fire_timers()

    assert r.states("Step2") == ["CANCELLED"]
    assert r.handled() == 1
    r.assert_complete()
    # The handler sees data written after the scope started.
    assert r.data()["handler_saw"] == "APP-1"


def test_unfired_timer_handler_is_withdrawn_when_its_scope_completes(run) -> None:
    r = run(model(TIMER, interrupting=False))
    r.complete("Step1")
    r.complete("Step2")

    assert r.handled() == 0
    r.assert_complete()


@pytest.mark.parametrize("winner", ["signal", "timer"])
def test_gateway_timer_in_rearmed_handler_survives_restart(run, winner) -> None:
    xml = model(
        TIMER + conditional("priority == 'urgent'"), interrupting=False
    ).replace(
        'sourceRef="HandlerStart" targetRef="HandlerWork"',
        'sourceRef="HandlerStart" targetRef="HandlerWait"',
    )
    gateway = f"""
      <eventBasedGateway id="HandlerWait"/>
      <sequenceFlow id="g1" sourceRef="HandlerWait" targetRef="HandlerSignal"/>
      <sequenceFlow id="g2" sourceRef="HandlerWait" targetRef="HandlerTimer"/>
      <intermediateCatchEvent id="HandlerSignal">{SIGNAL}</intermediateCatchEvent>
      <intermediateCatchEvent id="HandlerTimer">{TIMER}</intermediateCatchEvent>
      <sequenceFlow id="g3" sourceRef="HandlerSignal" targetRef="HandlerSignalWon"/>
      <sequenceFlow id="g4" sourceRef="HandlerTimer" targetRef="HandlerTimerWon"/>
      <userTask id="HandlerSignalWon"/><userTask id="HandlerTimerWon"/>
      <sequenceFlow id="g5" sourceRef="HandlerSignalWon" targetRef="HandlerWork"/>
      <sequenceFlow id="g6" sourceRef="HandlerTimerWon" targetRef="HandlerWork"/>
    """
    r = run(
        xml.replace(
            '<scriptTask id="HandlerWork">', gateway + '<scriptTask id="HandlerWork">'
        )
    )
    r.restart()
    r.fire_timers()
    assert r.leftovers() == (["intermediate_timer"], ["Alert"])

    r.restart()
    if winner == "signal":
        r.signal("gateway-after-handler-timer")
    else:
        r.fire_timers()
    outcome = "HandlerSignalWon" if winner == "signal" else "HandlerTimerWon"
    assert r.open_tasks() == sorted(["Step1", outcome])
    assert r.leftovers() == ([], [])
    r.complete(outcome)
    assert r.handled() == 1
    # The next handler inherits the spent start timer, but its gateway still
    # needs a fresh timer of its own.
    r.complete("Step1", priority="urgent")
    assert r.leftovers() == (["intermediate_timer"], ["Alert"])
    r.restart()
    r.fire_timers()
    assert r.open_tasks() == ["HandlerTimerWon", "Step2"]
    assert r.leftovers() == ([], [])
    r.complete("HandlerTimerWon")
    assert r.handled() == 2
    r.complete("Step2")
    r.assert_complete()


def test_interrupting_conditional_start_fires_when_its_condition_becomes_true(
    run,
) -> None:
    r = run(model(conditional("cancel == 'yes'"), interrupting=True, steps=3))
    r.complete("Step1", ref="ORD-1", cancel="no")
    assert r.open_tasks() == ["Step2"]

    r.restart()
    r.complete("Step2", ref="ORD-1", cancel="yes")

    assert r.open_tasks() == []
    assert r.states("Step3") == ["CANCELLED"]
    assert r.handled() == 1
    r.assert_complete()
    assert r.data()["handler_saw"] == "ORD-1"


def test_non_interrupting_conditional_start_fires_on_each_rising_edge(run) -> None:
    r = run(model(conditional("float(total) > 100"), interrupting=False, steps=4))
    r.complete("Step1", total="500")
    assert (r.handled(), r.open_tasks()) == (1, ["Step2"])

    r.complete("Step2", total="900")  # still true: no new handler
    assert r.handled() == 1

    r.restart()
    r.complete("Step3", total="50")  # false again
    r.complete("Step4", total="700")  # false -> true is a new trigger, but the scope
    # completed with this step, so no handler may start any more.
    assert r.handled() == 1
    r.assert_complete()


def test_non_interrupting_conditional_start_refires_after_going_false(run) -> None:
    r = run(model(conditional("float(total) > 100"), interrupting=False, steps=4))
    r.complete("Step1", total="500")
    r.complete("Step2", total="50")
    r.complete("Step3", total="700")

    assert (r.handled(), r.open_tasks()) == (2, ["Step4"])
    r.complete("Step4", total="700")
    r.assert_complete()


def test_conditional_start_with_an_unset_variable_waits(run) -> None:
    r = run(model(conditional("cancel == 'yes'"), interrupting=True))

    assert r.instance().status == "user_input_required"
    assert r.handled() == 0


def test_conditional_start_with_a_failing_condition_is_reported(run) -> None:
    r = run(model(conditional("float(total) / 0 > 1"), interrupting=True))

    # Unset ``total`` is "not yet"; a runtime failure is raised, as a failing
    # script would be, instead of reading as false and waiting forever.
    assert r.instance().status == "user_input_required"
    with pytest.raises(WorkflowTaskException, match="division by zero") as caught:
        r.complete("Step1", total="5")

    assert caught.value.task.task_spec.name == "HandlerStart"
    assert r.handled() == 0


def test_multiple_start_fires_on_its_signal(run) -> None:
    r = run(model(SIGNAL + TIMER, interrupting=True))
    r.complete("Step1", ref="SHP-1")
    assert r.leftovers() == (["intermediate_timer"], ["Alert"])

    r.restart()
    r.signal("recall-1")

    assert r.states("Step2") == ["CANCELLED"]
    assert r.handled() == 1
    r.assert_complete()
    assert r.data()["handler_saw"] == "SHP-1"


def test_multiple_start_fires_on_its_timer_after_restart(run) -> None:
    r = run(model(SIGNAL + TIMER, interrupting=True))
    r.complete("Step1")

    r.restart()
    r.fire_timers()

    assert r.states("Step2") == ["CANCELLED"]
    assert r.handled() == 1
    r.assert_complete()


def test_non_interrupting_multiple_start_fires_its_timer_once_across_restart(
    run,
) -> None:
    r = run(
        model(TIMER + conditional("priority == 'urgent'"), interrupting=False, steps=3)
    )
    r.complete("Step1", priority="normal")
    r.fire_timers()
    assert (r.handled(), r.open_tasks()) == (1, ["Step2"])

    r.restart()  # the re-armed handler must still know its timer is used
    r.fire_timers()  # the re-armed handler has no timer left
    assert r.handled() == 1
    assert r.leftovers()[0] == []

    r.complete("Step2", priority="urgent")  # the condition still triggers it
    assert (r.handled(), r.open_tasks()) == (2, ["Step3"])
    r.complete("Step3", priority="urgent")
    r.assert_complete()


def test_parallel_multiple_start_needs_every_trigger_across_restart(run) -> None:
    r = run(
        model(
            SIGNAL + conditional("fraud == 'yes'"),
            interrupting=True,
            parallel=True,
            steps=3,
        )
    )
    r.complete("Step1", fraud="yes")
    assert (r.handled(), r.open_tasks()) == (0, ["Step2"])

    r.restart()
    r.signal("credit-failed")

    assert r.states("Step2") == ["CANCELLED"]
    assert r.handled() == 1
    r.assert_complete()


def test_parallel_multiple_start_is_not_fired_by_one_trigger(run) -> None:
    r = run(
        model(SIGNAL + conditional("fraud == 'yes'"), interrupting=True, parallel=True)
    )
    r.signal("credit-failed")
    r.signal("credit-failed-again")
    assert (r.handled(), r.open_tasks()) == (0, ["Step1"])

    r.complete("Step1", fraud="no")
    r.complete("Step2", fraud="no")
    r.assert_complete()


def test_non_interrupting_parallel_multiple_start_with_timer_and_condition(run) -> None:
    r = run(
        model(TIMER + conditional("tier == 'vip'"), interrupting=False, parallel=True)
    )
    r.complete("Step1", tier="vip")
    assert r.handled() == 0

    r.restart()
    r.fire_timers()

    assert (r.handled(), r.open_tasks()) == (1, ["Step2"])
    r.complete("Step2", tier="vip")
    r.assert_complete()


def test_suspended_instance_fires_its_timer_start_only_after_resume(run) -> None:
    r = run(model(TIMER, interrupting=True))
    r.complete("Step1")
    api.execute_command(
        r.session, api.SuspendProcessInstanceCommand(TENANT, r.id, r.user)
    )
    r.session.commit()

    r.fire_timers()
    assert (r.handled(), r.open_tasks()) == (0, ["Step2"])

    api.execute_command(
        r.session, api.ResumeProcessInstanceCommand(TENANT, r.id, r.user)
    )
    r.session.commit()
    r.restart()
    r.fire_timers()

    assert r.handled() == 1
    r.assert_complete()


EMBEDDED = """<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  id="Defs" targetNamespace="urn:esp-starts">
  <process id="esp_embedded" isExecutable="true">
    <startEvent id="MainStart"/>
    <sequenceFlow id="f1" sourceRef="MainStart" targetRef="Review"/>
    <subProcess id="Review">
      <startEvent id="ReviewStart"/>
      <sequenceFlow id="r1" sourceRef="ReviewStart" targetRef="Check"/>
      <userTask id="Check"/>
      <sequenceFlow id="r2" sourceRef="Check" targetRef="Approve"/>
      <userTask id="Approve"/>
      <sequenceFlow id="r3" sourceRef="Approve" targetRef="ReviewEnd"/>
      <endEvent id="ReviewEnd"/>
      <subProcess id="Handler" triggeredByEvent="true">
        <startEvent id="HandlerStart" isInterrupting="true">
          <conditionalEventDefinition>
            <condition xsi:type="tFormalExpression">withdrawn == 'yes'</condition>
          </conditionalEventDefinition>
        </startEvent>
        <sequenceFlow id="h1" sourceRef="HandlerStart" targetRef="HandlerWork"/>
        <scriptTask id="HandlerWork">
          <script>handler_saw = 'withdrawn'</script>
        </scriptTask>
        <sequenceFlow id="h2" sourceRef="HandlerWork" targetRef="HandlerEnd"/>
        <endEvent id="HandlerEnd"/>
      </subProcess>
    </subProcess>
    <sequenceFlow id="f2" sourceRef="Review" targetRef="Archive"/>
    <userTask id="Archive"/>
    <sequenceFlow id="f3" sourceRef="Archive" targetRef="MainEnd"/>
    <endEvent id="MainEnd"/>
  </process>
</definitions>"""


def test_interrupting_start_in_a_subprocess_cancels_only_that_subprocess(run) -> None:
    r = run(EMBEDDED)
    r.complete("Check", withdrawn="yes")

    assert r.states("Approve") == ["CANCELLED"]
    assert r.handled() == 1
    assert r.open_tasks() == ["Archive"]
    r.complete("Archive")
    r.assert_complete()


def test_resume_reschedules_a_plain_intermediate_timer(run) -> None:
    xml = model(SIGNAL, interrupting=True).replace(
        '<sequenceFlow id="f1" sourceRef="Step1" targetRef="Step2"/>',
        f'<intermediateCatchEvent id="Wait">{TIMER}</intermediateCatchEvent>'
        '<sequenceFlow id="f1" sourceRef="Step1" targetRef="Wait"/>'
        '<sequenceFlow id="fw" sourceRef="Wait" targetRef="Step2"/>',
    )
    r = run(xml)
    r.complete("Step1")
    api.execute_command(
        r.session, api.SuspendProcessInstanceCommand(TENANT, r.id, r.user)
    )
    r.session.commit()
    r.fire_timers()  # a poll while suspended drops the timer job
    assert r.leftovers()[0] == []

    api.execute_command(
        r.session, api.ResumeProcessInstanceCommand(TENANT, r.id, r.user)
    )
    r.session.commit()
    assert r.instance().status == "waiting"
    assert r.leftovers()[0] == ["intermediate_timer"]

    r.fire_timers()
    assert r.open_tasks() == ["Step2"]
