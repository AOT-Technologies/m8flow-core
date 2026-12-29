#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Durability of a manual retry attempt that is committed before the task runs."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import StatementError
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_session_factory
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.process_instance_event import ProcessInstanceEventModel
from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

TENANT_ID = "tenant-a"


class _Crash(BaseException):
    """Stands in for a stopped process: no ``except Exception`` handles it."""


class _Connector:
    connector_key = "demo"

    def __init__(self) -> None:
        self.calls = 0
        self.behavior: Callable[[], None] = self._fail

    def _fail(self) -> None:
        raise RuntimeError("external system unavailable")

    def list_commands(self) -> tuple[api.ServiceTaskCommandDefinition, ...]:
        return (
            api.ServiceTaskCommandDefinition(connector_key="demo", command_name="Call"),
        )

    def execute(self, request: api.ServiceTaskRequest) -> api.ServiceTaskResult:
        self.calls += 1
        self.behavior()
        return api.ServiceTaskResult(payload={})


@dataclass
class _FailedInstance:
    session: Session
    connector: _Connector
    registry: api.ServiceTaskRegistry
    user_id: int
    instance_id: int
    task_run_id: str

    def retry(self, target: object = None, *, commit_attempt: bool = True) -> object:
        with api.service_task_registry_scope(self.registry):
            return api.execute_command(
                self.session if target is None else target,
                api.RetryFailedTaskCommand(
                    tenant_id=TENANT_ID,
                    process_instance_id=self.instance_id,
                    task_run_id=self.task_run_id,
                    user_id=self.user_id,
                    commit_attempt=commit_attempt,
                ),
            )

    def committed(self) -> tuple[str, list[tuple[int, str, str | None]], int]:
        """Instance status, attempts, and retry events seen by another session."""
        with build_session_factory(self.session.get_bind())() as other:
            status = other.scalar(
                select(ProcessInstanceModel.status).where(
                    ProcessInstanceModel.id == self.instance_id
                )
            )
            attempts = other.scalars(
                select(TaskRetryAttemptModel).order_by(
                    TaskRetryAttemptModel.attempt_number
                )
            )
            rows = [(a.attempt_number, a.outcome, a.failure_type) for a in attempts]
            events = other.scalars(
                select(ProcessInstanceEventModel).where(
                    ProcessInstanceEventModel.event_type
                    == api.ProcessLifecycleEventType.process_instance_retried.value
                )
            ).all()
            assert all(row.user_id == self.user_id for row in events)
            return str(status), rows, len(events)


@pytest.fixture()
def failed_instance(session: Session, request: pytest.FixtureRequest):
    downstream_script = getattr(request, "param", "finished = True")
    session.add(M8flowTenantModel(id=TENANT_ID, name="Tenant A", slug=TENANT_ID))
    user = UserModel(
        username="admin",
        email="admin@example.com",
        service=TENANT_ID,
        service_id="svc-admin",
        display_name="Admin",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
    )
    session.add(user)
    session.flush()
    ensure_v1_role(
        session, tenant_id=TENANT_ID, role_name=ROLE_ADMIN, user_ids=[user.id]
    )

    connector = _Connector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    source = f"""<bpmn:definitions
        xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"
        xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="commit_attempt" isExecutable="true">
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="call"/>
        <bpmn:serviceTask id="call"><bpmn:extensionElements>
          <spiffworkflow:serviceTaskOperator id="demo/Call"/>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements></bpmn:serviceTask>
        <bpmn:sequenceFlow id="f2" sourceRef="call" targetRef="after"/>
        <bpmn:scriptTask id="after">
          <bpmn:script>{downstream_script}</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f3" sourceRef="after" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="commit-attempt",
                user_id=user.id,
                source_bpmn_xml=source,
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=TENANT_ID,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                ),
            )
    instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=TENANT_ID)
    )[0]
    failed = next(
        row
        for row in api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=TENANT_ID, process_instance_id=instance.id
            ),
        )
        if row.event_type == api.TaskEventType.task_failed.value
    )
    session.commit()
    connector.calls = 0
    connector.behavior = lambda: None
    return _FailedInstance(
        session, connector, registry, user.id, instance.id, failed.task_guid
    )


@pytest.mark.parametrize("failed_instance", ["bad = {1}"], indirect=True)
def test_attempt_survives_an_unexpected_error_after_the_external_call(
    failed_instance: _FailedInstance,
) -> None:
    with pytest.raises((TypeError, StatementError), match="not JSON serializable"):
        failed_instance.retry()
    failed_instance.session.rollback()

    status, attempts, events = failed_instance.committed()
    assert status == "error"
    assert [(number, outcome) for number, outcome, _ in attempts] == [(1, "failed")]
    assert events == 1
    message = failed_instance.session.scalar(
        select(TaskRetryAttemptModel.failure_message)
    )
    assert "not JSON serializable" in message
    assert "[SQL" not in message
    failed_instance.session.rollback()

    with pytest.raises(api.TaskRetryLimitExceededError):
        failed_instance.retry()
    assert failed_instance.connector.calls == 1


@pytest.mark.parametrize("failed_instance", ["bad = {1}"], indirect=True)
def test_default_leaves_the_attempt_in_the_callers_transaction(
    failed_instance: _FailedInstance,
) -> None:
    with pytest.raises((TypeError, StatementError)):
        failed_instance.retry(commit_attempt=False)
    failed_instance.session.rollback()

    assert failed_instance.committed() == ("error", [], 0)


def test_attempt_is_committed_before_the_task_runs(
    failed_instance: _FailedInstance,
) -> None:
    seen = []
    failed_instance.connector.behavior = lambda: seen.append(
        failed_instance.committed()
    )

    result = failed_instance.retry()
    failed_instance.session.commit()

    assert seen == [("error", [(1, "running", None)], 1)]
    assert result.status == "complete"
    assert failed_instance.committed() == ("complete", [(1, "succeeded", None)], 1)


def test_crash_during_the_task_keeps_the_attempt(
    failed_instance: _FailedInstance,
) -> None:
    def crash() -> None:
        raise _Crash

    failed_instance.connector.behavior = crash
    with pytest.raises(_Crash):
        failed_instance.retry()
    failed_instance.session.rollback()

    assert failed_instance.committed() == ("error", [(1, "running", None)], 1)
    with pytest.raises(api.TaskRetryLimitExceededError):
        failed_instance.retry()
    assert failed_instance.connector.calls == 1


def test_rolling_back_the_result_keeps_the_attempt(
    failed_instance: _FailedInstance,
) -> None:
    failed_instance.retry()
    failed_instance.session.rollback()

    assert failed_instance.committed() == ("error", [(1, "running", None)], 1)


def test_expected_task_failure_is_returned_and_recorded(
    failed_instance: _FailedInstance,
) -> None:
    failed_instance.connector.behavior = failed_instance.connector._fail

    result = failed_instance.retry()
    failed_instance.session.commit()

    assert result.status == "error"
    status, attempts, events = failed_instance.committed()
    assert status == "error"
    assert [(number, outcome) for number, outcome, _ in attempts] == [(1, "failed")]
    assert events == 1


def test_attempt_is_withdrawn_when_the_instance_changes_before_the_task_runs(
    failed_instance: _FailedInstance,
) -> None:
    session = failed_instance.session

    @event.listens_for(session, "after_commit", once=True)
    def retry_process_from_another_session(_session: Session) -> None:
        with build_session_factory(session.get_bind())() as other:
            api.execute_command(
                other,
                api.RetryProcessInstanceCommand(
                    tenant_id=TENANT_ID,
                    process_instance_id=failed_instance.instance_id,
                    user_id=failed_instance.user_id,
                ),
            )
            other.commit()

    with pytest.raises(api.RetryInstanceStateError):
        failed_instance.retry()

    # The one event and the one call belong to the process retry.
    assert failed_instance.committed() == ("complete", [], 1)
    assert failed_instance.connector.calls == 1


def test_commit_attempt_rejects_transactions_core_cannot_commit(
    failed_instance: _FailedInstance,
) -> None:
    engine = failed_instance.session.get_bind()
    with (
        engine.connect() as connection,
        pytest.raises(api.ValidationError, match="commit_attempt requires"),
    ):
        failed_instance.retry(connection)
    with (
        failed_instance.session.begin_nested(),
        pytest.raises(api.ValidationError, match="commit_attempt requires"),
    ):
        failed_instance.retry()
    failed_instance.session.rollback()

    assert failed_instance.committed() == ("error", [], 0)
    assert failed_instance.connector.calls == 0
