#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#
from __future__ import annotations

from copy import deepcopy

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import JSON, Column, Integer, MetaData, String, Table, select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.services.data_stores import json_document
from m8flow_core.services.workflow_engine import _build_workflow, _restore_workflow
from m8flow_core.services.workflow_state import _serialize_runtime_workflow


def model(*, manual=False, output_only=False, extra_output=False):
    inputs = (
        ""
        if output_only
        else """<dataInputAssociation id="in">
          <sourceRef>ref</sourceRef><targetRef>input</targetRef>
        </dataInputAssociation>"""
    )
    second = (
        """<dataOutputAssociation id="out2">
          <sourceRef>output</sourceRef><targetRef>ref2</targetRef>
        </dataOutputAssociation>"""
        if extra_output
        else ""
    )
    task = "userTask" if manual else "scriptTask"
    script = "" if manual else '<script>ds = {"count": ds.get("count", 0) + 1}</script>'
    if output_only and not manual:
        script = '<script>ds = {"count": 1}</script>'
    return f"""<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
      targetNamespace="test">
      <dataStore id="ds" name="An arbitrary display label"/>
      <dataStore id="other" name="Other"/>
      <process id="process" isExecutable="true">
        <startEvent id="start"/>
        <{task} id="task">{inputs}
          <dataOutputAssociation id="out">
          <sourceRef>output</sourceRef><targetRef>ref</targetRef>
        </dataOutputAssociation>
          {second}{script}
        </{task}>
        <dataStoreReference id="ref" dataStoreRef="ds"/>
        <dataStoreReference id="ref2" dataStoreRef="other"/>
        <endEvent id="end"/>
        <sequenceFlow id="a" sourceRef="start" targetRef="task"/>
        <sequenceFlow id="b" sourceRef="task" targetRef="end"/>
      </process></definitions>"""


class Provider:
    def __init__(self):
        self.values = {}
        self.reads = []

    def read(self, context):
        self.reads.append(context)
        return deepcopy(
            self.values.get(
                (context.tenant_id, context.store_key), api.DataStoreSnapshot({}, 0)
            )
        )

    def write(self, context, value, expected_version):
        key = (context.tenant_id, context.store_key)
        current = self.values.get(key, api.DataStoreSnapshot({}, 0))
        if expected_version != current.version:
            raise api.DataStoreConflictError("stale update")
        result = api.DataStoreSnapshot(deepcopy(value), current.version + 1)
        self.values[key] = result
        return result


def build(session, *, tenant="tenant", **kwargs):
    return _build_workflow(
        bpmn_xml=model(**kwargs),
        dmn_xml=None,
        bpmn_process_id="process",
        data_store_session=session,
        service_task_context=api.ServiceTaskContext(tenant, 12, 34),
    )


def test_script_store_shared_across_instances_and_isolated_by_tenant(session):
    provider = Provider()
    with api.data_store_provider_scope(provider):
        for _ in range(2):
            workflow = build(session)
            workflow.run_all(halt_on_manual=True)
            assert workflow.completed
        build(session, tenant="other-tenant").run_all(halt_on_manual=True)
    assert provider.values["tenant", "ds"].value == {"count": 2}
    assert provider.values["other-tenant", "ds"].value == {"count": 1}
    assert all(context.session is session for context in provider.reads)
    assert all(context.process_instance_id == 12 for context in provider.reads)


def test_output_only_task_observes_before_execution(session):
    provider = Provider()
    with api.data_store_provider_scope(provider):
        build(session, output_only=True).run_all(halt_on_manual=True)
    assert provider.values["tenant", "ds"].value == {"count": 1}


def test_restore_preserves_stale_revision_and_has_no_database_side_effects(session):
    provider = Provider()
    with api.data_store_provider_scope(provider):
        workflow = build(session, manual=True)
        workflow.run_all(halt_on_manual=True)
        state = _serialize_runtime_workflow(workflow)
        reads = len(provider.reads)
        restored = _restore_workflow(
            state,
            data_store_session=session,
            service_task_context=api.ServiceTaskContext("tenant", 12, 34),
        )
        assert len(provider.reads) == reads
        provider.values["tenant", "ds"] = api.DataStoreSnapshot({"count": 99}, 1)
        task = restored.get_tasks(state=TaskState.READY, manual=True)[0]
        task.data["ds"] = {"count": 1}
        with pytest.raises(api.DataStoreConflictError):
            task.complete()
    assert task.state == TaskState.ERROR
    assert provider.values["tenant", "ds"].value == {"count": 99}
    assert "session" not in state and "Provider" not in state


@pytest.mark.parametrize("value", [{1: "bad"}, float("nan"), (1, 2), {1, 2}, object()])
def test_non_json_documents_rejected(value):
    with pytest.raises(api.DataStoreExecutionError):
        json_document(value)


@pytest.mark.parametrize("output_only", [False, True])
@pytest.mark.parametrize(
    "snapshot",
    [
        api.DataStoreSnapshot((1, 2), 0),
        api.DataStoreSnapshot(float("nan"), 0),
        api.DataStoreSnapshot({"nested": [float("inf")]}, 0),
        api.DataStoreSnapshot({"nested": {1: "secret"}}, 0),
        api.DataStoreSnapshot(object(), 0),
        *[
            api.DataStoreSnapshot({"secret": "value"}, version)
            for version in (True, False, "1", 1.0, None, -1)
        ],
        None,
    ],
)
def test_malformed_provider_reads_fail_before_task_execution(
    session, snapshot, output_only
):
    class MalformedProvider(Provider):
        def read(self, context):
            return snapshot

    provider = MalformedProvider()
    with api.data_store_provider_scope(provider):
        workflow = build(session, output_only=output_only)
        workflow.spec.task_specs["task"].prescript = "prescript_ran = True"
        workflow.spec.task_specs["task"].script = "script_ran = True"
        with pytest.raises(api.DataStoreExecutionError) as error:
            workflow.run_all(halt_on_manual=True)
    task = workflow.get_tasks(state=TaskState.ERROR)[0]
    assert task.task_spec.name == "task"
    assert "ds" not in task.data
    assert "ds" not in task.internal_data.get("m8f_data_store_versions", {})
    assert "prescript_ran" not in task.data
    assert "script_ran" not in task.data
    assert provider.values == {}
    assert "secret" not in str(error.value)


class DatabaseProvider:
    """Update seeded documents through the execution session's transaction."""

    def __init__(self, table):
        self.table = table
        self.attempts = []
        self.written = []

    def read(self, context):
        row = context.session.execute(
            select(self.table.c.value, self.table.c.version).where(
                self.table.c.tenant_id == context.tenant_id,
                self.table.c.store_key == context.store_key,
            )
        ).one_or_none()
        return (
            api.DataStoreSnapshot({}, 0) if row is None else api.DataStoreSnapshot(*row)
        )

    def write(self, context, value, expected_version):
        self.attempts.append(context.store_key)
        result = context.session.execute(
            self.table.update()
            .where(
                self.table.c.tenant_id == context.tenant_id,
                self.table.c.store_key == context.store_key,
                self.table.c.version == expected_version,
            )
            .values(value=value, version=expected_version + 1)
        )
        if result.rowcount != 1:
            raise api.DataStoreConflictError("stale update")
        self.written.append(context.store_key)
        return self.read(context)


@pytest.fixture()
def database_provider(engine):
    metadata = MetaData()
    table = Table(
        "test_store_document",
        metadata,
        Column("tenant_id", String(255), primary_key=True),
        Column("store_key", String(255), primary_key=True),
        Column("value", JSON, nullable=False),
        Column("version", Integer, nullable=False),
    )
    metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(
            table.insert(),
            [
                {"tenant_id": "tenant", "store_key": key, "value": {}, "version": 1}
                for key in ("ds", "other")
            ]
            + [
                {
                    "tenant_id": "another-tenant",
                    "store_key": "ds",
                    "value": {"untouched": True},
                    "version": 7,
                }
            ],
        )
    try:
        yield DatabaseProvider(table)
    finally:
        metadata.drop_all(engine)


@pytest.mark.parametrize(
    ("observed_version", "response"),
    [
        *[
            (1, api.DataStoreSnapshot({"secret": "value"}, version))
            for version in (True, False, -1, "secret", 1.0, None, float("nan"))
        ],
        (1, None),
        pytest.param(0, api.DataStoreSnapshot({}, 0), id="unchanged-zero"),
        pytest.param(1, api.DataStoreSnapshot({}, 1), id="unchanged-positive"),
        pytest.param(1, api.DataStoreSnapshot({}, 0), id="decreased"),
    ],
)
def test_malformed_write_response_rolls_back_all_outputs(
    session, engine, database_provider, monkeypatch, observed_version, response
):
    provider = database_provider
    original_write = provider.write
    with engine.begin() as connection:
        connection.execute(
            provider.table.update()
            .where(provider.table.c.tenant_id == "tenant")
            .values(version=observed_version)
        )

    def malformed_write(context, value, expected_version):
        result = original_write(context, value, expected_version)
        return response if context.store_key == "other" else result

    monkeypatch.setattr(provider, "write", malformed_write)
    with api.data_store_provider_scope(provider):
        workflow = build(session, manual=True, extra_output=True)
        workflow.run_all(halt_on_manual=True)
        task = workflow.get_tasks(state=TaskState.READY, manual=True)[0]
        task.data.update(ds={"count": 1}, other={"count": 2})
        session.execute(
            provider.table.insert().values(
                tenant_id="tenant",
                store_key="unrelated",
                value={"keep": True},
                version=1,
            )
        )
        with pytest.raises(api.DataStoreExecutionError) as error:
            task.complete()
    assert "secret" not in str(error.value)
    assert task.state == TaskState.ERROR
    assert provider.written == ["ds", "other"]
    expected_observations = {"ds": observed_version, "other": observed_version}
    assert task.internal_data["m8f_data_store_versions"] == expected_observations
    assert not task.internal_data.get("m8f_data_store_outputs_written")
    state = _serialize_runtime_workflow(workflow)
    restored = _restore_workflow(
        state,
        data_store_session=session,
        service_task_context=api.ServiceTaskContext("tenant", 12, 34),
    )
    restored_task = restored.get_tasks(state=TaskState.ERROR)[0]
    assert (
        restored_task.internal_data["m8f_data_store_versions"] == expected_observations
    )
    assert not restored_task.internal_data.get("m8f_data_store_outputs_written")
    session.commit()
    with Session(engine) as verification_session:
        for key in ("ds", "other"):
            context = api.DataStoreContext("tenant", key, verification_session)
            assert provider.read(context) == api.DataStoreSnapshot({}, observed_version)
        context = api.DataStoreContext("tenant", "unrelated", verification_session)
        assert provider.read(context) == api.DataStoreSnapshot({"keep": True}, 1)
        context = api.DataStoreContext("another-tenant", "ds", verification_session)
        assert provider.read(context) == api.DataStoreSnapshot({"untouched": True}, 7)


@pytest.mark.parametrize("observed_version,version", [(0, 1), (0, 2), (4, 5), (4, 9)])
def test_write_response_accepts_increased_revision(session, observed_version, version):
    class RevisionProvider(Provider):
        def write(self, context, value, expected_version):
            result = super().write(context, value, expected_version)
            snapshot = api.DataStoreSnapshot(result.value, version)
            self.values[context.tenant_id, context.store_key] = snapshot
            return snapshot

    provider = RevisionProvider()
    provider.values["tenant", "ds"] = api.DataStoreSnapshot({}, observed_version)
    with api.data_store_provider_scope(provider):
        workflow = build(session, manual=True)
        workflow.run_all(halt_on_manual=True)
        task = workflow.get_tasks(state=TaskState.READY, manual=True)[0]
        task.data["ds"] = {"count": 1}
        task.complete()
        workflow.run_all(halt_on_manual=True)
    assert workflow.completed
    assert task.internal_data["m8f_data_store_versions"] == {"ds": version}
    assert task.internal_data["m8f_data_store_outputs_written"]


@pytest.mark.parametrize("conflict", [False, True])
def test_multiple_store_outputs_share_database_savepoint(
    session, engine, database_provider, conflict
):
    provider = database_provider
    table = provider.table
    with api.data_store_provider_scope(provider):
        workflow = build(session, manual=True, extra_output=True)
        workflow.run_all(halt_on_manual=True)
        task = workflow.get_tasks(state=TaskState.READY, manual=True)[0]
        assert task.internal_data["m8f_data_store_versions"] == {"ds": 1, "other": 1}
        task.data.update(ds={"count": 1}, other={"count": 2})
        if conflict:
            session.execute(
                table.update()
                .where(table.c.tenant_id == "tenant", table.c.store_key == "other")
                .values(value={"competing": True}, version=2)
            )
        session.execute(
            table.insert().values(
                tenant_id="tenant",
                store_key="unrelated",
                value={"keep": True},
                version=1,
            )
        )
        if conflict:
            with pytest.raises(api.DataStoreConflictError):
                task.complete()
            assert task.state == TaskState.ERROR
            assert provider.written == ["ds"]
            assert task.internal_data["m8f_data_store_versions"] == {
                "ds": 1,
                "other": 1,
            }
            assert not task.internal_data.get("m8f_data_store_outputs_written")
        else:
            task.complete()
            workflow.run_all(halt_on_manual=True)
            assert workflow.completed
            assert provider.written == ["ds", "other"]
            assert task.internal_data["m8f_data_store_versions"] == {
                "ds": 2,
                "other": 2,
            }
            assert task.internal_data["m8f_data_store_outputs_written"]
    assert provider.attempts == ["ds", "other"]
    expected = {
        "ds": api.DataStoreSnapshot({}, 1)
        if conflict
        else api.DataStoreSnapshot({"count": 1}, 2),
        "other": api.DataStoreSnapshot({"competing": True}, 2)
        if conflict
        else api.DataStoreSnapshot({"count": 2}, 2),
        "unrelated": api.DataStoreSnapshot({"keep": True}, 1),
    }
    for key, snapshot in expected.items():
        assert provider.read(api.DataStoreContext("tenant", key, session)) == snapshot
    session.commit()
    with Session(engine) as verification_session:
        for key, snapshot in expected.items():
            context = api.DataStoreContext("tenant", key, verification_session)
            assert provider.read(context) == snapshot
        context = api.DataStoreContext("another-tenant", "ds", verification_session)
        assert provider.read(context) == api.DataStoreSnapshot({"untouched": True}, 7)


@pytest.mark.parametrize(
    "source",
    [
        model().replace('dataStoreRef="ds"', 'dataStoreRef="missing"'),
        model().replace('id="ds"', 'id="bad key"'),
    ],
)
def test_invalid_models_rejected_without_reading(source):
    provider = Provider()
    with api.data_store_provider_scope(provider), pytest.raises(api.ValidationError):
        api.validate_data_store_bpmn(source)
    assert provider.reads == []


def test_scope_restores_previous_provider():
    outer, inner = Provider(), Provider()
    from m8flow_core.services.data_stores import _provider

    with api.data_store_provider_scope(outer):
        with api.data_store_provider_scope(inner):
            assert _provider() is inner
        assert _provider() is outer


def test_public_commands_bind_session(session):
    from datetime import UTC, datetime

    from m8flow_core.models.tenant import M8flowTenantModel
    from m8flow_core.models.user import UserModel
    from m8flow_core.services.authorization import ensure_v1_role

    tenant = M8flowTenantModel(id="stores", name="Stores", slug="stores")
    user = UserModel(
        username="store-admin",
        service="https://example.test/realms/stores",
        service_id="store-admin",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(session, tenant_id=tenant.id, role_name="admin", user_ids=[user.id])
    provider = Provider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="store-model",
                user_id=user.id,
                source_bpmn_xml=model(),
            ),
        )
        instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )
        assert instance.status == api.ProcessInstanceStatus.complete.value
        assert provider.values[tenant.id, "ds"].value == {"count": 1}
    assert all(context.session is session for context in provider.reads)


def test_called_process_and_timer_restore_use_current_execution_context(session):
    from datetime import UTC, datetime, timedelta

    from m8flow_core.services.call_activities import CallActivityDefinition

    provider = Provider()
    parent = """<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
        targetNamespace="test"><process id="parent" isExecutable="true">
        <startEvent id="start"/><callActivity id="call" calledElement="process"/>
        <endEvent id="end"/><sequenceFlow id="a" sourceRef="start" targetRef="call"/>
        <sequenceFlow id="b" sourceRef="call" targetRef="end"/>
        </process></definitions>"""
    context = api.ServiceTaskContext("tenant", 12, 34)
    with api.data_store_provider_scope(provider):
        workflow = _build_workflow(
            bpmn_xml=parent,
            dmn_xml=None,
            bpmn_process_id="parent",
            data_store_session=session,
            service_task_context=context,
            call_activity_context=api.CallActivityContext("tenant", "", 12, 34),
            call_activity_resolver=lambda _: CallActivityDefinition("process", model()),
        )
        workflow.run_all(halt_on_manual=True)
        assert provider.values["tenant", "ds"].value == {"count": 1}
        timer = model().replace(
            '<sequenceFlow id="a" sourceRef="start" targetRef="task"/>',
            """<intermediateCatchEvent id="wait"><timerEventDefinition>
            <timeDuration>'PT1S'</timeDuration></timerEventDefinition></intermediateCatchEvent>
            <sequenceFlow id="a" sourceRef="start" targetRef="wait"/>
            <sequenceFlow id="c" sourceRef="wait" targetRef="task"/>""",
        )
        workflow = _build_workflow(
            bpmn_xml=timer,
            dmn_xml=None,
            bpmn_process_id="process",
            data_store_session=session,
            service_task_context=context,
        )
        workflow.run_all(halt_on_manual=True)
        state = _serialize_runtime_workflow(workflow)
        restored = _restore_workflow(
            state, data_store_session=session, service_task_context=context
        )
        for task in restored.get_tasks(state=TaskState.WAITING):
            if task.task_spec.name == "wait":
                task.internal_data["event_value"] = (
                    datetime.now(UTC) - timedelta(seconds=1)
                ).isoformat()
        restored.refresh_timers()
        restored.run_all(halt_on_manual=True)
        assert restored.completed
        assert provider.values["tenant", "ds"].value == {"count": 2}


def test_conflict_errors_instance_and_explicit_retry_rereads(session):
    from sqlalchemy import select

    from m8flow_core.models.process_instance import ProcessInstanceModel
    from test_service_task_runtime import _seed_tenant_and_admin

    class RacingProvider(Provider):
        race = True

        def write(self, context, value, expected_version):
            if self.race:
                self.race = False
                self.values[context.tenant_id, context.store_key] = (
                    api.DataStoreSnapshot({"count": 99}, 1)
                )
            return super().write(context, value, expected_version)

    tenant, user = _seed_tenant_and_admin(session)
    provider = RacingProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="conflict",
                user_id=user.id,
                source_bpmn_xml=model(),
            ),
        )
        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                ),
            )
        instance = session.scalar(select(ProcessInstanceModel))
        assert instance.status == api.ProcessInstanceStatus.error.value
        restored = _restore_workflow(instance.workflow_state_json)
        assert restored.get_tasks(state=TaskState.ERROR)[0].task_spec.name == "task"
        session.commit()
        api.execute_command(
            session,
            api.RetryProcessInstanceCommand(
                tenant_id=tenant.id, process_instance_id=instance.id, user_id=user.id
            ),
        )
        assert instance.status == api.ProcessInstanceStatus.complete.value
        assert provider.values[tenant.id, "ds"].value == {"count": 100}


def test_manual_task_retry_refreshes_data_store_snapshot_and_recovers_from_read_error(
    session,
):
    from sqlalchemy import select

    from m8flow_core.models.process_instance import ProcessInstanceModel
    from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
    from test_service_task_runtime import _seed_tenant_and_admin

    class RacingProvider(Provider):
        def __init__(self):
            super().__init__()
            self.race = True
            self.expected_versions = []
            self.concurrent_write_seen = False
            self.fail_refresh_read = True

        def read(self, context):
            if self.concurrent_write_seen and self.fail_refresh_read:
                self.fail_refresh_read = False
                raise api.DataStoreExecutionError("temporary provider read failure")
            return super().read(context)

        def write(self, context, value, expected_version):
            self.expected_versions.append(expected_version)
            if self.race:
                self.race = False
                self.concurrent_write_seen = True
                self.values[context.tenant_id, context.store_key] = (
                    api.DataStoreSnapshot({"count": 99}, 1)
                )
                raise api.DataStoreConflictError("simulated concurrent update")
            return super().write(context, value, expected_version)

    tenant, user = _seed_tenant_and_admin(session)
    provider = RacingProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="data-store-manual-retry-refresh",
                user_id=user.id,
                source_bpmn_xml=model(),
            ),
        )
        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                ),
            )

        instance = session.scalar(select(ProcessInstanceModel))
        assert instance is not None
        assert instance.status == api.ProcessInstanceStatus.error.value
        events = api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant.id, process_instance_id=instance.id
            ),
        )
        failed_events = [
            event
            for event in events
            if event.event_type == api.TaskEventType.task_failed.value
        ]
        assert len(failed_events) == 1
        assert failed_events[0].task_guid is not None

        first_retry = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=instance.id,
                task_run_id=failed_events[0].task_guid,
                user_id=user.id,
            ),
        )
        assert first_retry.status == api.ProcessInstanceStatus.error.value
        first_attempt = session.scalars(
            select(TaskRetryAttemptModel).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
                TaskRetryAttemptModel.process_instance_id == instance.id,
            )
        ).one()
        assert first_attempt.attempt_number == 1
        assert first_attempt.outcome == "failed"
        assert first_attempt.failure_type == "DataStoreExecutionError"
        assert provider.expected_versions == [0]

        api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=instance.id,
                task_run_id=failed_events[0].task_guid,
                user_id=user.id,
            ),
        )
        attempts = session.scalars(
            select(TaskRetryAttemptModel)
            .where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
                TaskRetryAttemptModel.process_instance_id == instance.id,
            )
            .order_by(TaskRetryAttemptModel.attempt_number)
        ).all()

    assert instance.status == api.ProcessInstanceStatus.complete.value
    assert [(attempt.attempt_number, attempt.outcome) for attempt in attempts] == [
        (1, "failed"),
        (2, "succeeded"),
    ]
    assert provider.values[tenant.id, "ds"].value == {"count": 100}
    assert provider.values[tenant.id, "ds"].version == 2
    assert provider.expected_versions == [0, 1]


def test_manual_task_retry_refreshes_output_only_data_store_version(session):
    from sqlalchemy import select

    from m8flow_core.models.process_instance import ProcessInstanceModel
    from test_service_task_runtime import _seed_tenant_and_admin

    class RacingProvider(Provider):
        def __init__(self):
            super().__init__()
            self.race = True
            self.expected_versions = []

        def write(self, context, value, expected_version):
            self.expected_versions.append(expected_version)
            if self.race:
                self.race = False
                self.values[context.tenant_id, context.store_key] = (
                    api.DataStoreSnapshot({"count": 99}, 1)
                )
                raise api.DataStoreConflictError("simulated concurrent update")
            return super().write(context, value, expected_version)

    tenant, user = _seed_tenant_and_admin(session)
    provider = RacingProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="data-store-output-only-manual-retry",
                user_id=user.id,
                source_bpmn_xml=model(output_only=True),
            ),
        )
        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                ),
            )

        instance = session.scalar(select(ProcessInstanceModel))
        assert instance is not None
        events = api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant.id, process_instance_id=instance.id
            ),
        )
        failed_events = [
            event
            for event in events
            if event.event_type == api.TaskEventType.task_failed.value
        ]
        assert len(failed_events) == 1
        assert failed_events[0].task_guid is not None

        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=instance.id,
                task_run_id=failed_events[0].task_guid,
                user_id=user.id,
            ),
        )

    assert retried.status == api.ProcessInstanceStatus.complete.value
    assert provider.values[tenant.id, "ds"].value == {"count": 1}
    assert provider.values[tenant.id, "ds"].version == 2
    assert provider.expected_versions == [0, 1]


def test_manual_retry_refreshes_nested_data_store_task(session):
    from sqlalchemy import select

    from m8flow_core.models.process_instance import ProcessInstanceModel
    from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
    from test_service_task_runtime import _seed_tenant_and_admin

    source = """<bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="nested_data_store_manual_retry" isExecutable="true">
        <bpmn:dataStore id="ds" name="Document"/>
        <bpmn:startEvent id="start"/>
        <bpmn:subProcess id="nested">
          <bpmn:startEvent id="nested_start"/>
          <bpmn:scriptTask id="write">
            <bpmn:dataInputAssociation id="input_association">
              <bpmn:sourceRef>ds_ref</bpmn:sourceRef>
              <bpmn:targetRef>input</bpmn:targetRef>
            </bpmn:dataInputAssociation>
            <bpmn:dataOutputAssociation id="output_association">
              <bpmn:sourceRef>output</bpmn:sourceRef>
              <bpmn:targetRef>ds_ref</bpmn:targetRef>
            </bpmn:dataOutputAssociation>
            <bpmn:script>ds = {"count": ds.get("count", 0) + 1}</bpmn:script>
          </bpmn:scriptTask>
          <bpmn:dataStoreReference id="ds_ref" dataStoreRef="ds"/>
          <bpmn:endEvent id="nested_end"/>
          <bpmn:sequenceFlow id="nested_write" sourceRef="nested_start"
                             targetRef="write"/>
          <bpmn:sequenceFlow id="write_end" sourceRef="write"
                             targetRef="nested_end"/>
        </bpmn:subProcess>
        <bpmn:endEvent id="end"/>
        <bpmn:sequenceFlow id="start_nested" sourceRef="start" targetRef="nested"/>
        <bpmn:sequenceFlow id="nested_end_flow" sourceRef="nested" targetRef="end"/>
      </bpmn:process>
    </bpmn:definitions>"""

    class RacingProvider(Provider):
        def __init__(self):
            super().__init__()
            self.race = True
            self.expected_versions = []

        def write(self, context, value, expected_version):
            self.expected_versions.append(expected_version)
            if self.race:
                self.race = False
                self.values[context.tenant_id, context.store_key] = (
                    api.DataStoreSnapshot({"count": 99}, 1)
                )
                raise api.DataStoreConflictError("simulated concurrent update")
            return super().write(context, value, expected_version)

    tenant, user = _seed_tenant_and_admin(session)
    provider = RacingProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="nested-data-store-manual-retry",
                user_id=user.id,
                source_bpmn_xml=source,
            ),
        )
        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                ),
            )

        instance = session.scalar(select(ProcessInstanceModel))
        assert instance is not None
        failed_workflow = _restore_workflow(instance.workflow_state_json)
        failed_tasks = failed_workflow.get_tasks(state=TaskState.ERROR)
        assert len(failed_tasks) == 1
        assert failed_tasks[0].task_spec.name == "write"
        task_run_id = str(failed_tasks[0].id)

        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant.id,
                process_instance_id=instance.id,
                task_run_id=task_run_id,
                user_id=user.id,
            ),
        )
        attempts = session.scalars(
            select(TaskRetryAttemptModel).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant.id,
                TaskRetryAttemptModel.process_instance_id == instance.id,
            )
        ).all()

    assert retried.status == api.ProcessInstanceStatus.complete.value
    assert [
        (attempt.task_run_id, attempt.attempt_number, attempt.outcome)
        for attempt in attempts
    ] == [(task_run_id, 1, "succeeded")]
    assert provider.values[tenant.id, "ds"].value == {"count": 100}
    assert provider.values[tenant.id, "ds"].version == 2
    assert provider.expected_versions == [0, 1]


def test_manual_data_store_retry_rolls_back_with_caller_transaction(
    session, engine, database_provider
):
    from sqlalchemy import select

    from m8flow_core.models.process_instance import ProcessInstanceModel
    from m8flow_core.models.task_retry_attempt import TaskRetryAttemptModel
    from test_signal_publication import seed_actor

    class FailFirstWriteProvider(DatabaseProvider):
        def __init__(self, table):
            super().__init__(table)
            self.fail = True

        def write(self, context, value, expected_version):
            if self.fail:
                self.fail = False
                raise api.DataStoreConflictError("simulated first write conflict")
            return super().write(context, value, expected_version)

    tenant_id, user_id = seed_actor(session, "tenant")
    provider = FailFirstWriteProvider(database_provider.table)
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant_id,
                bpmn_identifier="data-store-retry-caller-rollback",
                user_id=user_id,
                source_bpmn_xml=model(),
            ),
        )
        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant_id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user_id,
                ),
            )

        instance = session.scalar(select(ProcessInstanceModel))
        assert instance is not None
        process_instance_id = instance.id
        events = api.execute_query(
            session,
            api.GetProcessInstanceEventsQuery(
                tenant_id=tenant_id, process_instance_id=process_instance_id
            ),
        )
        failed_events = [
            event
            for event in events
            if event.event_type == api.TaskEventType.task_failed.value
        ]
        assert len(failed_events) == 1
        assert failed_events[0].task_guid is not None
        task_run_id = failed_events[0].task_guid
        session.commit()

        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
                task_run_id=task_run_id,
                user_id=user_id,
            ),
        )
        assert retried.status == api.ProcessInstanceStatus.complete.value
        assert provider.read(api.DataStoreContext(tenant_id, "ds", session)) == (
            api.DataStoreSnapshot({"count": 1}, 2)
        )
        committed_attempts = session.scalars(
            select(TaskRetryAttemptModel).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                TaskRetryAttemptModel.process_instance_id == process_instance_id,
            )
        ).all()
        assert len(committed_attempts) == 1
        assert committed_attempts[0].outcome == "succeeded"
        session.rollback()
        session.expunge_all()

    with Session(engine) as verification_session:
        restored = api.execute_query(
            verification_session,
            api.GetProcessInstanceQuery(
                tenant_id=tenant_id, process_instance_id=process_instance_id
            ),
        )
        assert restored.status == api.ProcessInstanceStatus.error.value
        assert provider.read(
            api.DataStoreContext(tenant_id, "ds", verification_session)
        ) == api.DataStoreSnapshot({}, 1)
        assert (
            verification_session.scalar(
                select(TaskRetryAttemptModel).where(
                    TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                    TaskRetryAttemptModel.process_instance_id == process_instance_id,
                )
            )
            is None
        )

    with api.data_store_provider_scope(provider):
        retried = api.execute_command(
            session,
            api.RetryFailedTaskCommand(
                tenant_id=tenant_id,
                process_instance_id=process_instance_id,
                task_run_id=task_run_id,
                user_id=user_id,
            ),
        )
        assert retried.status == api.ProcessInstanceStatus.complete.value
        session.commit()

    with Session(engine) as verification_session:
        committed = api.execute_query(
            verification_session,
            api.GetProcessInstanceQuery(
                tenant_id=tenant_id, process_instance_id=process_instance_id
            ),
        )
        assert committed.status == api.ProcessInstanceStatus.complete.value
        assert provider.read(
            api.DataStoreContext(tenant_id, "ds", verification_session)
        ) == api.DataStoreSnapshot({"count": 1}, 2)
        committed_attempts = verification_session.scalars(
            select(TaskRetryAttemptModel).where(
                TaskRetryAttemptModel.m8f_tenant_id == tenant_id,
                TaskRetryAttemptModel.process_instance_id == process_instance_id,
            )
        ).all()
        assert len(committed_attempts) == 1
        assert committed_attempts[0].attempt_number == 1
        assert committed_attempts[0].outcome == "succeeded"


def test_data_store_task_failure_rollback_restores_manual_task(session):
    from test_service_task_runtime import _seed_tenant_and_admin

    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
      xmlns:m8flow="urn:m8flow:bpmn:extensions">
      <bpmn:process id="data_store_retry_rollback" isExecutable="true">
        <bpmn:laneSet><bpmn:lane id="review_lane" name="Review">
          <bpmn:flowNodeRef>review</bpmn:flowNodeRef>
        </bpmn:lane></bpmn:laneSet>
        <bpmn:dataStore id="ds" name="Document"/>
        <bpmn:dataStoreReference id="ds_ref" dataStoreRef="ds"/>
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review"/>
        <bpmn:userTask id="review" name="Review"/>
        <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="write"/>
        <bpmn:scriptTask id="write"><bpmn:extensionElements>
          <m8flow:manualRetries>1</m8flow:manualRetries>
        </bpmn:extensionElements>
          <bpmn:dataOutputAssociation id="out">
            <bpmn:sourceRef>output</bpmn:sourceRef>
            <bpmn:targetRef>ds_ref</bpmn:targetRef>
          </bpmn:dataOutputAssociation>
          <bpmn:script>ds = {"count": 1}</bpmn:script>
        </bpmn:scriptTask>
        <bpmn:sequenceFlow id="f3" sourceRef="write" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""

    class FailOnceProvider(Provider):
        fail = True

        def write(self, context, value, expected_version):
            if self.fail:
                self.fail = False
                raise api.DataStoreConflictError("simulated concurrent update")
            return super().write(context, value, expected_version)

    provider = FailOnceProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="data-store-task-failure-rollback",
                user_id=user.id,
                source_bpmn_xml=source,
                properties_json={"lane_owners": {"Review": [user.username]}},
            ),
        )
    with api.data_store_provider_scope(provider):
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
                tenant_id=tenant.id,
                work_item_id=pending[0].id,
                user_id=user.id,
            ),
        )
        session.commit()

        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.CompleteTaskCommand(
                    tenant_id=tenant.id,
                    work_item_id=pending[0].id,
                    user_id=user.id,
                ),
            )
        assert process_instance.status == api.ProcessInstanceStatus.error.value
        assert provider.values == {}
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
        assert restored.status == api.ProcessInstanceStatus.user_input_required.value
        assert not any(
            event.event_type == api.TaskEventType.task_failed.value for event in events
        )

        api.execute_command(
            session,
            api.CompleteTaskCommand(
                tenant_id=tenant.id,
                work_item_id=pending[0].id,
                user_id=user.id,
            ),
        )
        assert restored.status == api.ProcessInstanceStatus.complete.value
        assert provider.values[tenant.id, "ds"].value == {"count": 1}


@pytest.mark.parametrize("commit_failure", [False, True], ids=["rollback", "commit"])
def test_nested_data_store_failure_after_restore_respects_caller_transaction(
    session, commit_failure
):
    from test_service_task_runtime import _seed_tenant_and_admin

    tenant, user = _seed_tenant_and_admin(session)
    source = """<bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="nested_data_store_rollback" isExecutable="true">
        <bpmn:laneSet><bpmn:lane id="review_lane" name="Review">
          <bpmn:flowNodeRef>review</bpmn:flowNodeRef>
        </bpmn:lane></bpmn:laneSet>
        <bpmn:dataStore id="ds" name="Document"/>
        <bpmn:startEvent id="start"/>
        <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review"/>
        <bpmn:userTask id="review" name="Review"/>
        <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="nested"/>
        <bpmn:subProcess id="nested">
          <bpmn:startEvent id="nested_start"/>
          <bpmn:scriptTask id="write">
            <bpmn:dataOutputAssociation id="out">
              <bpmn:sourceRef>output</bpmn:sourceRef>
              <bpmn:targetRef>ds_ref</bpmn:targetRef>
            </bpmn:dataOutputAssociation>
            <bpmn:script>ds = {"count": 1}</bpmn:script>
          </bpmn:scriptTask>
          <bpmn:dataStoreReference id="ds_ref" dataStoreRef="ds"/>
          <bpmn:endEvent id="nested_end"/>
          <bpmn:sequenceFlow id="f3" sourceRef="nested_start" targetRef="write"/>
          <bpmn:sequenceFlow id="f4" sourceRef="write" targetRef="nested_end"/>
        </bpmn:subProcess>
        <bpmn:sequenceFlow id="f5" sourceRef="nested" targetRef="end"/>
        <bpmn:endEvent id="end"/>
      </bpmn:process>
    </bpmn:definitions>"""

    class FailOnceProvider(Provider):
        fail = True

        def write(self, context, value, expected_version):
            if self.fail:
                self.fail = False
                raise api.DataStoreConflictError("simulated concurrent update")
            return super().write(context, value, expected_version)

    provider = FailOnceProvider()
    with api.data_store_provider_scope(provider):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="nested-data-store-failure-rollback",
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
                tenant_id=tenant.id,
                work_item_id=pending[0].id,
                user_id=user.id,
            ),
        )
        # The completion below restores the persisted workflow before entering
        # the nested subprocess and reaching its failing Data Store task.
        session.commit()
        session.expire_all()

        with pytest.raises(api.DataStoreConflictError):
            api.execute_command(
                session,
                api.CompleteTaskCommand(
                    tenant_id=tenant.id,
                    work_item_id=pending[0].id,
                    user_id=user.id,
                ),
            )
        assert process_instance.status == api.ProcessInstanceStatus.error.value
        assert provider.values == {}
        process_instance_id = process_instance.id
        if commit_failure:
            session.commit()
            session.expire_all()
            restored = api.execute_query(
                session,
                api.GetProcessInstanceQuery(
                    tenant_id=tenant.id, process_instance_id=process_instance_id
                ),
            )
            events = api.execute_query(
                session,
                api.GetProcessInstanceEventsQuery(
                    tenant_id=tenant.id, process_instance_id=process_instance_id
                ),
            )
            failed_workflow = _restore_workflow(restored.workflow_state_json)
            failed_tasks = failed_workflow.get_tasks(state=TaskState.ERROR)
            assert restored.status == api.ProcessInstanceStatus.error.value
            assert [task.task_spec.name for task in failed_tasks] == ["write"]
            assert any(
                event.event_type == api.TaskEventType.task_failed.value
                and event.task_guid == str(failed_tasks[0].id)
                for event in events
            )

            api.execute_command(
                session,
                api.RetryProcessInstanceCommand(
                    tenant_id=tenant.id,
                    process_instance_id=process_instance_id,
                    user_id=user.id,
                ),
            )
            assert restored.status == api.ProcessInstanceStatus.complete.value
        else:
            session.rollback()
            session.expire_all()

            restored = api.execute_query(
                session,
                api.GetProcessInstanceQuery(
                    tenant_id=tenant.id, process_instance_id=process_instance_id
                ),
            )
            events = api.execute_query(
                session,
                api.GetProcessInstanceEventsQuery(
                    tenant_id=tenant.id, process_instance_id=process_instance_id
                ),
            )
            assert (
                restored.status == api.ProcessInstanceStatus.user_input_required.value
            )
            assert not any(
                event.event_type == api.TaskEventType.task_failed.value
                for event in events
            )

            api.execute_command(
                session,
                api.CompleteTaskCommand(
                    tenant_id=tenant.id,
                    work_item_id=pending[0].id,
                    user_id=user.id,
                ),
            )
            assert restored.status == api.ProcessInstanceStatus.complete.value
        assert provider.values[tenant.id, "ds"].value == {"count": 1}


def test_due_timer_start_discovery_never_reads_or_writes_stores():
    from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
    from m8flow_core.services.workflow_runtime import (
        _collect_timer_start_payloads_for_definition,
    )

    provider = Provider()
    definition = BpmnProcessDefinitionModel(properties_json={})
    definition.source_bpmn_xml = model().replace(
        '<startEvent id="start"/>',
        """<startEvent id="start"><timerEventDefinition>
        <timeDate>'2000-01-01T00:00:00Z'</timeDate>
        </timerEventDefinition></startEvent>""",
    )
    with api.data_store_provider_scope(provider):
        payloads = _collect_timer_start_payloads_for_definition(definition)
    assert len(payloads) == 1
    assert provider.reads == []
    assert provider.values == {}


def test_output_only_revision_observed_before_prescript(session):
    from uuid import UUID

    class CheckingProvider(Provider):
        def read(self, context):
            task = workflow.get_task_from_id(UUID(context.task_guid))
            assert "pre_ran" not in task.data
            return super().read(context)

    provider = CheckingProvider()
    with api.data_store_provider_scope(provider):
        workflow = build(session, output_only=True)
        workflow.spec.task_specs["task"].prescript = "pre_ran = True"
        workflow.run_all(halt_on_manual=True)
        assert provider.values["tenant", "ds"].value == {"count": 1}
