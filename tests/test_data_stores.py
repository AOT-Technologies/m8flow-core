#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#
from __future__ import annotations

from copy import deepcopy

import pytest
from SpiffWorkflow.util.task import TaskState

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
