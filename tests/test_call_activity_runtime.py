#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from lxml import etree
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.errors import CallActivityResolutionError
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.process_instance import WORKFLOW_STATE_JSON_DATA_KEY
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.call_activity_mappings import _parse_call_mappings
from m8flow_core.services.multi_instance_runtime import (
    RuntimeParallelMultiInstanceTask,
    RuntimeSequentialMultiInstanceTask,
)
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _build_workflow,
    _restore_workflow,
)


class _FailingConnector:
    connector_key = "demo"

    def list_commands(self):
        return (
            api.ServiceTaskCommandDefinition(connector_key="demo", command_name="Fail"),
        )

    def execute(self, _request):
        raise RuntimeError("child connector failed")


FIXTURES = Path(__file__).with_name("fixtures")
PARENT_BPMN = (FIXTURES / "simple-call-activity.bpmn").read_text(encoding="utf-8")
CHILD_BPMN = (FIXTURES / "call-activity-child.bpmn").read_text(encoding="utf-8")
MAPPED_CHILD_BPMN = (FIXTURES / "call-activity-mapped-child.bpmn").read_text(
    encoding="utf-8"
)
MAPPED_PARENT_BPMN = (FIXTURES / "call-activity-mapped-parent.bpmn").read_text(
    encoding="utf-8"
)
MAPPED_SCRIPT_CHILD_BPMN = (
    FIXTURES / "call-activity-mapped-child-script.bpmn"
).read_text(encoding="utf-8")
MAPPED_WAITING_CHILD_BPMN = (
    FIXTURES / "call-activity-mapped-child-waiting.bpmn"
).read_text(encoding="utf-8")
MAPPED_INPUT_ASSOCIATION = (
    "      <bpmn:dataInputAssociation>"
    "<bpmn:sourceRef>customerName</bpmn:sourceRef>"
    "<bpmn:targetRef>call_patient_name</bpmn:targetRef>"
    "</bpmn:dataInputAssociation>\n"
)
MAPPED_OUTPUT_ASSOCIATION = (
    "      <bpmn:dataOutputAssociation>"
    "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
    "<bpmn:targetRef>customerId</bpmn:targetRef>"
    "</bpmn:dataOutputAssociation>\n"
)
FAILING_CHILD_BPMN = (FIXTURES / "call-activity-failing-child.bpmn").read_text(
    encoding="utf-8"
)
CALL_ACTIVITY_LOOP_CHILD_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="child_process" isExecutable="true">
    <bpmn:startEvent id="child_start" />
    <bpmn:scriptTask id="record_iteration">
      <bpmn:script>iteration_result = loopCounter</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:endEvent id="child_end" />
    <bpmn:sequenceFlow id="child_flow_1"
      sourceRef="child_start" targetRef="record_iteration" />
    <bpmn:sequenceFlow id="child_flow_2"
      sourceRef="record_iteration" targetRef="child_end" />
  </bpmn:process>
</bpmn:definitions>
"""


CALL_ACTIVITY_COLLECTION_CHILD_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="child_process" isExecutable="true">
    <bpmn:startEvent id="child_start" />
    <bpmn:scriptTask id="record_item">
      <bpmn:script>seen_item = loop_item</bpmn:script>
    </bpmn:scriptTask>
    <bpmn:endEvent id="child_end" />
    <bpmn:sequenceFlow id="collection_flow_1"
      sourceRef="child_start" targetRef="record_item" />
    <bpmn:sequenceFlow id="collection_flow_2"
      sourceRef="record_item" targetRef="child_end" />
  </bpmn:process>
</bpmn:definitions>
"""


def _parent_with_process_io_bpmn() -> str:
    return (
        MAPPED_PARENT_BPMN.replace(
            '    <bpmn:property id="customerName" name="customerName" />\n'
            '    <bpmn:property id="customerId" name="customerId" />',
            """    <bpmn:ioSpecification>
      <bpmn:dataInput id="parent_input" name="customerName" />
      <bpmn:dataOutput id="parent_output" name="customerId" />
      <bpmn:inputSet id="parent_inputs">
        <bpmn:dataInputRefs>parent_input</bpmn:dataInputRefs>
      </bpmn:inputSet>
      <bpmn:outputSet id="parent_outputs">
        <bpmn:dataOutputRefs>parent_output</bpmn:dataOutputRefs>
      </bpmn:outputSet>
    </bpmn:ioSpecification>""",
        )
        .replace(
            MAPPED_INPUT_ASSOCIATION,
            "      <bpmn:dataInputAssociation>"
            "<bpmn:sourceRef>parent_input</bpmn:sourceRef>"
            "<bpmn:targetRef>call_patient_name</bpmn:targetRef>"
            "</bpmn:dataInputAssociation>\n",
        )
        .replace(
            MAPPED_OUTPUT_ASSOCIATION,
            "      <bpmn:dataOutputAssociation>"
            "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
            "<bpmn:targetRef>parent_output</bpmn:targetRef>"
            "</bpmn:dataOutputAssociation>\n",
        )
    )


def _seed(session: Session) -> tuple[M8flowTenantModel, UserModel]:
    tenant = M8flowTenantModel(id="call-tenant", name="Calls", slug="call-tenant")
    user = UserModel(
        username="caller",
        email="caller@example.com",
        service="http://localhost/realms/call-tenant",
        service_id="caller",
        display_name="Caller",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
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


def _start(
    session: Session,
    tenant: M8flowTenantModel,
    user: UserModel,
    resolver,
    submission_metadata: dict[str, str] | None = None,
    bpmn_xml: str = PARENT_BPMN,
):
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="parent-model",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
        ),
    )
    instance = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            submission_metadata=submission_metadata,
            call_activity_resolver=resolver,
        ),
    )
    return definition, instance


def test_call_activity_rejects_child_with_compensation(session: Session) -> None:
    tenant, user = _seed(session)
    child_bpmn = (FIXTURES / "compensation_saga.bpmn").read_text(encoding="utf-8")
    child_bpmn = child_bpmn.replace('id="saga"', 'id="child_process"', 1)

    def resolver(_context: api.CallActivityContext) -> api.CallActivityDefinition:
        return api.CallActivityDefinition("child_process", child_bpmn)

    with pytest.raises(CallActivityResolutionError, match="uses compensation"):
        _start(session, tenant, user, resolver)


def test_call_activity_waits_in_child_then_parent_completes(session: Session) -> None:
    tenant, user = _seed(session)
    resolver_contexts: list[api.CallActivityContext] = []

    def resolver(context: api.CallActivityContext):
        resolver_contexts.append(context)
        return api.CallActivityDefinition("child_process", CHILD_BPMN)

    _, instance = _start(session, tenant, user, resolver)
    assert instance.status == api.ProcessInstanceStatus.user_input_required
    assert len(resolver_contexts) == 1
    assert resolver_contexts[0].tenant_id == tenant.id
    tasks = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    assert len(tasks) == 1
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id,
            work_item_id=tasks[0].id,
            user_id=user.id,
        ),
    )
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            tenant_id=tenant.id,
            work_item_id=tasks[0].id,
            user_id=user.id,
        ),
    )
    refreshed = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=instance.id,
        ),
    )
    assert refreshed.status == api.ProcessInstanceStatus.complete


def test_keyed_start_input_maps_into_call_activity_child(session: Session) -> None:
    tenant, user = _seed(session)
    resolver_contexts: list[api.CallActivityContext] = []

    def resolver(context: api.CallActivityContext) -> api.CallActivityDefinition:
        resolver_contexts.append(context)
        return api.CallActivityDefinition("child_process", MAPPED_SCRIPT_CHILD_BPMN)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="start-input-call-parent",
            user_id=user.id,
            source_bpmn_xml=MAPPED_PARENT_BPMN,
        ),
    )

    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_input={"customerName": "Ada"},
            start_key="start-input-call-key",
            start_caller_id="call-activity-tests",
            call_activity_resolver=resolver,
        ),
    )

    assert result.created is True
    assert result.instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(result.instance.workflow_state_json)["data"]
    assert data["customerId"] == "Ada_id"
    assert len(resolver_contexts) == 1
    assert resolver_contexts[0].tenant_id == tenant.id


@pytest.mark.parametrize(
    "child_scope", ["process", "embedded-subprocess"], ids=["process", "subprocess"]
)
def test_called_process_script_retry_uses_child_retry_policy(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
    child_scope: str,
) -> None:
    tenant, user = _seed(session)
    parent_xml = (
        PARENT_BPMN.replace(
            'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
            'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
            'xmlns:m8flow="urn:m8flow:bpmn:extensions"',
        )
        .replace(
            '    <bpmn:callActivity id="call_child" name="Call child" '
            'calledElement="child_process" />',
            '    <bpmn:scriptTask id="shared_script"><bpmn:extensionElements>'
            "<m8flow:manualRetries>0</m8flow:manualRetries></bpmn:extensionElements>"
            "<bpmn:script>parent_ran = True</bpmn:script></bpmn:scriptTask>\n"
            '    <bpmn:callActivity id="call_child" name="Call child" '
            'calledElement="child_process" />',
        )
        .replace(
            'sourceRef="parent_start" targetRef="call_child"',
            'sourceRef="parent_start" targetRef="shared_script"',
        )
        .replace(
            '    <bpmn:sequenceFlow id="parent_flow_2" sourceRef="call_child" '
            'targetRef="parent_end" />',
            '    <bpmn:sequenceFlow id="parent_flow_1b" sourceRef="shared_script" '
            'targetRef="call_child" />\n'
            '    <bpmn:sequenceFlow id="parent_flow_2" sourceRef="call_child" '
            'targetRef="parent_end" />',
        )
    )
    script_task = """<bpmn:scriptTask id="shared_script">
      <bpmn:extensionElements><m8flow:manualRetries>2</m8flow:manualRetries>
      </bpmn:extensionElements><bpmn:script>child_result = "ok"</bpmn:script>
    </bpmn:scriptTask>"""
    if child_scope == "embedded-subprocess":
        child_flow = f"""<bpmn:startEvent id="child_start" />
    <bpmn:subProcess id="nested_scope">
      <bpmn:startEvent id="nested_start" />
      {script_task}
      <bpmn:endEvent id="nested_end" />
      <bpmn:sequenceFlow id="nested_flow_1" sourceRef="nested_start"
        targetRef="shared_script" />
      <bpmn:sequenceFlow id="nested_flow_2" sourceRef="shared_script"
        targetRef="nested_end" />
    </bpmn:subProcess>
    <bpmn:endEvent id="child_end" />
    <bpmn:sequenceFlow id="child_flow_1" sourceRef="child_start"
      targetRef="nested_scope" />
    <bpmn:sequenceFlow id="child_flow_2" sourceRef="nested_scope"
      targetRef="child_end" />"""
    else:
        child_flow = f"""<bpmn:startEvent id="child_start" />
    {script_task}
    <bpmn:endEvent id="child_end" />
    <bpmn:sequenceFlow id="child_flow_1" sourceRef="child_start"
      targetRef="shared_script" />
    <bpmn:sequenceFlow id="child_flow_2" sourceRef="shared_script"
      targetRef="child_end" />"""
    child_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:m8flow="urn:m8flow:bpmn:extensions">
  <bpmn:process id="child_process" isExecutable="true">
    {child_flow}
  </bpmn:process>
</bpmn:definitions>"""
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="call-child-retry-policy",
            user_id=user.id,
            source_bpmn_xml=parent_xml,
        ),
    )
    session.commit()
    from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine

    execute_script = PythonScriptEngine.execute
    script_calls = 0

    def fail_first_child_script(script_engine, task, script, external_context=None):
        nonlocal script_calls
        if task.task_spec.bpmn_id == "shared_script" and task.workflow.spec.name in {
            "child_process",
            "nested_scope",
        }:
            script_calls += 1
            if script_calls == 1:
                raise script_engine.create_task_exec_exception(
                    task, script, RuntimeError("child failure")
                )
        return execute_script(script_engine, task, script, external_context)

    monkeypatch.setattr(PythonScriptEngine, "execute", fail_first_child_script)
    with pytest.raises(Exception, match="child failure"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                call_activity_resolver=lambda _context: api.CallActivityDefinition(
                    "child_process", child_xml
                ),
            ),
        )

    session.expire_all()
    instance = api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=tenant.id)
    )[0]
    workflow = _restore_workflow(instance.workflow_state_json)
    from SpiffWorkflow.util.task import TaskState

    from m8flow_core.services.compensation_runtime import runtime_tasks

    [failed_task] = runtime_tasks(workflow, state=TaskState.ERROR)
    availability_query = api.GetTaskRetryAvailabilityQuery(
        tenant_id=tenant.id,
        process_instance_id=instance.id,
        task_run_id=str(failed_task.id),
        user_id=user.id,
    )
    availability = api.execute_query(session, availability_query)
    assert availability.available is True
    assert availability.attempt_limit == 2
    assert availability.attempts_remaining == 2

    retried = api.execute_command(
        session,
        api.RetryFailedTaskCommand(
            tenant_id=tenant.id,
            process_instance_id=instance.id,
            task_run_id=str(failed_task.id),
            user_id=user.id,
        ),
    )
    assert retried.status == api.ProcessInstanceStatus.complete
    assert script_calls == 2
    availability = api.execute_query(session, availability_query)
    assert availability.available is False
    assert availability.reason == api.TaskRetryUnavailableReason.process_not_in_error
    assert availability.attempt_limit == 2
    assert availability.attempts_used == 1
    assert availability.attempts_remaining == 1
    assert [attempt.outcome for attempt in availability.attempts] == ["succeeded"]


def test_call_activity_loads_child_after_selecting_implicit_root() -> None:
    workflow = _build_workflow(
        bpmn_xml=PARENT_BPMN,
        dmn_xml=None,
        bpmn_process_id=None,
        call_activity_resolver=lambda _: api.CallActivityDefinition(
            "child_process", CHILD_BPMN
        ),
        call_activity_context=api.CallActivityContext("call-tenant", "", None, None),
    )

    assert workflow.spec.name == "parent_process"
    assert set(workflow.subprocess_specs) == {"child_process"}


def test_call_activity_preserves_spiff_pre_and_post_scripts() -> None:
    bpmn_xml = PARENT_BPMN.replace(
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
    ).replace(
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process" />',
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process"><bpmn:extensionElements>'
        '<spiffworkflow:preScript>pre_value = "before"</spiffworkflow:preScript>'
        '<spiffworkflow:postScript>post_value = "after"</spiffworkflow:postScript>'
        "</bpmn:extensionElements></bpmn:callActivity>",
    )
    workflow = _build_workflow(
        bpmn_xml=bpmn_xml,
        dmn_xml=None,
        bpmn_process_id="parent_process",
        call_activity_resolver=lambda _context: api.CallActivityDefinition(
            "child_process", CHILD_BPMN
        ),
        call_activity_context=api.CallActivityContext(
            "call-tenant", "child_process", None, None
        ),
    )

    call_activity = workflow.spec.task_specs["call_child"]
    assert call_activity.prescript == 'pre_value = "before"'
    assert call_activity.postscript == 'post_value = "after"'


def test_call_activity_scripts_execute_and_keep_implicit_data_flow(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    bpmn_xml = PARENT_BPMN.replace(
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"',
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:spiffworkflow="http://spiffworkflow.org/bpmn/schema/1.0/core"',
    ).replace(
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process" />',
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process"><bpmn:extensionElements>'
        '<spiffworkflow:preScript>pre_value = "before"</spiffworkflow:preScript>'
        '<spiffworkflow:postScript>post_value = pre_value + "_after"'
        "</spiffworkflow:postScript></bpmn:extensionElements></bpmn:callActivity>",
    )

    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={"child_patient_name": "Ada"},
        bpmn_xml=bpmn_xml,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["pre_value"] == "before"
    assert data["post_value"] == "before_after"
    assert data["child_patient_id"] == "Ada_id"


@pytest.mark.parametrize(
    ("is_sequential", "expected_loop_type"),
    [
        ("true", RuntimeSequentialMultiInstanceTask),
        ("false", RuntimeParallelMultiInstanceTask),
    ],
)
def test_call_activity_multi_instance_specs_are_serializable(
    is_sequential: str,
    expected_loop_type: type[RuntimeSequentialMultiInstanceTask]
    | type[RuntimeParallelMultiInstanceTask],
) -> None:
    bpmn_xml = PARENT_BPMN.replace(
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process" />',
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process"><bpmn:multiInstanceLoopCharacteristics '
        f'isSequential="{is_sequential}"><bpmn:loopCardinality>2'
        "</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>"
        "</bpmn:callActivity>",
    )
    workflow = _build_workflow(
        bpmn_xml=bpmn_xml,
        dmn_xml=None,
        bpmn_process_id="parent_process",
        call_activity_resolver=lambda _context: api.CallActivityDefinition(
            "child_process", CALL_ACTIVITY_LOOP_CHILD_BPMN
        ),
        call_activity_context=api.CallActivityContext(
            "call-tenant", "child_process", None, None
        ),
    )

    serialized = _WORKFLOW_SERIALIZER.serialize_json(workflow)
    restored = _restore_workflow(serialized)

    loop_spec = restored.spec.task_specs["call_child"]
    assert isinstance(loop_spec, expected_loop_type)
    assert _WORKFLOW_SERIALIZER.serialize_json(restored)

    restored.run_all(halt_on_manual=True)
    assert restored.completed
    assert restored.data["iteration_result"] in {0, 1}
    [loop_task] = [
        task for task in restored.get_tasks() if task.task_spec.name == "call_child"
    ]
    assert len(loop_task.internal_data["merged"]) == 2

    completed_snapshot = _WORKFLOW_SERIALIZER.serialize_json(restored)
    completed_restored = _restore_workflow(completed_snapshot)
    assert completed_restored.completed
    assert (
        completed_restored.data["iteration_result"] == restored.data["iteration_result"]
    )


@pytest.mark.parametrize(
    ("is_sequential", "expected_loop_type"),
    [
        ("true", RuntimeSequentialMultiInstanceTask),
        ("false", RuntimeParallelMultiInstanceTask),
    ],
)
def test_call_activity_collection_loop_input_survives_reload_and_executes(
    is_sequential: str,
    expected_loop_type: type[RuntimeSequentialMultiInstanceTask]
    | type[RuntimeParallelMultiInstanceTask],
) -> None:
    bpmn_xml = PARENT_BPMN.replace(
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process" />',
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process"><bpmn:multiInstanceLoopCharacteristics '
        f'isSequential="{is_sequential}"><bpmn:loopDataInputRef>items'
        '</bpmn:loopDataInputRef><bpmn:inputDataItem id="loop_item" '
        'name="item"/></bpmn:multiInstanceLoopCharacteristics>'
        "</bpmn:callActivity>",
    )
    bpmn_xml = bpmn_xml.replace(
        '<bpmn:callActivity id="call_child" name="Call child" ',
        '<bpmn:scriptTask id="prepare_items">'
        '<bpmn:script>items = ["first", "second"]</bpmn:script>'
        '</bpmn:scriptTask><bpmn:callActivity id="call_child" name="Call child" ',
        1,
    ).replace(
        '<bpmn:sequenceFlow id="parent_flow_1" sourceRef="parent_start" '
        'targetRef="call_child" />',
        '<bpmn:sequenceFlow id="parent_flow_1" sourceRef="parent_start" '
        'targetRef="prepare_items" />'
        '<bpmn:sequenceFlow id="prepare_call" sourceRef="prepare_items" '
        'targetRef="call_child" />',
        1,
    )
    workflow = _build_workflow(
        bpmn_xml=bpmn_xml,
        dmn_xml=None,
        bpmn_process_id="parent_process",
        call_activity_resolver=lambda _context: api.CallActivityDefinition(
            "child_process", CALL_ACTIVITY_COLLECTION_CHILD_BPMN
        ),
        call_activity_context=api.CallActivityContext(
            "call-tenant", "child_process", None, None
        ),
    )

    restored = _restore_workflow(_WORKFLOW_SERIALIZER.serialize_json(workflow))
    assert isinstance(restored.spec.task_specs["call_child"], expected_loop_type)
    restored.run_all(halt_on_manual=True)

    assert restored.completed
    assert restored.data["seen_item"] in {"first", "second"}
    [loop_task] = [
        task for task in restored.get_tasks() if task.task_spec.name == "call_child"
    ]
    assert len(loop_task.internal_data["merged"]) == 2


def test_child_task_id_does_not_overwrite_parent_task_definition(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    child_xml = CHILD_BPMN.replace("child_wait", "call_child")
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition("child_process", child_xml),
    )

    definitions = session.scalars(
        select(TaskDefinitionModel).where(
            TaskDefinitionModel.m8f_tenant_id == tenant.id,
            TaskDefinitionModel.bpmn_process_definition_id
            == instance.bpmn_process_definition_id,
            TaskDefinitionModel.bpmn_identifier.in_(
                ["call_child", "child_process::call_child"]
            ),
        )
    ).all()
    actual_names = {
        definition.bpmn_identifier: definition.bpmn_name for definition in definitions
    }
    assert actual_names == {
        "call_child": "Call child",
        "child_process::call_child": "Child approval",
    }
    [work_item] = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    assert work_item.task_name == "call_child"
    assert work_item.task_title == "Child approval"


def test_call_activity_passes_inputs_and_returns_child_outputs(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition("child_process", MAPPED_CHILD_BPMN),
        submission_metadata={"child_input": "hello"},
    )
    assert instance.status == api.ProcessInstanceStatus.complete
    serialized = json.loads(instance.workflow_state_json)
    assert "hello mapped" in json.dumps(serialized)
    assert serialized["data"]["child_output"] == "hello mapped"


def test_call_activity_explicit_mappings_rename_and_isolate_both_directions(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={
            "customerName": "Ada",
            "unrelatedParent": "parent only",
            "unrelatedChild": "keep parent value",
        },
        bpmn_xml=MAPPED_PARENT_BPMN,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["customerId"] == "Ada_id"
    assert data["unrelatedParent"] == "parent only"
    assert data["unrelatedChild"] == "keep parent value"
    assert "child_patient_name" not in data
    assert "child_patient_id" not in data


def test_call_activity_maps_parent_process_io_items(session: Session) -> None:
    tenant, user = _seed(session)
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={"parent_input": "Ada"},
        bpmn_xml=_parent_with_process_io_bpmn(),
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["parent_output"] == "Ada_id"


@pytest.mark.parametrize(
    ("invalid_endpoint", "message"),
    [
        (
            "<bpmn:sourceRef>parent_output</bpmn:sourceRef>",
            "dataOutput.*dataInputAssociation source",
        ),
        (
            "<bpmn:targetRef>parent_input</bpmn:targetRef>",
            "dataInput.*dataOutputAssociation target",
        ),
    ],
)
def test_call_activity_rejects_parent_process_io_in_wrong_direction(
    invalid_endpoint: str, message: str
) -> None:
    parent_xml = _parent_with_process_io_bpmn()
    if "sourceRef" in invalid_endpoint:
        parent_xml = parent_xml.replace(
            "<bpmn:sourceRef>parent_input</bpmn:sourceRef>", invalid_endpoint
        )
    else:
        parent_xml = parent_xml.replace(
            "<bpmn:targetRef>parent_output</bpmn:targetRef>", invalid_endpoint
        )

    with pytest.raises(CallActivityResolutionError, match=message):
        _build_workflow(
            bpmn_xml=parent_xml,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


@pytest.mark.parametrize(
    ("missing_set_ref", "message"),
    [
        (
            "<bpmn:dataInputRefs>parent_input</bpmn:dataInputRefs>",
            "parent process dataInput.*not in an inputSet",
        ),
        (
            "<bpmn:dataOutputRefs>parent_output</bpmn:dataOutputRefs>",
            "parent process dataOutput.*not in an outputSet",
        ),
    ],
)
def test_call_activity_rejects_parent_process_io_not_in_set(
    missing_set_ref: str, message: str
) -> None:
    parent_xml = _parent_with_process_io_bpmn().replace(missing_set_ref, "")

    with pytest.raises(CallActivityResolutionError, match=message):
        _build_workflow(
            bpmn_xml=parent_xml,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_in_subprocess_maps_enclosing_data_object() -> None:
    document = etree.fromstring(
        b"""<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="parent">
            <bpmn:dataObject id="outer_object" />
            <bpmn:dataObjectReference id="outer_object_ref"
                dataObjectRef="outer_object" />
            <bpmn:subProcess id="nested_scope">
              <bpmn:callActivity id="nested_call" calledElement="child">
                <bpmn:ioSpecification>
                  <bpmn:dataInput id="call_input" name="customerName" />
                  <bpmn:dataOutput id="call_output" name="customerId" />
                  <bpmn:inputSet id="call_inputs">
                    <bpmn:dataInputRefs>call_input</bpmn:dataInputRefs>
                  </bpmn:inputSet>
                  <bpmn:outputSet id="call_outputs">
                    <bpmn:dataOutputRefs>call_output</bpmn:dataOutputRefs>
                  </bpmn:outputSet>
                </bpmn:ioSpecification>
                <bpmn:dataInputAssociation>
                  <bpmn:sourceRef>outer_object_ref</bpmn:sourceRef>
                  <bpmn:targetRef>call_input</bpmn:targetRef>
                </bpmn:dataInputAssociation>
                <bpmn:dataOutputAssociation>
                  <bpmn:sourceRef>call_output</bpmn:sourceRef>
                  <bpmn:targetRef>outer_object_ref</bpmn:targetRef>
                </bpmn:dataOutputAssociation>
              </bpmn:callActivity>
            </bpmn:subProcess>
          </bpmn:process>
          <bpmn:process id="child">
            <bpmn:ioSpecification>
              <bpmn:dataInput id="child_input" name="customerName" />
              <bpmn:dataOutput id="child_output" name="customerId" />
              <bpmn:inputSet id="child_inputs">
                <bpmn:dataInputRefs>child_input</bpmn:dataInputRefs>
              </bpmn:inputSet>
              <bpmn:outputSet id="child_outputs">
                <bpmn:dataOutputRefs>child_output</bpmn:dataOutputRefs>
              </bpmn:outputSet>
            </bpmn:ioSpecification>
          </bpmn:process>
        </bpmn:definitions>"""
    )
    process = document.find("{*}process[@id='parent']")
    child_process = document.find("{*}process[@id='child']")
    assert process is not None and child_process is not None
    nested_scope = process.find("{*}subProcess")
    assert nested_scope is not None
    call = nested_scope.find("{*}callActivity")
    assert call is not None

    inputs, outputs = _parse_call_mappings(call, nested_scope, child_process)

    assert inputs == [
        {
            "source": "outer_object",
            "source_kind": "data_object",
            "call_input": "call_input",
            "child_input": "child_input",
        }
    ]
    assert outputs == [
        {
            "child_output": "child_output",
            "call_output": "call_output",
            "target": "outer_object",
            "target_kind": "data_object",
        }
    ]


def test_call_activity_explicit_input_keeps_legacy_implicit_output(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_without_output = MAPPED_PARENT_BPMN.replace(MAPPED_OUTPUT_ASSOCIATION, "")
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={"customerName": "Ada", "unrelatedParent": "parent"},
        bpmn_xml=parent_without_output,
    )

    data = json.loads(instance.workflow_state_json)["data"]
    assert data["child_patient_id"] == "Ada_id"
    assert "customerId" not in data
    assert "unrelatedChild" not in data


def test_call_activity_explicit_output_keeps_legacy_implicit_input(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_without_input = MAPPED_PARENT_BPMN.replace(MAPPED_INPUT_ASSOCIATION, "")
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={
            "child_patient_name": "Grace",
            "unrelatedParent": "parent",
        },
        bpmn_xml=parent_without_input,
    )

    data = json.loads(instance.workflow_state_json)["data"]
    assert data["customerId"] == "Grace_id"
    assert "child_patient_id" not in data
    assert "unrelatedChild" not in data


def test_call_activity_mapping_survives_child_wait_and_parent_reload(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_WAITING_CHILD_BPMN
        ),
        submission_metadata={"customerName": "Katherine"},
        bpmn_xml=MAPPED_PARENT_BPMN,
    )
    assert instance.status == api.ProcessInstanceStatus.user_input_required
    [task] = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )

    refreshed = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=instance.id,
        ),
    )
    assert refreshed.status == api.ProcessInstanceStatus.complete
    data = json.loads(refreshed.workflow_state_json)["data"]
    assert data["customerId"] == "Katherine_approved"
    assert "child_patient_name" not in data
    assert "child_patient_id" not in data


def test_call_activity_fanout_mapping_survives_child_wait_and_parent_reload(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_fanout = MAPPED_PARENT_BPMN.replace(
        '    <bpmn:property id="customerId" name="customerId" />',
        '    <bpmn:property id="customerId" name="customerId" />'
        + "`n"
        + '    <bpmn:property id="auditId" name="auditId" />',
    ).replace(
        MAPPED_OUTPUT_ASSOCIATION,
        MAPPED_OUTPUT_ASSOCIATION
        + "      <bpmn:dataOutputAssociation>"
        + "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
        + "<bpmn:targetRef>auditId</bpmn:targetRef>"
        + "</bpmn:dataOutputAssociation>`n",
    )
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_WAITING_CHILD_BPMN
        ),
        submission_metadata={"customerName": "Katherine"},
        bpmn_xml=parent_with_fanout,
    )
    assert instance.status == api.ProcessInstanceStatus.user_input_required

    # Reload the parent from persisted workflow state before completing the child.
    reloaded = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=instance.id,
        ),
    )
    [task] = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )

    refreshed = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=reloaded.id,
        ),
    )
    assert refreshed.status == api.ProcessInstanceStatus.complete
    data = json.loads(refreshed.workflow_state_json)["data"]
    assert data["customerId"] == "Katherine_approved"
    assert data["auditId"] == "Katherine_approved"
    assert "child_patient_name" not in data
    assert "child_patient_id" not in data


def test_nested_call_maps_data_object_across_child_wait_and_parent_reload(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_nested_call = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="parent_process" isExecutable="true">
    <bpmn:dataObject id="customer_data" />
    <bpmn:dataObjectReference id="customer_data_ref" dataObjectRef="customer_data" />
    <bpmn:startEvent id="parent_start" />
    <bpmn:userTask id="seed_customer_data" name="Seed customer data" />
    <bpmn:subProcess id="nested_scope">
      <bpmn:startEvent id="nested_start" />
      <bpmn:callActivity id="nested_call" calledElement="child_process">
        <bpmn:ioSpecification>
          <bpmn:dataInput id="call_patient_name" name="patientName" />
          <bpmn:dataOutput id="call_patient_id" name="patientId" />
          <bpmn:inputSet id="call_inputs">
            <bpmn:dataInputRefs>call_patient_name</bpmn:dataInputRefs>
          </bpmn:inputSet>
          <bpmn:outputSet id="call_outputs">
            <bpmn:dataOutputRefs>call_patient_id</bpmn:dataOutputRefs>
          </bpmn:outputSet>
        </bpmn:ioSpecification>
        <bpmn:dataInputAssociation>
          <bpmn:sourceRef>customer_data_ref</bpmn:sourceRef>
          <bpmn:targetRef>call_patient_name</bpmn:targetRef>
        </bpmn:dataInputAssociation>
        <bpmn:dataOutputAssociation>
          <bpmn:sourceRef>call_patient_id</bpmn:sourceRef>
          <bpmn:targetRef>customer_data_ref</bpmn:targetRef>
        </bpmn:dataOutputAssociation>
      </bpmn:callActivity>
      <bpmn:endEvent id="nested_end" />
      <bpmn:sequenceFlow id="nested_flow_1"
          sourceRef="nested_start" targetRef="nested_call" />
      <bpmn:sequenceFlow id="nested_flow_2"
          sourceRef="nested_call" targetRef="nested_end" />
    </bpmn:subProcess>
    <bpmn:endEvent id="parent_end" />
    <bpmn:sequenceFlow id="parent_flow_1"
        sourceRef="parent_start" targetRef="seed_customer_data" />
    <bpmn:sequenceFlow id="parent_flow_1b"
        sourceRef="seed_customer_data" targetRef="nested_scope" />
    <bpmn:sequenceFlow id="parent_flow_2"
        sourceRef="nested_scope" targetRef="parent_end" />
  </bpmn:process>
</bpmn:definitions>"""
    waiting_child = MAPPED_WAITING_CHILD_BPMN.replace(
        'child_patient_name + "_approved"',
        'str(child_patient_name) + "_approved"',
    )
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition("child_process", waiting_child),
        bpmn_xml=parent_with_nested_call,
    )
    assert instance.status == api.ProcessInstanceStatus.user_input_required

    # Seed a non-null data-object value in the persisted parent snapshot before
    # completing the pre-call task. The nested call then reads it after reload.
    saved_state = json.loads(instance.workflow_state_json)
    saved_state["data"]["data_objects"]["customer_data"] = "Ada"
    stored = JsonDataModel.get_for_tenant(
        session,
        tenant.id,
        instance.bpmn_process.json_data_hash,
    )
    assert stored is not None
    payload = dict(stored.data)
    payload[WORKFLOW_STATE_JSON_DATA_KEY] = json.dumps(saved_state)
    instance.bpmn_process.json_data_hash = JsonDataModel.create_or_update_from_payload(
        session, tenant.id, payload
    )
    session.flush()

    [task] = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )

    # Completing the parent task starts the nested call, which then waits in
    # the child process. Complete that child task to test the return mapping.
    assert instance.status == api.ProcessInstanceStatus.user_input_required
    [task] = api.execute_query(
        session,
        api.GetPendingTasksQuery(tenant_id=tenant.id, user_id=user.id),
    )
    api.execute_command(
        session,
        api.ClaimTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )
    api.execute_command(
        session,
        api.CompleteTaskCommand(
            tenant_id=tenant.id,
            work_item_id=task.id,
            user_id=user.id,
        ),
    )

    refreshed = api.execute_query(
        session,
        api.GetProcessInstanceQuery(
            tenant_id=tenant.id,
            process_instance_id=instance.id,
        ),
    )
    assert refreshed.status == api.ProcessInstanceStatus.complete
    serialized = json.loads(refreshed.workflow_state_json)
    assert serialized["data"]["data_objects"]["customer_data"] == "Ada_approved"


def test_call_activity_error_propagation_does_not_apply_child_outputs(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_error_boundary = MAPPED_PARENT_BPMN.replace(
        "  <bpmn:process id=",
        '  <bpmn:error id="call_failure" errorCode="BOOM" />\n  <bpmn:process id=',
        1,
    ).replace(
        '    <bpmn:endEvent id="parent_end" />',
        (
            '    <bpmn:boundaryEvent id="call_error" '
            'attachedToRef="call_child" cancelActivity="true">\n'
            '      <bpmn:errorEventDefinition errorRef="call_failure" />\n'
            "    </bpmn:boundaryEvent>\n"
            '    <bpmn:endEvent id="parent_end" />\n'
            '    <bpmn:sequenceFlow id="parent_error_flow" '
            'sourceRef="call_error" targetRef="parent_end" />'
        ),
        1,
    )
    failing_child = MAPPED_SCRIPT_CHILD_BPMN.replace(
        'child_patient_id = child_patient_name + "_id"; unrelatedChild = "private"',
        'child_patient_id = "must not escape"; raise BpmnError("BOOM")',
    )
    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition("child_process", failing_child),
        submission_metadata={"customerName": "Ada", "customerId": "existing"},
        bpmn_xml=parent_with_error_boundary,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["customerId"] == "existing"


@pytest.mark.parametrize(
    ("parent_xml", "message"),
    [
        (
            MAPPED_PARENT_BPMN.replace(
                '    <bpmn:property id="customerName" name="customerName" />\n',
                "",
            ),
            "unknown parent data item",
        ),
        (
            MAPPED_PARENT_BPMN.replace(
                "<bpmn:targetRef>call_patient_name</bpmn:targetRef>",
                "<bpmn:targetRef>missing_input</bpmn:targetRef>",
            ),
            "unknown call-activity item",
        ),
        (
            MAPPED_PARENT_BPMN.replace(
                "<bpmn:dataInputRefs>call_patient_name</bpmn:dataInputRefs>",
                "<bpmn:dataInputRefs>missing_input</bpmn:dataInputRefs>",
            ),
            "inputSet references unknown item",
        ),
        (
            MAPPED_PARENT_BPMN.replace(
                "<bpmn:dataInputAssociation><bpmn:sourceRef>customerName</bpmn:sourceRef><bpmn:targetRef>call_patient_name</bpmn:targetRef></bpmn:dataInputAssociation>",
                "<bpmn:dataInputAssociation><bpmn:sourceRef>customerName</bpmn:sourceRef><bpmn:targetRef>call_patient_name</bpmn:targetRef><bpmn:assignment><bpmn:from>customerName</bpmn:from><bpmn:to>patientName</bpmn:to></bpmn:assignment></bpmn:dataInputAssociation>",
            ),
            "unsupported assignment or transformation",
        ),
    ],
)
def test_call_activity_invalid_associations_fail_clearly(
    session: Session, parent_xml: str, message: str
) -> None:
    tenant, user = _seed(session)
    with pytest.raises(CallActivityResolutionError, match=message):
        _start(
            session,
            tenant,
            user,
            lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            submission_metadata={"customerName": "Ada"},
            bpmn_xml=parent_xml,
        )


def test_call_activity_fans_out_child_output_to_distinct_parent_targets(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_fanout = MAPPED_PARENT_BPMN.replace(
        '    <bpmn:property id="customerId" name="customerId" />',
        '    <bpmn:property id="customerId" name="customerId" />\n'
        '    <bpmn:property id="auditId" name="auditId" />',
    ).replace(
        MAPPED_OUTPUT_ASSOCIATION,
        MAPPED_OUTPUT_ASSOCIATION + "      <bpmn:dataOutputAssociation>"
        "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
        "<bpmn:targetRef>auditId</bpmn:targetRef>"
        "</bpmn:dataOutputAssociation>\n",
    )

    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={
            "customerName": "Ada",
            "unrelatedChild": "parent value",
        },
        bpmn_xml=parent_with_fanout,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["customerId"] == "Ada_id"
    assert data["auditId"] == "Ada_id"
    assert data["unrelatedChild"] == "parent value"


def test_call_activity_fans_out_to_a_parent_data_object_reference(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_fanout = MAPPED_PARENT_BPMN.replace(
        '    <bpmn:property id="customerId" name="customerId" />',
        '    <bpmn:property id="customerId" name="customerId" />\n'
        '    <bpmn:dataObject id="audit_data" />\n'
        '    <bpmn:dataObjectReference id="audit_data_ref" '
        'dataObjectRef="audit_data" />',
    ).replace(
        MAPPED_OUTPUT_ASSOCIATION,
        MAPPED_OUTPUT_ASSOCIATION + "      <bpmn:dataOutputAssociation>"
        "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
        "<bpmn:targetRef>audit_data_ref</bpmn:targetRef>"
        "</bpmn:dataOutputAssociation>\n",
    )

    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={"customerName": "Ada"},
        bpmn_xml=parent_with_fanout,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["customerId"] == "Ada_id"
    assert data["data_objects"]["audit_data"] == "Ada_id"


def test_call_activity_fans_out_to_multiple_parent_process_outputs(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    parent_with_fanout = (
        _parent_with_process_io_bpmn()
        .replace(
            '<bpmn:dataOutput id="parent_output" name="customerId" />',
            '<bpmn:dataOutput id="parent_output" name="customerId" />\n'
            '<bpmn:dataOutput id="audit_output" name="auditId" />',
        )
        .replace(
            "<bpmn:dataOutputRefs>parent_output</bpmn:dataOutputRefs>",
            "<bpmn:dataOutputRefs>parent_output</bpmn:dataOutputRefs>\n"
            "<bpmn:dataOutputRefs>audit_output</bpmn:dataOutputRefs>",
        )
        .replace(
            MAPPED_OUTPUT_ASSOCIATION.replace(
                "<bpmn:targetRef>customerId</bpmn:targetRef>",
                "<bpmn:targetRef>parent_output</bpmn:targetRef>",
            ),
            MAPPED_OUTPUT_ASSOCIATION.replace(
                "<bpmn:targetRef>customerId</bpmn:targetRef>",
                "<bpmn:targetRef>parent_output</bpmn:targetRef>",
            )
            + "      <bpmn:dataOutputAssociation>"
            "<bpmn:sourceRef>call_patient_id</bpmn:sourceRef>"
            "<bpmn:targetRef>audit_output</bpmn:targetRef>"
            "</bpmn:dataOutputAssociation>\n",
        )
    )

    _, instance = _start(
        session,
        tenant,
        user,
        lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        submission_metadata={"parent_input": "Ada"},
        bpmn_xml=parent_with_fanout,
    )

    assert instance.status == api.ProcessInstanceStatus.complete
    data = json.loads(instance.workflow_state_json)["data"]
    assert data["parent_output"] == "Ada_id"
    assert data["audit_output"] == "Ada_id"


def test_call_activity_rejects_multiple_outputs_to_same_parent_target() -> None:
    parent_with_duplicate_target = (
        MAPPED_PARENT_BPMN.replace(
            '<bpmn:dataOutput id="call_patient_id" name="patientId" />',
            '<bpmn:dataOutput id="call_patient_id" name="patientId" />\n'
            '<bpmn:dataOutput id="call_second_patient_id" '
            'name="secondPatientId" />',
        )
        .replace(
            "<bpmn:dataOutputRefs>call_patient_id</bpmn:dataOutputRefs>",
            "<bpmn:dataOutputRefs>call_patient_id</bpmn:dataOutputRefs>\n"
            "<bpmn:dataOutputRefs>call_second_patient_id</bpmn:dataOutputRefs>",
        )
        .replace(
            MAPPED_OUTPUT_ASSOCIATION,
            MAPPED_OUTPUT_ASSOCIATION + "      <bpmn:dataOutputAssociation>"
            "<bpmn:sourceRef>call_second_patient_id</bpmn:sourceRef>"
            "<bpmn:targetRef>customerId</bpmn:targetRef>"
            "</bpmn:dataOutputAssociation>\n",
        )
    )
    child_with_second_output = (
        MAPPED_SCRIPT_CHILD_BPMN.replace(
            '<bpmn:dataOutput id="child_patient_id" name="patientId" />',
            '<bpmn:dataOutput id="child_patient_id" name="patientId" />\n'
            '<bpmn:dataOutput id="child_second_patient_id" '
            'name="secondPatientId" />',
        )
        .replace(
            "<bpmn:dataOutputRefs>child_patient_id</bpmn:dataOutputRefs>",
            "<bpmn:dataOutputRefs>child_patient_id</bpmn:dataOutputRefs>\n"
            "<bpmn:dataOutputRefs>child_second_patient_id</bpmn:dataOutputRefs>",
        )
        .replace(
            'unrelatedChild = "private"',
            'child_second_patient_id = "second value"; unrelatedChild = "private"',
        )
    )

    with pytest.raises(
        CallActivityResolutionError, match="parent data target more than once"
    ):
        _build_workflow(
            bpmn_xml=parent_with_duplicate_target,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", child_with_second_output
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_rejects_invalid_called_process_io_set_reference() -> None:
    child_with_bad_set = MAPPED_SCRIPT_CHILD_BPMN.replace(
        "<bpmn:dataInputRefs>child_patient_name</bpmn:dataInputRefs>",
        "<bpmn:dataInputRefs>missing_child_input</bpmn:dataInputRefs>",
    )
    with pytest.raises(CallActivityResolutionError, match="Called process.*unknown"):
        _build_workflow(
            bpmn_xml=MAPPED_PARENT_BPMN,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", child_with_bad_set
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


@pytest.mark.parametrize(
    ("set_marker", "link", "message"),
    [
        (
            "</bpmn:inputSet>",
            "<bpmn:outputSetRefs>missing_output_set</bpmn:outputSetRefs>",
            "unknown outputSet",
        ),
        (
            "</bpmn:outputSet>",
            "<bpmn:inputSetRefs>missing_input_set</bpmn:inputSetRefs>",
            "unknown inputSet",
        ),
    ],
)
def test_call_activity_rejects_dangling_io_set_relationship(
    set_marker: str, link: str, message: str
) -> None:
    parent_with_dangling_set = MAPPED_PARENT_BPMN.replace(
        set_marker, link + set_marker, 1
    )
    with pytest.raises(CallActivityResolutionError, match=message):
        _build_workflow(
            bpmn_xml=parent_with_dangling_set,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_rejects_reference_to_synthetic_set_id() -> None:
    parent_with_synthetic_set_link = (
        MAPPED_PARENT_BPMN.replace('id="call_inputs"', "")
        .replace('id="call_outputs"', "")
        .replace(
            "</bpmn:inputSet>",
            "<bpmn:outputSetRefs>outputSet:0</bpmn:outputSetRefs></bpmn:inputSet>",
            1,
        )
    )

    with pytest.raises(CallActivityResolutionError, match="unknown outputSet"):
        _build_workflow(
            bpmn_xml=parent_with_synthetic_set_link,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


@pytest.mark.parametrize("direction", ["input", "output"])
def test_call_activity_rejects_alternative_call_io_sets(direction: str) -> None:
    parent_xml = MAPPED_PARENT_BPMN
    if direction == "input":
        parent_xml = parent_xml.replace(
            '<bpmn:inputSet id="call_inputs">',
            '<bpmn:inputSet id="call_inputs_alternative">'
            "<bpmn:dataInputRefs>call_patient_name</bpmn:dataInputRefs>"
            "</bpmn:inputSet>\n"
            '<bpmn:inputSet id="call_inputs">',
        )
    else:
        parent_xml = parent_xml.replace(
            '<bpmn:outputSet id="call_outputs">',
            '<bpmn:outputSet id="call_outputs_alternative">'
            "<bpmn:dataOutputRefs>call_patient_id</bpmn:dataOutputRefs>"
            "</bpmn:outputSet>\n"
            '<bpmn:outputSet id="call_outputs">',
        )

    with pytest.raises(
        CallActivityResolutionError,
        match=f"multiple {direction}Sets.*alternative .* sets is unsupported",
    ):
        _build_workflow(
            bpmn_xml=parent_xml,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


@pytest.mark.parametrize("direction", ["input", "output"])
def test_call_activity_rejects_alternative_called_process_io_sets(
    direction: str,
) -> None:
    child_xml = MAPPED_SCRIPT_CHILD_BPMN
    if direction == "input":
        child_xml = child_xml.replace(
            '<bpmn:inputSet id="child_inputs">',
            '<bpmn:inputSet id="child_inputs_alternative">'
            "<bpmn:dataInputRefs>child_patient_name</bpmn:dataInputRefs>"
            "</bpmn:inputSet>\n"
            '<bpmn:inputSet id="child_inputs">',
        )
    else:
        child_xml = child_xml.replace(
            '<bpmn:outputSet id="child_outputs">',
            '<bpmn:outputSet id="child_outputs_alternative">'
            "<bpmn:dataOutputRefs>child_patient_id</bpmn:dataOutputRefs>"
            "</bpmn:outputSet>\n"
            '<bpmn:outputSet id="child_outputs">',
        )

    with pytest.raises(
        CallActivityResolutionError,
        match=f"multiple {direction}Set.*alternative I/O sets is unsupported",
    ):
        _build_workflow(
            bpmn_xml=MAPPED_PARENT_BPMN,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", child_xml
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


@pytest.mark.parametrize(
    ("set_marker", "link", "message"),
    [
        (
            "</bpmn:inputSet>",
            "<bpmn:outputSetRefs>missing_child_output_set</bpmn:outputSetRefs>",
            "unknown outputSet",
        ),
        (
            "</bpmn:outputSet>",
            "<bpmn:inputSetRefs>missing_child_input_set</bpmn:inputSetRefs>",
            "unknown inputSet",
        ),
    ],
)
def test_call_activity_rejects_dangling_called_process_io_set_relationship(
    set_marker: str, link: str, message: str
) -> None:
    child_with_dangling_set = MAPPED_SCRIPT_CHILD_BPMN.replace(
        set_marker, link + set_marker, 1
    )
    with pytest.raises(CallActivityResolutionError, match=message):
        _build_workflow(
            bpmn_xml=MAPPED_PARENT_BPMN,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", child_with_dangling_set
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_rejects_called_process_reference_to_synthetic_set_id() -> None:
    child_with_synthetic_set_link = (
        MAPPED_SCRIPT_CHILD_BPMN.replace('id="child_inputs"', "")
        .replace('id="child_outputs"', "")
        .replace(
            "</bpmn:outputSet>",
            "<bpmn:inputSetRefs>inputSet:0</bpmn:inputSetRefs></bpmn:outputSet>",
            1,
        )
    )

    with pytest.raises(CallActivityResolutionError, match="unknown inputSet"):
        _build_workflow(
            bpmn_xml=MAPPED_PARENT_BPMN,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", child_with_synthetic_set_link
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_accepts_valid_io_set_relationships() -> None:
    parent_with_links = MAPPED_PARENT_BPMN.replace(
        "</bpmn:inputSet>",
        "<bpmn:outputSetRefs>call_outputs</bpmn:outputSetRefs></bpmn:inputSet>",
    ).replace(
        "</bpmn:outputSet>",
        "<bpmn:inputSetRefs>call_inputs</bpmn:inputSetRefs></bpmn:outputSet>",
    )
    child_with_links = MAPPED_SCRIPT_CHILD_BPMN.replace(
        "</bpmn:inputSet>",
        "<bpmn:outputSetRefs>child_outputs</bpmn:outputSetRefs></bpmn:inputSet>",
    ).replace(
        "</bpmn:outputSet>",
        "<bpmn:inputSetRefs>child_inputs</bpmn:inputSetRefs></bpmn:outputSet>",
    )

    workflow = _build_workflow(
        bpmn_xml=parent_with_links,
        dmn_xml=None,
        bpmn_process_id="parent_process",
        call_activity_resolver=lambda _context: api.CallActivityDefinition(
            "child_process", child_with_links
        ),
        call_activity_context=api.CallActivityContext("call-tenant", "", None, None),
    )

    assert workflow.spec.name == "parent_process"


def test_call_activity_rejects_conflicting_io_set_relationships() -> None:
    parent_with_conflicting_links = (
        MAPPED_PARENT_BPMN.replace(
            MAPPED_INPUT_ASSOCIATION,
            "",
        )
        .replace(
            "</bpmn:inputSet>",
            "<bpmn:outputSetRefs>call_outputs</bpmn:outputSetRefs>"
            "</bpmn:inputSet>\n"
            '<bpmn:inputSet id="call_inputs_other">'
            "<bpmn:dataInputRefs>call_patient_name</bpmn:dataInputRefs>"
            "</bpmn:inputSet>",
            1,
        )
        .replace(
            "</bpmn:outputSet>",
            "<bpmn:inputSetRefs>call_inputs_other</bpmn:inputSetRefs></bpmn:outputSet>",
            1,
        )
    )

    with pytest.raises(CallActivityResolutionError, match="conflicting I/O set links"):
        _build_workflow(
            bpmn_xml=parent_with_conflicting_links,
            dmn_xml=None,
            bpmn_process_id="parent_process",
            call_activity_resolver=lambda _context: api.CallActivityDefinition(
                "child_process", MAPPED_SCRIPT_CHILD_BPMN
            ),
            call_activity_context=api.CallActivityContext(
                "call-tenant", "", None, None
            ),
        )


def test_call_activity_accepts_one_sided_io_set_relationship() -> None:
    parent_with_one_sided_link = MAPPED_PARENT_BPMN.replace(
        "</bpmn:inputSet>",
        "<bpmn:outputSetRefs>call_outputs</bpmn:outputSetRefs></bpmn:inputSet>",
        1,
    )
    workflow = _build_workflow(
        bpmn_xml=parent_with_one_sided_link,
        dmn_xml=None,
        bpmn_process_id="parent_process",
        call_activity_resolver=lambda _context: api.CallActivityDefinition(
            "child_process", MAPPED_SCRIPT_CHILD_BPMN
        ),
        call_activity_context=api.CallActivityContext("call-tenant", "", None, None),
    )

    assert workflow.spec.name == "parent_process"


@pytest.mark.parametrize(
    ("resolver", "message"),
    [
        (lambda _context: None, "No child process definition"),
        (
            lambda _context: [
                api.CallActivityDefinition("child_process", CHILD_BPMN),
                api.CallActivityDefinition("child_process", CHILD_BPMN),
            ],
            "Ambiguous child process definition",
        ),
    ],
)
def test_call_activity_resolution_errors_are_actionable(
    session: Session, resolver, message: str
) -> None:
    tenant, user = _seed(session)
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="parent-model",
            user_id=user.id,
            source_bpmn_xml=PARENT_BPMN,
        ),
    )
    with pytest.raises(CallActivityResolutionError, match=message):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                call_activity_resolver=resolver,
            ),
        )


def test_call_activity_resolution_is_tenant_scoped_by_contract(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    observed: list[str] = []

    def resolver(context: api.CallActivityContext):
        observed.append(context.tenant_id)
        # A host lookup should filter by the supplied tenant. A definition found
        # in another tenant is represented as unresolved to this execution.
        return (
            None
            if context.tenant_id == tenant.id
            else api.CallActivityDefinition("child_process", CHILD_BPMN)
        )

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="parent-model",
            user_id=user.id,
            source_bpmn_xml=PARENT_BPMN,
        ),
    )
    with pytest.raises(
        CallActivityResolutionError, match="No child process definition"
    ):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                call_activity_resolver=resolver,
            ),
        )
    assert observed == [tenant.id]


def test_child_service_failure_propagates_to_parent(session: Session) -> None:
    tenant, user = _seed(session)
    connector = _FailingConnector()
    registry = api.ServiceTaskRegistry(connectors=(connector,))
    with api.service_task_registry_scope(registry):
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_identifier="failing-parent-model",
                user_id=user.id,
                source_bpmn_xml=PARENT_BPMN,
            ),
        )
        with pytest.raises(api.ServiceTaskExecutionError, match="demo/Fail"):
            api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant.id,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=user.id,
                    call_activity_resolver=lambda _context: api.CallActivityDefinition(
                        "child_process", FAILING_CHILD_BPMN
                    ),
                ),
            )


def test_parent_without_call_activity_still_completes(session: Session) -> None:
    tenant, user = _seed(session)
    plain_bpmn = PARENT_BPMN.replace(
        '<bpmn:callActivity id="call_child" name="Call child" '
        'calledElement="child_process" />',
        '<bpmn:scriptTask id="call_child" name="Ordinary task">'
        "<bpmn:script>pass</bpmn:script></bpmn:scriptTask>",
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="plain-model",
            user_id=user.id,
            source_bpmn_xml=plain_bpmn,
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
    assert instance.status == api.ProcessInstanceStatus.complete
