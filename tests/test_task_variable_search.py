# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

import pytest
from sqlalchemy import delete, select

from m8flow_core import api
from m8flow_core.api import task_variable_search as search
from m8flow_core.models.task_search_variable import TaskSearchVariableModel
from m8flow_core.models.work_item import WorkItemModel
from test_multi_instance_human_tasks import _flows, _Run


def test_script_values_and_local_variables_are_indexed_and_backfilled(session):
    body = (
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/>'
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="department" type="string"/>'
        "</bpmn:extensionElements>"
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>'
        "amount = 6500; department = 'Finance'; items = [1, 2]"
        "</bpmn:script></bpmn:scriptTask>"
        '<bpmn:userTask id="review"><bpmn:extensionElements>'
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" source="item" type="number"/>'
        "</bpmn:extensionElements>"
        "<bpmn:multiInstanceLoopCharacteristics>"
        "<bpmn:loopDataInputRef>items</bpmn:loopDataInputRef>"
        '<bpmn:inputDataItem id="item" name="item"/>'
        "</bpmn:multiInstanceLoopCharacteristics></bpmn:userTask>"
        '<bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    tasks = run.pending()
    assert len(tasks) == 2
    columns = [
        {"scope": "process", "name": "amount"},
        {"scope": "task", "name": "amount"},
    ]
    expected = {
        tasks[0].id: {"process": {"amount": 6500}, "task": {"amount": 1}},
        tasks[1].id: {"process": {"amount": 6500}, "task": {"amount": 2}},
    }
    assert (
        search.load_columns(
            session, tenant_id=run.tenant.id, tasks=tasks, columns=columns
        )
        == expected
    )
    predicates = [
        {"scope": "process", "name": "amount", "operator": "gt", "value": 5000},
        {"scope": "process", "name": "department", "operator": "like", "value": "Fin%"},
        {"scope": "task", "name": "amount", "operator": "eq", "value": 2},
    ]
    search.validate_fields(
        session, tenant_id=run.tenant.id, predicates=predicates, columns=columns
    )
    with pytest.raises(ValueError, match="incompatible"):
        search.validate_fields(
            session,
            tenant_id=run.tenant.id,
            predicates=[
                {**predicates[0], "value": "5000"},
            ],
            columns=[],
        )
    statement = select(WorkItemModel.id).where(
        WorkItemModel.m8f_tenant_id == run.tenant.id,
        WorkItemModel.completed.is_(False),
        *search.conditions(predicates),
    )
    assert list(session.scalars(statement)) == [tasks[1].id]
    session.execute(delete(TaskSearchVariableModel))
    assert (
        search.backfill_page(session, tenant_id=run.tenant.id, limit=1)
        == run.instance_id
    )
    session.flush()
    assert (
        search.backfill_page(session, tenant_id=run.tenant.id, after_id=run.instance_id)
        is None
    )
    assert (
        search.load_columns(
            session, tenant_id=run.tenant.id, tasks=tasks, columns=columns
        )
        == expected
    )
    run.complete(tasks[1], {})
    assert list(session.scalars(statement)) == []
    assert search.load_columns(
        session, tenant_id=run.tenant.id, tasks=tasks, columns=columns
    )[tasks[1].id] == {
        "process": {"amount": 6500},
        "task": {"amount": 2},
    }


def test_scalar_connector_result_is_searchable(session):
    class Connector:
        connector_key = "demo"

        def list_commands(self):
            return (
                api.ServiceTaskCommandDefinition(
                    connector_key=self.connector_key,
                    command_name="Price",
                ),
            )

        def execute(self, request):
            return api.ServiceTaskResult(payload=6500)

    body = (
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/></bpmn:extensionElements>'
        '<bpmn:startEvent id="start"/>'
        '<bpmn:serviceTask id="lookup"><bpmn:extensionElements>'
        '<serviceTaskOperator xmlns="http://spiffworkflow.org/bpmn/schema/1.0/core" '
        'id="demo/Price" resultVariable="amount"><parameters/></serviceTaskOperator>'
        "</bpmn:extensionElements></bpmn:serviceTask>"
        '<bpmn:userTask id="review"/><bpmn:endEvent id="end"/>'
        + _flows(("start", "lookup"), ("lookup", "review"), ("review", "end"))
    )
    registry = api.ServiceTaskRegistry(connectors=(Connector(),))
    with api.service_task_registry_scope(registry):
        run = _Run(session, body)
    tasks = run.pending()
    assert len(tasks) == 1
    assert search.load_columns(
        session,
        tenant_id=run.tenant.id,
        tasks=tasks,
        columns=[{"scope": "process", "name": "amount"}],
    ) == {tasks[0].id: {"process": {"amount": 6500}}}


def test_existing_definition_can_be_configured_and_reimported(session):
    body = (
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>amount = 42</bpmn:script>'
        '</bpmn:scriptTask><bpmn:userTask id="review"/><bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    (task,) = run.pending()
    definition = task.process_instance.bpmn_process_definition
    original = definition.source_bpmn_xml
    configured = original.replace(
        '<bpmn:userTask id="review"/>',
        '<bpmn:userTask id="review"><bpmn:extensionElements>'
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/>'
        "</bpmn:extensionElements></bpmn:userTask>",
    )
    search.configure_definition(
        session,
        tenant_id=run.tenant.id,
        definition_id=definition.id,
        declarations_xml=configured,
    )
    definition_again = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=run.tenant.id,
            bpmn_identifier="review",
            user_id=run.user.id,
            source_bpmn_xml=original,
        ),
    )
    assert definition_again.id == definition.id
    session.flush()
    assert search.backfill_page(session, tenant_id=run.tenant.id) == run.instance_id
    session.flush()
    assert (
        search.load_columns(
            session,
            tenant_id=run.tenant.id,
            tasks=[task],
            columns=[{"scope": "task", "name": "amount"}],
        )
        == {}
    )  # A root value by itself carries no task-local provenance.


def test_model_configuration_backfills_root_values_and_removes_old_rows(session):
    body = (
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>amount = 42</bpmn:script>'
        "</bpmn:scriptTask>"
        '<bpmn:userTask id="review"/><bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    (task,) = run.pending()
    definition = task.process_instance.bpmn_process_definition
    original = definition.source_bpmn_xml
    declarations = original.replace(
        '<bpmn:startEvent id="start"/>',
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/></bpmn:extensionElements>'
        '<bpmn:startEvent id="start"/>',
    )
    model_id = task.process_instance.process_model_identifier
    assert not search.list_fields(session, tenant_id=run.tenant.id)
    search.configure_model(
        session,
        tenant_id=run.tenant.id,
        process_model_identifier=model_id,
        declarations_xml=declarations,
    )
    assert (
        search.backfill_page(
            session, tenant_id=run.tenant.id, process_model_identifier=model_id
        )
        == run.instance_id
    )
    session.flush()
    columns = [{"scope": "process", "name": "amount"}]
    assert search.load_columns(
        session, tenant_id=run.tenant.id, tasks=[task], columns=columns
    ) == {
        task.id: {"process": {"amount": 42}},
    }
    run.complete(task, {})
    assert search.load_columns(
        session, tenant_id=run.tenant.id, tasks=[task], columns=columns
    ) == {
        task.id: {"process": {"amount": 42}},
    }
    with pytest.raises(api.ValidationError, match="Expected valid BPMN XML"):
        search.configure_model(
            session,
            tenant_id=run.tenant.id,
            process_model_identifier=model_id,
            declarations_xml="invalid XML",
        )
    search.configure_model(
        session,
        tenant_id=run.tenant.id,
        process_model_identifier=model_id,
        declarations_xml=original,
    )
    assert (
        search.load_columns(
            session, tenant_id=run.tenant.id, tasks=[task], columns=columns
        )
        == {}
    )
    assert not search.list_fields(session, tenant_id=run.tenant.id)


@pytest.mark.parametrize("configure_model", [False, True])
@pytest.mark.parametrize("stored_source", [False, True])
def test_invalid_configuration_xml_preserves_searchable_values(
    session, configure_model, stored_source
):
    body = (
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/></bpmn:extensionElements>'
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>amount = 42</bpmn:script>'
        "</bpmn:scriptTask>"
        '<bpmn:userTask id="review"/><bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    (task,) = run.pending()
    definition = task.process_instance.bpmn_process_definition
    original = definition.source_bpmn_xml
    if configure_model:
        configure = search.configure_model
        options = {"process_model_identifier": definition.process_model_identifier}
    else:
        configure = search.configure_definition
        options = {"definition_id": definition.id}

    configure(session, tenant_id=run.tenant.id, declarations_xml=original, **options)
    search.backfill_page(session, tenant_id=run.tenant.id)
    session.flush()
    fields = search.list_fields(session, tenant_id=run.tenant.id)
    assert fields
    columns = [{"scope": "process", "name": "amount"}]
    expected = {task.id: {"process": {"amount": 42}}}

    for invalid_xml in (
        "<invalid",
        "<searchVariable>",
        "<!DOCTYPE bpmn:definitions>" + original,
        '<?xml version="1.0" encoding="unknown"?>' + original,
    ):
        if stored_source:
            definition.source_bpmn_xml = invalid_xml
            session.flush()
            declarations = original
        else:
            declarations = invalid_xml
        with pytest.raises(api.ValidationError, match="Expected valid BPMN XML"):
            configure(
                session,
                tenant_id=run.tenant.id,
                declarations_xml=declarations,
                **options,
            )
        session.flush()
        assert search.list_fields(session, tenant_id=run.tenant.id) == fields
        assert (
            search.load_columns(
                session, tenant_id=run.tenant.id, tasks=[task], columns=columns
            )
            == expected
        )


def test_variable_operator_matrix_in_both_scopes(session):
    text = "Straße" + ("é" * 3500)
    declarations = {
        "label": ("string", text, "item_label"),
        "amount": ("number", 0, "item_amount"),
        "flag": ("boolean", False, "item_flag"),
        "date": ("date", "2026-12-16T01:00:00-05:00", "item_date"),
        "missing": ("string", None, "item_missing"),
    }

    def field(name, value_type, source=None):
        mapping = "" if source is None else f' source="{source}"'
        return (
            '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
            f'name="{name}" type="{value_type}"{mapping}/>'
        )

    root_fields = "".join(
        field(name, config[0]) for name, config in declarations.items()
    )
    task_fields = "".join(
        field(name, config[0], "item" if name == "amount" else name)
        for name, config in declarations.items()
    )
    body = (
        f"<bpmn:extensionElements>{root_fields}</bpmn:extensionElements>"
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>'
        f"label = {text!r}; amount = 0; flag = False; "
        "date = '2026-12-16T01:00:00-05:00'; items = [0]"
        "</bpmn:script></bpmn:scriptTask>"
        '<bpmn:userTask id="review">'
        f"<bpmn:extensionElements>{task_fields}</bpmn:extensionElements>"
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopDataInputRef>items</bpmn:loopDataInputRef>"
        '<bpmn:inputDataItem id="item" name="item"/>'
        "</bpmn:multiInstanceLoopCharacteristics></bpmn:userTask>"
        '<bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    (task,) = run.pending()
    run.complete(
        task, {"label": text, "flag": False, "date": "2026-12-16T01:00:00-05:00"}
    )
    tests = {
        "label": [
            ("eq", text, True),
            ("neq", text, False),
            ("in", [text], True),
            ("like", "STRASSE%", True),
            ("not_like", "Other%", True),
        ],
        "amount": [
            ("eq", 0, True),
            ("neq", 1, True),
            ("in", [1, 0], True),
            ("gt", 0, False),
            ("gteq", 0, True),
            ("lt", 0, False),
            ("lteq", 0, True),
        ],
        "flag": [("eq", False, True), ("neq", True, True), ("in", [False], True)],
        "date": [
            ("eq", "2026-12-16T06:00:00Z", True),
            ("neq", "2026-12-17", True),
            ("in", ["2026-12-16T06:00:00Z"], True),
            ("gt", "2026-12-16", True),
            ("gteq", "2026-12-16T06:00:00Z", True),
            ("lt", "2026-12-16", False),
            ("lteq", "2026-12-16T06:00:00Z", True),
        ],
        "missing": [("neq", "x", False), ("not_like", "x%", False)],
    }
    before = select(WorkItemModel.id).where(WorkItemModel.id == task.id)
    fields = search.list_fields(session, tenant_id=run.tenant.id)
    for scope in ("process", "task"):
        for name, cases in tests.items():
            for operator, value, expected in cases:
                predicate = dict(
                    scope=scope,
                    name=name,
                    type=declarations[name][0],
                    operator=operator,
                    value=value,
                )
                search.validate_search_field(predicate, fields, predicate=True)
                result = session.scalar(before.where(*search.conditions([predicate])))
                assert (result == task.id) == expected, (scope, name, operator)


def test_completion_snapshot_survives_later_workflow_progress_and_backfill(session):
    body = (
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/>'
        '</bpmn:extensionElements><bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="prep"><bpmn:script>amount = 42</bpmn:script>'
        '</bpmn:scriptTask><bpmn:userTask id="review"/>'
        '<bpmn:scriptTask id="changed"><bpmn:script>amount = 99</bpmn:script>'
        '</bpmn:scriptTask><bpmn:userTask id="next"/><bpmn:endEvent id="end"/>'
        + _flows(
            ("start", "prep"),
            ("prep", "review"),
            ("review", "changed"),
            ("changed", "next"),
            ("next", "end"),
        )
    )
    run = _Run(session, body)
    (first,) = run.pending()
    run.complete(first, {})
    (next_task,) = run.pending()
    columns = [{"scope": "process", "name": "amount"}]
    expected = {
        first.id: {"process": {"amount": 42}},
        next_task.id: {"process": {"amount": 99}},
    }
    for _ in range(2):
        assert (
            search.backfill_page(session, tenant_id=run.tenant.id, limit=1)
            == run.instance_id
        )
        session.flush()
        assert (
            search.load_columns(
                session,
                tenant_id=run.tenant.id,
                tasks=[first, next_task],
                columns=columns,
            )
            == expected
        )


def test_committed_backfill_cursor_can_resume_after_a_runtime_write(session):
    body = (
        "<bpmn:extensionElements>"
        '<searchVariable xmlns="https://m8flow.io/schema/bpmn/1.0" '
        'name="amount" type="number"/></bpmn:extensionElements>'
        '<bpmn:startEvent id="start"/><bpmn:scriptTask id="prep">'
        "<bpmn:script>amount = 42</bpmn:script></bpmn:scriptTask>"
        '<bpmn:userTask id="review"/><bpmn:endEvent id="end"/>'
        + _flows(("start", "prep"), ("prep", "review"), ("review", "end"))
    )
    run = _Run(session, body)
    tenant_id = run.tenant.id
    first_id = run.instance_id
    definition_id = run.pending()[0].process_instance.bpmn_process_definition_id
    later = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            process_initiator_id=run.user.id,
            bpmn_process_definition_id=definition_id,
        ),
    )
    later_id = later.id
    (first, second) = run.pending()
    session.execute(delete(TaskSearchVariableModel))
    session.commit()

    cursor = search.backfill_page(session, tenant_id=tenant_id, limit=1)
    assert cursor == first_id
    session.commit()
    run.complete(second, {})
    session.commit()

    assert (
        search.backfill_page(session, tenant_id=tenant_id, after_id=cursor, limit=1)
        == later_id
    )
    session.commit()
    columns = [{"scope": "process", "name": "amount"}]
    assert search.load_columns(
        session, tenant_id=tenant_id, tasks=[first, second], columns=columns
    ) == {
        first.id: {"process": {"amount": 42}},
        second.id: {"process": {"amount": 42}},
    }
    assert search.backfill_page(session, tenant_id=tenant_id, after_id=later_id) is None


@pytest.mark.parametrize(
    "value", ["invalid-date", "2026-08-10T12:00:00", "0001-01-01T00:00:00+01:00"]
)
def test_date_predicates_reject_invalid_values(value):
    field = {"scope": "process", "name": "submitted", "type": "date"}
    predicate = {**field, "operator": "eq", "value": value}

    with pytest.raises(api.ValidationError, match="Invalid value"):
        search.validate_search_field(predicate, [field], predicate=True)
