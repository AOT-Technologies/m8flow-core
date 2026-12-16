#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""A process whose only start event is conditional starts from start data.

The condition is checked before the instance exists: data that does not meet
it, or leaves its variable unset, starts nothing and leaves no row behind.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from sqlalchemy import func, select

from m8flow_core import api
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.authorization import ensure_v1_role
from m8flow_core.services.workflow_runtime import (
    _prepare_process_instance_from_definition,
)

NOW = datetime(2030, 1, 1, tzinfo=UTC)
TENANT = "conditional-start"


def model(start: str) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  id="Defs" targetNamespace="urn:conditional-start">
  <process id="conditional_start" isExecutable="true">
    <startEvent id="StockLow">{start}</startEvent>
    <scriptTask id="Reorder">
      <script>reorder_quantity = 100 - stock_level</script>
    </scriptTask>
    <userTask id="Approve"/>
    <endEvent id="Done"/>
    <sequenceFlow id="f1" sourceRef="StockLow" targetRef="Reorder"/>
    <sequenceFlow id="f2" sourceRef="Reorder" targetRef="Approve"/>
    <sequenceFlow id="f3" sourceRef="Approve" targetRef="Done"/>
  </process>
</definitions>"""


CONDITIONAL = (
    '<conditionalEventDefinition><condition xsi:type="tFormalExpression">'
    "stock_level &lt; 10</condition></conditionalEventDefinition>"
)


def _definition(session, xml: str) -> tuple[int, int]:
    user = UserModel(
        username="starter",
        service=f"app/realms/{TENANT}",
        service_id="starter",
        created_at=NOW,
        updated_at=NOW,
    )
    session.add_all([M8flowTenantModel(id=TENANT, name=TENANT, slug=TENANT), user])
    session.flush()
    ensure_v1_role(session, tenant_id=TENANT, role_name="admin", user_ids=[user.id])
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT,
            bpmn_identifier="conditional-start",
            user_id=user.id,
            source_bpmn_xml=xml,
        ),
    )
    session.commit()
    return definition.id, user.id


def _start(session, definition_id: int, user_id: int, data: dict | None):
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT,
            bpmn_process_definition_id=definition_id,
            process_initiator_id=user_id,
            submission_metadata=data,
        ),
    )


def _instance_count(session) -> int:
    return session.scalar(select(func.count()).select_from(ProcessInstanceModel))


def test_true_condition_starts_with_the_data(session) -> None:
    definition_id, user_id = _definition(session, model(CONDITIONAL))

    instance = _start(session, definition_id, user_id, {"stock_level": "5"})

    assert instance.status == "user_input_required"
    metadata = api.execute_query(
        session,
        api.GetProcessInstanceMetadataQuery(
            tenant_id=TENANT, process_instance_id=instance.id
        ),
    )
    assert {row.key: row.value for row in metadata}["stock_level"] == "5"


@pytest.mark.parametrize("data", [None, {"stock_level": "50"}, {"other": "1"}])
def test_unmet_or_missing_condition_starts_nothing(session, data) -> None:
    definition_id, user_id = _definition(session, model(CONDITIONAL))

    with pytest.raises(api.StartConditionNotMetError):
        _start(session, definition_id, user_id, data)

    session.rollback()
    assert _instance_count(session) == 0


def test_broken_condition_is_a_validation_error(session) -> None:
    broken = CONDITIONAL.replace("stock_level &lt; 10", "stock_level &lt; 'x'")
    definition_id, user_id = _definition(session, model(broken))

    with pytest.raises(api.ValidationError, match="Error evaluating start condition"):
        _start(session, definition_id, user_id, {"stock_level": "5"})

    session.rollback()
    assert _instance_count(session) == 0


def test_none_start_ignores_start_conditions(session) -> None:
    definition_id, user_id = _definition(session, model(""))

    instance = _start(session, definition_id, user_id, {"stock_level": "50"})

    assert instance.status == "user_input_required"


def _two_conditional_starts(second: str = "stock_level &gt; 100") -> str:
    """StockLow (stock_level < 10) and a second conditional start (by default
    stock_level > 100) both lead to Reorder."""
    other = CONDITIONAL.replace("stock_level &lt; 10", second)
    return model(CONDITIONAL).replace(
        '<scriptTask id="Reorder">',
        f'<startEvent id="StockHigh">{other}</startEvent>'
        '<sequenceFlow id="f0" sourceRef="StockHigh" targetRef="Reorder"/>'
        '<scriptTask id="Reorder">',
    )


@pytest.mark.parametrize("stock_level", ["5", "500"])
def test_one_matching_conditional_start_of_several_starts(session, stock_level) -> None:
    definition_id, user_id = _definition(session, _two_conditional_starts())

    instance = _start(session, definition_id, user_id, {"stock_level": stock_level})

    assert instance.status == "user_input_required"
    assert _instance_count(session) == 1


def test_overlapping_conditional_starts_run_the_process_once(session) -> None:
    definition_id, user_id = _definition(
        session, _two_conditional_starts("stock_level &lt; 20")
    )

    instance = _start(session, definition_id, user_id, {"stock_level": "5"})

    tasks = json.loads(instance.workflow_state_json or "{}")["tasks"].values()
    specs = [task["task_spec"] for task in tasks]
    assert specs.count("Reorder") == 1
    assert specs.count("Approve") == 1
    work_items = select(func.count()).select_from(WorkItemModel)
    assert (
        session.scalar(
            work_items.where(WorkItemModel.process_instance_id == instance.id)
        )
        == 1
    )


def test_no_matching_conditional_start_of_several_starts_nothing(session) -> None:
    definition_id, user_id = _definition(session, _two_conditional_starts())

    with pytest.raises(api.StartConditionNotMetError):
        _start(session, definition_id, user_id, {"stock_level": "50"})

    session.rollback()
    assert _instance_count(session) == 0


def test_condition_on_its_own_indented_line_starts(session) -> None:
    formatted = CONDITIONAL.replace(
        "stock_level &lt; 10", "\n          stock_level &lt; 10\n        "
    )
    definition_id, user_id = _definition(session, model(formatted))

    instance = _start(session, definition_id, user_id, {"stock_level": "5"})

    assert instance.status == "user_input_required"
    assert _instance_count(session) == 1


def test_variable_used_only_by_another_start_counts_as_false(session) -> None:
    definition_id, user_id = _definition(
        session, _two_conditional_starts("other_level &gt; 100")
    )

    instance = _start(session, definition_id, user_id, {"stock_level": "5"})

    assert instance.status == "user_input_required"
    assert _instance_count(session) == 1


def test_broken_condition_is_reported_even_when_another_holds(session) -> None:
    definition_id, user_id = _definition(
        session, _two_conditional_starts("stock_level &lt; 'x'")
    )

    with pytest.raises(api.ValidationError, match="Error evaluating start condition"):
        _start(session, definition_id, user_id, {"stock_level": "5"})

    session.rollback()
    assert _instance_count(session) == 0


def _initialize_directly(session, definition_id: int, user_id: int, data: dict):
    definition = session.get(BpmnProcessDefinitionModel, definition_id)
    instance, process_id = _prepare_process_instance_from_definition(
        session,
        tenant_id=TENANT,
        process_definition=definition,
        process_model_identifier="conditional-start",
        process_initiator_id=user_id,
        submission_metadata=data,
        summary=None,
        process_version=1,
        started_at=NOW,
        bpmn_process_id=None,
    )
    return api.execute_command(
        session,
        api.InitializeProcessInstanceWorkflowCommand(
            tenant_id=TENANT,
            process_instance_id=instance.id,
            bpmn_xml=definition.source_bpmn_xml,
            bpmn_process_id=process_id,
        ),
    )


def test_direct_initialization_rejects_an_unmet_condition(session) -> None:
    definition_id, user_id = _definition(session, _two_conditional_starts())

    with pytest.raises(api.StartConditionNotMetError):
        _initialize_directly(session, definition_id, user_id, {"stock_level": "50"})


def test_direct_initialization_starts_when_a_condition_holds(session) -> None:
    definition_id, user_id = _definition(session, _two_conditional_starts())

    instance = _initialize_directly(
        session, definition_id, user_id, {"stock_level": "5"}
    )

    assert instance.status == "user_input_required"
