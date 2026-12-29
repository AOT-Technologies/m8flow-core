#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Business Rule Tasks fed by several DMN documents (decision sources)."""

from __future__ import annotations

import ast
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from SpiffWorkflow.bpmn.parser.ValidationException import (
    ValidationException as SpiffValidationException,
)
from SpiffWorkflow.bpmn.serializer.workflow import BpmnWorkflowSerializer
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.spiff.serializer.config import SPIFF_CONFIG
from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.decision_parser import add_decision_sources, add_single_dmn
from m8flow_core.services.decision_sources import _IMPORT_SOURCES_ATTRIBUTE
from m8flow_core.services.process_definitions import _validate_bpmn_source
from m8flow_core.services.signal_registry import validate_signal_source
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _build_workflow,
    _restore_workflow,
    _RuntimeSpiffBpmnParser,
)
from m8flow_core.services.workflow_runtime import (
    _collect_timer_start_payloads_for_definition,
)

FIXTURES = Path(__file__).with_name("fixtures") / "decisions"
DISCOUNT_DMN = (FIXTURES / "discount.dmn").read_text(encoding="utf-8")
RISK_DMN = (FIXTURES / "risk.dmn").read_text(encoding="utf-8")
BOTH_DMN = (FIXTURES / "order-rules.dmn").read_text(encoding="utf-8")
# The same decision id as RISK_DMN, in a different document. The single-DMN path
# registers only a document's first decision, so this one must start with it.
OTHER_RISK_DMN = RISK_DMN.replace('name="Order risk"', 'name="Other order risk"')

PROCESS_ID = "order_rules"
SPIFF_NS = "http://spiffworkflow.org/bpmn/schema/1.0/core"


def _brt(task_id: str, decision_id: str) -> str:
    return (
        f'<bpmn:businessRuleTask id="{task_id}"><bpmn:extensionElements>'
        f"<spiffworkflow:calledDecisionId>{decision_id}"
        "</spiffworkflow:calledDecisionId></bpmn:extensionElements>"
        "</bpmn:businessRuleTask>"
    )


def _flow(source: str, target: str) -> str:
    return (
        f'<bpmn:sequenceFlow id="f_{source}_{target}" '
        f'sourceRef="{source}" targetRef="{target}"/>'
    )


def order_bpmn(
    *,
    amount: int = 1500,
    customer_type: str = "gold",
    decisions: tuple[str, ...] = ("dmn2_discount", "dmn2_risk"),
    wait_first: bool = False,
    signal: bool = False,
    timer_start: bool = False,
    process_id: str = PROCESS_ID,
) -> str:
    """start -> set order -> [wait] -> one BRT per decision -> [signal] -> end."""
    start = (
        '<bpmn:startEvent id="start"><bpmn:timerEventDefinition>'
        '<bpmn:timeCycle xsi:type="bpmn:tFormalExpression">"R/PT24H"'
        "</bpmn:timeCycle></bpmn:timerEventDefinition></bpmn:startEvent>"
        if timer_start
        else '<bpmn:startEvent id="start"/>'
    )
    nodes = [start]
    chain = ["start", "set_order"]
    nodes.append(
        '<bpmn:scriptTask id="set_order"><bpmn:script>'
        f"amount = {amount}\ncustomer_type = {customer_type!r}"
        "</bpmn:script></bpmn:scriptTask>"
    )
    if wait_first:
        nodes.append('<bpmn:userTask id="wait"/>')
        chain.append("wait")
    for index, decision_id in enumerate(decisions):
        nodes.append(_brt(f"decide_{index}", decision_id))
        chain.append(f"decide_{index}")
    if signal:
        nodes.append(
            '<bpmn:intermediateThrowEvent id="notify">'
            '<bpmn:signalEventDefinition signalRef="sig"/>'
            "</bpmn:intermediateThrowEvent>"
        )
        chain.append("notify")
    nodes.append('<bpmn:endEvent id="end"/>')
    chain.append("end")
    flows = "".join(_flow(a, b) for a, b in zip(chain, chain[1:], strict=False))
    signal_decl = '<bpmn:signal id="sig" name="order_decided"/>' if signal else ""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"'
        f' xmlns:spiffworkflow="{SPIFF_NS}"'
        ' xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" id="defs">'
        f'{signal_decl}<bpmn:process id="{process_id}" isExecutable="true">'
        f"{''.join(nodes)}{flows}</bpmn:process></bpmn:definitions>"
    )


def two_file_sources() -> dict[str, api.DecisionSource]:
    return {
        "dmn2_discount": api.DecisionSource(
            "dmn2_discount", DISCOUNT_DMN, file_name="discount.dmn"
        ),
        "dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN, file_name="risk.dmn"),
    }


def one_file_sources() -> dict[str, api.DecisionSource]:
    return {
        decision_id: api.DecisionSource(
            decision_id, BOTH_DMN, file_name="order-rules.dmn"
        )
        for decision_id in ("dmn2_discount", "dmn2_risk")
    }


def _seed(session: Session) -> tuple[M8flowTenantModel, UserModel]:
    tenant = M8flowTenantModel(id="dmn-tenant", name="DMN", slug="dmn-tenant")
    user = UserModel(
        username="rules",
        email="rules@example.com",
        service="http://localhost/realms/dmn-tenant",
        service_id="rules",
        display_name="Rules",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    return tenant, user


def _import(session, tenant, user, bpmn, **kwargs):
    return api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="rules/order-rules",
            user_id=user.id,
            source_bpmn_xml=bpmn,
            bpmn_version_control_type="m8flow_release",
            bpmn_version_control_identifier="1:1",
            **kwargs,
        ),
    )


def _start(session, tenant, user, definition, **kwargs):
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            **kwargs,
        ),
    )


def _data(instance) -> dict:
    return json.loads(instance.workflow_state_json)["data"]


# --------------------------------------------------------------------- engine


@pytest.mark.parametrize(
    "sources", [two_file_sources, one_file_sources], ids=["two-files", "one-file"]
)
@pytest.mark.parametrize(
    ("amount", "customer_type", "expected"),
    [
        (1500, "gold", (15, "low", False)),
        (2500, "new", (0, "medium", True)),
        (12000, "regular", (5, "high", True)),
    ],
)
def test_build_runs_every_decision(sources, amount, customer_type, expected) -> None:
    workflow = _build_workflow(
        bpmn_xml=order_bpmn(amount=amount, customer_type=customer_type),
        dmn_xml=None,
        bpmn_process_id=PROCESS_ID,
        decision_sources=sources(),
    )
    workflow.do_engine_steps()
    assert workflow.completed
    data = workflow.last_task.data
    assert (data["discount_percent"], data["risk_level"], data["needs_review"]) == (
        expected
    )


def test_stock_single_dmn_path_is_unchanged_and_still_fails() -> None:
    """Without sources the old single-document path runs exactly as before."""
    with pytest.raises(Exception, match='No DMN Diagram available with id "dmn2_risk"'):
        _build_workflow(
            bpmn_xml=order_bpmn(),
            dmn_xml=DISCOUNT_DMN,
            bpmn_process_id=PROCESS_ID,
        )
    # No DMN and no sources keeps the no-op engine: decisions are skipped.
    workflow = _build_workflow(
        bpmn_xml=order_bpmn(), dmn_xml=None, bpmn_process_id=PROCESS_ID
    )
    workflow.do_engine_steps()
    assert workflow.completed
    assert "discount_percent" not in workflow.last_task.data


def test_sources_replace_the_stored_single_dmn() -> None:
    """The stored DMN is not loaded on the new path, so it can't clash."""
    workflow = _build_workflow(
        bpmn_xml=order_bpmn(),
        dmn_xml=DISCOUNT_DMN,
        bpmn_process_id=PROCESS_ID,
        decision_sources=two_file_sources(),
    )
    workflow.do_engine_steps()
    assert workflow.last_task.data["risk_level"] == "low"


@pytest.mark.parametrize(
    ("sources", "message"),
    [
        (
            lambda: {
                "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
            },
            "No decision source for 'dmn2_risk'",
        ),
        (
            lambda: {"dmn2_risk": api.DecisionSource("dmn2_risk", DISCOUNT_DMN)},
            "Decision 'dmn2_risk' is not defined",
        ),
        (
            lambda: {"other": api.DecisionSource("dmn2_risk", RISK_DMN)},
            "does not match its decision_id",
        ),
    ],
    ids=["missing-called-decision", "decision-not-in-document", "key-mismatch"],
)
def test_bad_sources_fail_clearly(sources, message) -> None:
    with pytest.raises(api.DecisionResolutionError, match=message):
        _build_workflow(
            bpmn_xml=order_bpmn(),
            dmn_xml=None,
            bpmn_process_id=PROCESS_ID,
            decision_sources=sources(),
        )


def _dmn(decision_body: str, decision_id: str = "lit") -> str:
    return (
        '<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" '
        'id="d" name="d" namespace="x">'
        f'<decision id="{decision_id}" name="{decision_id}">{decision_body}'
        "</decision></definitions>"
    )


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("<literalExpression><text>1</text></literalExpression>", "not a decision"),
        (
            '<informationRequirement id="ir"><requiredDecision href="#x"/>'
            '</informationRequirement><decisionTable id="t"/>',
            "depends on other decisions",
        ),
    ],
    ids=["literal-expression", "drd"],
)
def test_unsupported_decisions_are_rejected(body, message) -> None:
    parser = _RuntimeSpiffBpmnParser(validator=None)
    with pytest.raises(api.DecisionResolutionError, match=message):
        add_decision_sources(parser, {"lit": api.DecisionSource("lit", _dmn(body))})


def test_duplicate_decision_id_is_rejected() -> None:
    parser = _RuntimeSpiffBpmnParser(validator=None)
    add_decision_sources(
        parser, {"dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)}
    )
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        add_decision_sources(
            parser,
            {"dmn2_discount": api.DecisionSource("dmn2_discount", BOTH_DMN)},
        )


def test_state_restores_with_stock_spiff_and_core_serializers() -> None:
    """Embedded tables: both restores evaluate every decision after the wait."""
    parser = _RuntimeSpiffBpmnParser(validator=None, use_noop_dmn_engine=False)
    parser.add_bpmn_str(order_bpmn(wait_first=True).encode())
    add_decision_sources(parser, one_file_sources())
    stock = BpmnWorkflowSerializer(BpmnWorkflowSerializer.configure(SPIFF_CONFIG))
    workflow = BpmnWorkflow(parser.get_spec(PROCESS_ID))
    workflow.do_engine_steps()
    state = stock.serialize_json(workflow)
    assert "DecisionTable_dmn2_discount" in state
    assert "DecisionTable_dmn2_risk" in state
    assert '"typename": "BusinessRuleTask"' in state

    restored = stock.deserialize_json(state)
    _complete_wait(restored)
    assert restored.last_task.data["risk_level"] == "low"

    core_workflow = _build_workflow(
        bpmn_xml=order_bpmn(wait_first=True, amount=2500, customer_type="new"),
        dmn_xml=None,
        bpmn_process_id=PROCESS_ID,
        decision_sources=two_file_sources(),
    )
    core_workflow.do_engine_steps()
    restored = _restore_workflow(_WORKFLOW_SERIALIZER.serialize_json(core_workflow))
    _complete_wait(restored)
    assert restored.last_task.data["risk_level"] == "medium"


def _complete_wait(workflow) -> None:
    for task in workflow.get_tasks(state=TaskState.READY):
        if task.task_spec.bpmn_id == "wait":
            task.run()
    workflow.do_engine_steps()
    assert workflow.completed


# ---------------------------------------------------------- embedded subprocess

SUB_PROCESS_ID = "order_in_subprocess"


def subprocess_bpmn(*, wait_first: bool = False, amount: int = 1500) -> str:
    """set order -> subProcess[ [wait] -> discount BRT -> subProcess[ risk BRT ] ]."""
    wait = '<bpmn:userTask id="wait"/>' if wait_first else ""
    waits = ["wait"] if wait_first else []
    sub_chain = ["sub_start", *waits, "decide_discount", "inner", "sub_end"]
    inner = (
        '<bpmn:subProcess id="inner"><bpmn:startEvent id="inner_start"/>'
        f'{_brt("decide_risk", "dmn2_risk")}<bpmn:endEvent id="inner_end"/>'
        f"{_flow('inner_start', 'decide_risk')}{_flow('decide_risk', 'inner_end')}"
        "</bpmn:subProcess>"
    )
    sub = (
        '<bpmn:subProcess id="sub"><bpmn:startEvent id="sub_start"/>'
        f"{wait}{_brt('decide_discount', 'dmn2_discount')}{inner}"
        '<bpmn:endEvent id="sub_end"/>'
        + "".join(_flow(a, b) for a, b in zip(sub_chain, sub_chain[1:], strict=False))
        + "</bpmn:subProcess>"
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"'
        f' xmlns:spiffworkflow="{SPIFF_NS}" id="s">'
        f'<bpmn:process id="{SUB_PROCESS_ID}" isExecutable="true">'
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="set_order"><bpmn:script>'
        f"amount = {amount}\ncustomer_type = 'gold'</bpmn:script></bpmn:scriptTask>"
        f'{sub}<bpmn:endEvent id="end"/>'
        f"{_flow('start', 'set_order')}{_flow('set_order', 'sub')}{_flow('sub', 'end')}"
        "</bpmn:process></bpmn:definitions>"
    )


def test_called_decision_ids_include_nested_subprocesses() -> None:
    assert api.called_decision_ids(subprocess_bpmn()) == frozenset(
        {"dmn2_discount", "dmn2_risk"}
    )


@pytest.mark.parametrize(
    "sources", [two_file_sources, one_file_sources], ids=["two-files", "one-file"]
)
def test_decisions_inside_nested_subprocesses_run(sources) -> None:
    workflow = _build_workflow(
        bpmn_xml=subprocess_bpmn(),
        dmn_xml=None,
        bpmn_process_id=SUB_PROCESS_ID,
        decision_sources=sources(),
    )
    workflow.do_engine_steps()
    assert workflow.completed
    data = workflow.last_task.data
    assert (data["discount_percent"], data["risk_level"]) == (15, "low")


def test_missing_source_inside_a_subprocess_fails_clearly() -> None:
    with pytest.raises(
        api.DecisionResolutionError, match="No decision source for 'dmn2_risk'"
    ):
        _build_workflow(
            bpmn_xml=subprocess_bpmn(),
            dmn_xml=None,
            bpmn_process_id=SUB_PROCESS_ID,
            decision_sources={
                "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
            },
        )


def test_subprocess_state_restores_and_runs_both_decisions() -> None:
    workflow = _build_workflow(
        bpmn_xml=subprocess_bpmn(wait_first=True, amount=12000),
        dmn_xml=None,
        bpmn_process_id=SUB_PROCESS_ID,
        decision_sources=two_file_sources(),
    )
    workflow.do_engine_steps()
    assert not workflow.completed  # waiting inside the subprocess
    restored = _restore_workflow(_WORKFLOW_SERIALIZER.serialize_json(workflow))
    _complete_wait(restored)
    assert restored.last_task.data["risk_level"] == "high"


def test_subprocess_import_and_start_through_resolver(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, subprocess_bpmn(), decision_sources=two_file_sources()
    )
    seen: list[frozenset[str]] = []

    def resolver(context):
        seen.append(context.called_decision_ids)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        instance = _start(session, tenant, user, definition)
    assert instance.status == api.ProcessInstanceStatus.complete
    data = _data(instance)
    assert (data["discount_percent"], data["risk_level"]) == (15, "low")
    assert seen[0] == frozenset({"dmn2_discount", "dmn2_risk"})


def test_subprocess_import_rejects_a_missing_nested_decision(session: Session) -> None:
    tenant, user = _seed(session)
    with pytest.raises(api.DecisionResolutionError, match="dmn2_risk"):
        _import(
            session,
            tenant,
            user,
            subprocess_bpmn(),
            decision_sources={
                "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
            },
        )


# --------------------------------------------------------------- call activity

CHILD_ID = "risk_check"


def _parent_bpmn(parent_decision: str = "dmn2_discount") -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"'
        f' xmlns:spiffworkflow="{SPIFF_NS}" id="p">'
        '<bpmn:process id="parent" isExecutable="true">'
        '<bpmn:startEvent id="start"/>'
        '<bpmn:scriptTask id="set_order"><bpmn:script>'
        'amount = 12000\ncustomer_type = "regular"</bpmn:script></bpmn:scriptTask>'
        f"{_brt('decide_discount', parent_decision)}"
        f'<bpmn:callActivity id="call" calledElement="{CHILD_ID}"/>'
        '<bpmn:endEvent id="end"/>'
        f"{_flow('start', 'set_order')}{_flow('set_order', 'decide_discount')}"
        f"{_flow('decide_discount', 'call')}{_flow('call', 'end')}"
        "</bpmn:process></bpmn:definitions>"
    )


CHILD_BPMN = order_bpmn(decisions=("dmn2_risk",), process_id=CHILD_ID).replace(
    '<bpmn:scriptTask id="set_order"><bpmn:script>amount = 1500\n'
    "customer_type = 'gold'</bpmn:script></bpmn:scriptTask>",
    '<bpmn:scriptTask id="set_order"><bpmn:script>pass</bpmn:script></bpmn:scriptTask>',
)


def _call_context() -> api.CallActivityContext:
    return api.CallActivityContext(
        tenant_id="t",
        called_element="",
        parent_process_instance_id=None,
        parent_process_definition_id=None,
    )


def test_call_activity_child_uses_its_own_decision_sources() -> None:
    def resolver(_context):
        return api.CallActivityDefinition(
            CHILD_ID,
            CHILD_BPMN,
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
        )

    workflow = _build_workflow(
        bpmn_xml=_parent_bpmn(),
        dmn_xml=None,
        bpmn_process_id="parent",
        call_activity_resolver=resolver,
        call_activity_context=_call_context(),
        decision_sources={
            "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
        },
    )
    workflow.do_engine_steps()
    assert workflow.completed
    assert workflow.last_task.data["discount_percent"] == 5
    assert workflow.last_task.data["risk_level"] == "high"


def test_child_sources_evaluate_even_when_parent_has_no_dmn() -> None:
    """A parent with no DMN no longer turns the child's decisions into no-ops."""
    parent = _parent_bpmn().replace(_brt("decide_discount", "dmn2_discount"), "")
    parent = parent.replace(
        _flow("set_order", "decide_discount") + _flow("decide_discount", "call"),
        _flow("set_order", "call"),
    )
    workflow = _build_workflow(
        bpmn_xml=parent,
        dmn_xml=None,
        bpmn_process_id="parent",
        call_activity_resolver=lambda _c: api.CallActivityDefinition(
            CHILD_ID,
            CHILD_BPMN,
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
        ),
        call_activity_context=_call_context(),
    )
    workflow.do_engine_steps()
    assert workflow.last_task.data["risk_level"] == "high"


def _parent_and_child_sharing_risk(child_dmn: str):
    return _build_workflow(
        bpmn_xml=_parent_bpmn(parent_decision="dmn2_risk"),
        dmn_xml=None,
        bpmn_process_id="parent",
        call_activity_resolver=lambda _c: api.CallActivityDefinition(
            CHILD_ID,
            CHILD_BPMN,
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", child_dmn)},
        ),
        call_activity_context=_call_context(),
        decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
    )


def test_parent_and_child_can_share_a_decision_from_the_same_document() -> None:
    workflow = _parent_and_child_sharing_risk(RISK_DMN)
    workflow.do_engine_steps()
    assert workflow.completed
    assert workflow.last_task.data["risk_level"] == "high"


def test_same_decision_id_from_a_different_document_fails_clearly() -> None:
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        _parent_and_child_sharing_risk(BOTH_DMN)


def test_parent_never_runs_a_child_decision_it_has_no_source_for() -> None:
    """Parent and child both call dmn2_risk; only the child supplies it."""
    with pytest.raises(
        api.DecisionResolutionError, match="No decision source for 'dmn2_risk'"
    ):
        _build_workflow(
            bpmn_xml=_parent_bpmn(parent_decision="dmn2_risk"),
            dmn_xml=None,
            bpmn_process_id="parent",
            call_activity_resolver=lambda _c: api.CallActivityDefinition(
                CHILD_ID,
                CHILD_BPMN,
                decision_sources={
                    "dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)
                },
            ),
            call_activity_context=_call_context(),
            decision_sources={
                "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
            },
        )


def test_child_never_runs_a_parent_decision_it_has_no_source_for() -> None:
    with pytest.raises(
        api.DecisionResolutionError,
        match=f"No decision source for 'dmn2_risk' \\(called process '{CHILD_ID}'\\)",
    ):
        _build_workflow(
            bpmn_xml=_parent_bpmn(parent_decision="dmn2_risk"),
            dmn_xml=None,
            bpmn_process_id="parent",
            call_activity_resolver=lambda _c: api.CallActivityDefinition(
                CHILD_ID,
                CHILD_BPMN,
                decision_sources={
                    "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
                },
            ),
            call_activity_context=_call_context(),
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
        )


def test_a_decision_id_repeated_in_one_document_is_rejected() -> None:
    import re

    decision = re.search(r"<decision .*?</decision>", RISK_DMN, re.S)
    assert decision is not None
    doubled = RISK_DMN.replace(decision.group(0), decision.group(0) * 2, 1)
    with pytest.raises(api.DecisionResolutionError, match="more than once in one DMN"):
        _build_workflow(
            bpmn_xml=order_bpmn(decisions=("dmn2_risk",)),
            dmn_xml=None,
            bpmn_process_id=PROCESS_ID,
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", doubled)},
        )


def test_a_none_scope_turns_off_the_default_resolver() -> None:
    from m8flow_core.services.decision_sources import active_decision_source_resolver

    def default(_context):
        return None

    api.set_default_decision_source_resolver(default)
    try:
        assert active_decision_source_resolver() is default
        with api.decision_source_resolver_scope(None):
            assert active_decision_source_resolver() is None
        assert active_decision_source_resolver() is default
    finally:
        api.set_default_decision_source_resolver(None)


def _parent_dmn_and_child_sources(parent_dmn: str):
    return _build_workflow(
        bpmn_xml=_parent_bpmn(parent_decision="dmn2_risk"),
        dmn_xml=parent_dmn,
        bpmn_process_id="parent",
        call_activity_resolver=lambda _c: api.CallActivityDefinition(
            CHILD_ID,
            CHILD_BPMN,
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
        ),
        call_activity_context=_call_context(),
    )


def test_parent_single_dmn_cannot_replace_a_child_source() -> None:
    """The parent's DMN loads after the child's sources; it must not replace them."""
    with pytest.raises(
        api.DecisionResolutionError, match="'dmn2_risk'.*more than once"
    ):
        _parent_dmn_and_child_sources(OTHER_RISK_DMN)


def test_parent_single_dmn_may_repeat_the_child_source_document() -> None:
    workflow = _parent_dmn_and_child_sources(RISK_DMN)
    workflow.do_engine_steps()
    assert workflow.completed
    assert workflow.last_task.data["risk_level"] == "high"


def test_single_dmn_cannot_replace_a_registered_source() -> None:
    """Covers a later child's dmn_xml too, which loads through the same function."""
    parser = _RuntimeSpiffBpmnParser(validator=None, use_noop_dmn_engine=False)
    add_decision_sources(
        parser, {"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)}
    )
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        add_single_dmn(parser, OTHER_RISK_DMN.encode("utf-8"), filename="child.dmn")


def _child_dmn_and_parent_sources(parent_dmn: str):
    return _build_workflow(
        bpmn_xml=_parent_bpmn(parent_decision="dmn2_risk"),
        dmn_xml=None,
        bpmn_process_id="parent",
        call_activity_resolver=lambda _c: api.CallActivityDefinition(
            CHILD_ID, CHILD_BPMN, dmn_xml=RISK_DMN
        ),
        call_activity_context=_call_context(),
        decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", parent_dmn)},
    )


def test_child_single_dmn_and_parent_sources_can_share_a_document() -> None:
    """The child's single DMN loads first; the parent's sources may reuse it."""
    workflow = _child_dmn_and_parent_sources(RISK_DMN)
    workflow.do_engine_steps()
    assert workflow.completed
    assert workflow.last_task.data["risk_level"] == "high"


def test_child_single_dmn_and_parent_sources_from_different_documents_fail() -> None:
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        _child_dmn_and_parent_sources(OTHER_RISK_DMN)


CHILD_DISCOUNT_BPMN = order_bpmn(decisions=("dmn2_discount",), process_id=CHILD_ID)


def _share_two_decision_document(*, child_single: bool):
    """Parent and child both use dmn2_discount from BOTH_DMN, which has two
    decisions; one through a single DMN, the other through decision sources."""
    source = {"dmn2_discount": api.DecisionSource("dmn2_discount", BOTH_DMN)}
    child = (
        api.CallActivityDefinition(CHILD_ID, CHILD_DISCOUNT_BPMN, dmn_xml=BOTH_DMN)
        if child_single
        else api.CallActivityDefinition(
            CHILD_ID, CHILD_DISCOUNT_BPMN, decision_sources=source
        )
    )
    return _build_workflow(
        bpmn_xml=_parent_bpmn(parent_decision="dmn2_discount"),
        dmn_xml=None if child_single else BOTH_DMN,
        bpmn_process_id="parent",
        call_activity_resolver=lambda _c: child,
        call_activity_context=_call_context(),
        decision_sources=source if child_single else None,
    )


@pytest.mark.parametrize(
    "child_single", [True, False], ids=["single-dmn-first", "sources-first"]
)
def test_a_shared_two_decision_document_runs_in_either_order(child_single) -> None:
    """Spiff's own parser can't read a document with two decisions; the shared
    decision must keep the single-decision parser whichever path loads first."""
    workflow = _share_two_decision_document(child_single=child_single)
    workflow.do_engine_steps()
    assert workflow.completed
    assert "discount_percent" in workflow.last_task.data


def test_single_dmns_still_replace_each_other_as_before() -> None:
    """Without decision sources, the single-DMN path is unchanged."""
    parser = _RuntimeSpiffBpmnParser(validator=None, use_noop_dmn_engine=False)
    add_single_dmn(parser, RISK_DMN.encode("utf-8"), filename="a.dmn")
    add_single_dmn(parser, BOTH_DMN.encode("utf-8"), filename="b.dmn")
    assert "dmn2_risk" in parser.dmn_parsers


# ------------------------------------------- each process uses its own decisions


def _supply(kind: str, dmn: str = RISK_DMN) -> dict:
    if kind == "sources":
        return {"decision_sources": {"dmn2_risk": api.DecisionSource("dmn2_risk", dmn)}}
    return {"dmn_xml": dmn} if kind == "dmn" else {}


def _bpmn(*processes: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"'
        f' xmlns:spiffworkflow="{SPIFF_NS}" id="d">'
        f"{''.join(processes)}</bpmn:definitions>"
    )


def _process(process_id: str, *steps: tuple[str, str], nested: bool = False) -> str:
    """start -> steps -> end; ids are unique per process. A step is
    ("rule", decision id) or ("call", process id)."""
    start, end = f"{process_id}_start", f"{process_id}_end"
    chain, nodes = [start], []
    for index, (kind, target) in enumerate(steps):
        node_id = f"{process_id}_{index}"
        chain.append(node_id)
        nodes.append(
            _brt(node_id, target)
            if kind == "rule"
            else f'<bpmn:callActivity id="{node_id}" calledElement="{target}"/>'
        )
    chain.append(end)
    flows = "".join(_flow(a, b) for a, b in zip(chain, chain[1:], strict=False))
    body = (
        f'<bpmn:startEvent id="{start}"/>{"".join(nodes)}'
        f'<bpmn:endEvent id="{end}"/>{flows}'
    )
    if nested:
        sub = f"{process_id}_sub"
        body = (
            f'<bpmn:startEvent id="{sub}_start"/><bpmn:subProcess id="{sub}">{body}'
            f'</bpmn:subProcess><bpmn:endEvent id="{sub}_end"/>'
            f"{_flow(f'{sub}_start', sub)}{_flow(sub, f'{sub}_end')}"
        )
    return f'<bpmn:process id="{process_id}" isExecutable="true">{body}</bpmn:process>'


RULE = ("rule", "dmn2_risk")
UNRELATED = _process("unrelated", ("rule", "dmn2_unrelated"))


def _run(root: str, children: dict[str, tuple[str, dict]] | None = None, **supply):
    """Build and run ``root``; return the ids of the tasks whose table ran."""
    children = children or {}

    def resolve(context):
        bpmn, child_supply = children[context.called_element]
        return api.CallActivityDefinition(context.called_element, bpmn, **child_supply)

    workflow = _build_workflow(
        bpmn_xml=root,
        dmn_xml=supply.get("dmn_xml"),
        decision_sources=supply.get("decision_sources"),
        bpmn_process_id="root",
        call_activity_resolver=resolve,
        call_activity_context=_call_context(),
    )
    for task in workflow.get_tasks():
        task.data.update(amount=12000, customer_type="regular")
    ran = {}

    def before(task):
        if type(task.task_spec).__name__ == "BusinessRuleTask":
            task.data.pop("risk_level", None)

    def after(task):
        if type(task.task_spec).__name__ == "BusinessRuleTask":
            ran[task.task_spec.bpmn_id] = task.data.get("risk_level")

    workflow.do_engine_steps(will_complete_task=before, did_complete_task=after)
    assert workflow.completed
    return ran


@pytest.mark.parametrize("child", ["none", "dmn", "sources"])
@pytest.mark.parametrize("parent", ["none", "dmn", "sources"])
def test_parent_and_child_calling_one_decision_id(parent: str, child: str) -> None:
    """Every pairing of what the two supply, for the same decision id."""
    root = _bpmn(_process("root", RULE, ("call", "child")))
    children = {"child": (_bpmn(_process("child", RULE)), _supply(child))}
    if "sources" in (parent, child) and "none" in (parent, child):
        label = "runtime workflow" if parent == "none" else "called process 'child'"
        with pytest.raises(
            api.DecisionResolutionError,
            match=f"No decision source for 'dmn2_risk' \\({label}\\)",
        ):
            _run(root, children, **_supply(parent))
        return
    # Without sources the parent's DMN decides for the whole build, as before.
    expected = None if parent == "none" else "high"
    assert _run(root, children, **_supply(parent)) == {
        "root_0": expected,
        "child_0": expected,
    }


@pytest.mark.parametrize(
    ("parent", "child"),
    [("sources", "sources"), ("sources", "dmn"), ("dmn", "sources")],
)
def test_parent_and_child_with_different_documents_fail(parent, child) -> None:
    root = _bpmn(_process("root", RULE, ("call", "child")))
    children = {
        "child": (_bpmn(_process("child", RULE)), _supply(child, OTHER_RISK_DMN))
    }
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        _run(root, children, **_supply(parent))


@pytest.mark.parametrize("nested", [False, True], ids=["plain", "in-subprocess"])
@pytest.mark.parametrize("bare", ["one", "two"])
def test_sibling_without_sources_never_runs_the_other_ones_table(bare, nested) -> None:
    root = _bpmn(_process("root", ("call", "one"), ("call", "two"), nested=nested))
    children = {
        name: (
            _bpmn(_process(name, RULE, nested=nested)),
            _supply("none" if name == bare else "sources"),
        )
        for name in ("one", "two")
    }
    with pytest.raises(
        api.DecisionResolutionError, match=f"\\(called process '{bare}'\\)"
    ):
        _run(root, children)


def test_grandchild_without_sources_never_runs_the_parents_table() -> None:
    root = _bpmn(_process("root", RULE, ("call", "child")))
    children = {
        "child": (_bpmn(_process("child", ("call", "grandchild"))), {}),
        "grandchild": (_bpmn(_process("grandchild", RULE)), {}),
    }
    with pytest.raises(
        api.DecisionResolutionError, match="called process 'grandchild'"
    ):
        _run(root, children, **_supply("sources"))


def test_child_single_dmn_runs_beside_a_sibling_with_sources() -> None:
    root = _bpmn(_process("root", ("call", "one"), ("call", "two")))
    discount = {
        "decision_sources": {
            "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
        }
    }
    children = {
        "one": (_bpmn(_process("one", RULE)), _supply("dmn")),
        "two": (_bpmn(_process("two")), discount),
    }
    assert _run(root, children) == {"one_0": "high"}


def test_single_dmns_cannot_replace_each_other_in_a_build_with_sources() -> None:
    root = _bpmn(_process("root", *(("call", n) for n in ("one", "two", "three"))))
    children = {
        "one": (_bpmn(_process("one", RULE)), _supply("dmn")),
        "two": (_bpmn(_process("two", RULE)), _supply("dmn", OTHER_RISK_DMN)),
        "three": (_bpmn(_process("three")), {"decision_sources": {}}),
    }
    with pytest.raises(api.DecisionResolutionError, match="more than once"):
        _run(root, children)


def test_processes_that_call_no_decision_need_no_sources() -> None:
    root = _bpmn(_process("root", ("call", "bare"), ("call", "child")))
    children = {
        "bare": (_bpmn(_process("bare")), {}),
        "child": (_bpmn(_process("child", RULE)), _supply("sources")),
    }
    assert _run(root, children) == {"child_0": "high"}


@pytest.mark.parametrize("nested", [False, True], ids=["plain", "in-subprocess"])
def test_unrelated_process_in_a_file_needs_no_source(nested: bool) -> None:
    root = _bpmn(_process("root", RULE, ("call", "child"), nested=nested), UNRELATED)
    child = _bpmn(
        _process("child", RULE, nested=nested),
        UNRELATED.replace("unrelated", "other"),
    )
    ran = _run(root, {"child": (child, _supply("sources"))}, **_supply("sources"))
    assert ran == {"root_0": "high", "child_0": "high"}


@pytest.mark.parametrize("nested", [False, True], ids=["plain", "in-subprocess"])
def test_same_file_process_a_child_calls_is_still_checked(nested: bool) -> None:
    """Its decision must come from the child's file, not the parent's sources."""
    root = _bpmn(_process("root", RULE, ("call", "child")))
    child = _bpmn(
        _process("child", ("call", "helper"), nested=nested), _process("helper", RULE)
    )
    ran = _run(root, {"child": (child, _supply("sources"))}, **_supply("sources"))
    assert ran == {"root_0": "high", "helper_0": "high"}
    with pytest.raises(api.DecisionResolutionError, match="called process 'child'"):
        _run(root, {"child": (child, {})}, **_supply("sources"))


def test_same_file_process_the_root_calls_is_still_checked() -> None:
    root = _bpmn(
        _process("root", ("call", "helper")),
        _process("helper", ("rule", "dmn2_unrelated")),
    )
    with pytest.raises(api.DecisionResolutionError, match="'dmn2_unrelated'"):
        _run(root, **_supply("sources"))


def test_processes_calling_each_other_are_checked_once() -> None:
    from m8flow_core.services.decision_parser import reachable_process_ids

    parser = _RuntimeSpiffBpmnParser(validator=None, use_noop_dmn_engine=False)
    parser.add_bpmn_str(
        _bpmn(
            _process("root", ("call", "child"), ("call", "absent")),
            _process("child", ("call", "root")),
            UNRELATED,
        ).encode()
    )
    assert reachable_process_ids(parser, ["root"]) == ["root", "child"]


def test_decision_in_a_compensation_handler_is_still_checked() -> None:
    handler = _brt("undo", "dmn2_unrelated").replace(
        'id="undo"', 'id="undo" isForCompensation="true"'
    )
    root = _bpmn(
        _process("root", RULE).replace(
            "</bpmn:process>",
            '<bpmn:boundaryEvent id="comp" attachedToRef="root_0" '
            'cancelActivity="false"><bpmn:compensateEventDefinition/>'
            f"</bpmn:boundaryEvent>{handler}"
            '<bpmn:association id="a" sourceRef="comp" targetRef="undo"/>'
            "</bpmn:process>",
        )
    )
    with pytest.raises(
        api.DecisionResolutionError, match="No decision source for 'dmn2_unrelated'"
    ):
        _run(root, **_supply("sources"))


BROKEN_RISK_DMN = re.sub(
    r"<(\w+:)?text>.*?</(\w+:)?text>", "", RISK_DMN, flags=re.DOTALL
)


def _compensated_root() -> str:
    """dmn2_discount, undone by a compensation handler that calls dmn2_risk."""
    handler = _brt("undo", "dmn2_risk").replace(
        'id="undo"', 'id="undo" isForCompensation="true"'
    )
    return _bpmn(
        _process("root", ("rule", "dmn2_discount")).replace(
            "</bpmn:process>",
            '<bpmn:boundaryEvent id="comp" attachedToRef="root_0" '
            'cancelActivity="false"><bpmn:compensateEventDefinition/>'
            f"</bpmn:boundaryEvent>{handler}"
            '<bpmn:association id="a" sourceRef="comp" targetRef="undo"/>'
            "</bpmn:process>",
        )
    )


@pytest.mark.parametrize(
    "place",
    [
        "top",
        "subprocess",
        "called",
        "subprocess-of-called",
        "grandchild",
        "same-file-called",
        "compensation",
    ],
)
@pytest.mark.parametrize("broken", [False, True], ids=["valid", "broken"])
def test_a_broken_table_is_a_core_error_wherever_it_is(place, broken) -> None:
    """Spiff parses these at different times; none may leak its own exception."""
    supply = _supply("sources", BROKEN_RISK_DMN if broken else RISK_DMN)
    calls_child = _bpmn(_process("root", ("call", "child")))
    child = _process("child", RULE)
    root, children, root_supply = {
        "top": (_bpmn(_process("root", RULE)), {}, supply),
        "subprocess": (_bpmn(_process("root", RULE, nested=True)), {}, supply),
        "called": (calls_child, {"child": (_bpmn(child), supply)}, {}),
        "subprocess-of-called": (
            calls_child,
            {"child": (_bpmn(_process("child", RULE, nested=True)), supply)},
            {},
        ),
        "grandchild": (
            calls_child,
            {
                "child": (_bpmn(_process("child", ("call", "grandchild"))), {}),
                "grandchild": (_bpmn(_process("grandchild", RULE)), supply),
            },
            {},
        ),
        "same-file-called": (
            _bpmn(_process("root", ("call", "child")), child),
            {},
            supply,
        ),
        "compensation": (
            _compensated_root(),
            {},
            {
                "decision_sources": {
                    **supply["decision_sources"],
                    "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN),
                }
            },
        ),
    }[place]
    if not broken:
        assert _run(root, children, **root_supply)
        return
    with pytest.raises(
        api.DecisionResolutionError, match="Decision 'dmn2_risk' is invalid"
    ):
        _run(root, children, **root_supply)


@pytest.mark.parametrize("nested", [False, True])
def test_signal_check_reports_a_broken_table_as_a_decision_error(nested: bool) -> None:
    bpmn = _bpmn(
        _process("root", RULE, nested=nested),
        '<bpmn:process id="other"><bpmn:startEvent id="s">'
        '<bpmn:signalEventDefinition signalRef="sig"/></bpmn:startEvent>'
        "</bpmn:process>",
        '<bpmn:signal id="sig" name="sig"/>',
    )
    with pytest.raises(
        api.DecisionResolutionError, match="Decision 'dmn2_risk' is invalid"
    ):
        validate_signal_source(
            bpmn, None, "root", **_supply("sources", BROKEN_RISK_DMN)
        )


@pytest.mark.parametrize("place", ["top", "subprocess", "compensation"])
def test_import_rejects_a_broken_table_wherever_it_is(session: Session, place) -> None:
    tenant, user = _seed(session)
    root = {
        "top": _bpmn(_process("root", RULE)),
        "subprocess": _bpmn(_process("root", RULE, nested=True)),
        "compensation": _compensated_root(),
    }[place]
    sources = dict(_supply("sources", BROKEN_RISK_DMN)["decision_sources"])
    if place == "compensation":
        sources["dmn2_discount"] = api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
    with pytest.raises(
        api.DecisionResolutionError, match="Decision 'dmn2_risk' is invalid"
    ):
        _import(session, tenant, user, root, decision_sources=sources)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("step", ["import", "timers"])
def test_participants_report_a_broken_table_as_a_decision_error(step, nested) -> None:
    sources = _supply("sources", BROKEN_RISK_DMN)["decision_sources"]
    bpmn = _bpmn(_process("root", RULE, nested=nested)).replace(
        "/>",
        "><bpmn:timerEventDefinition><bpmn:timeDate>'2099-01-01T00:00:00+00:00'"
        "</bpmn:timeDate></bpmn:timerEventDefinition></bpmn:startEvent>",
        1,
    )
    bpmn = bpmn.replace(
        "<bpmn:process ",
        '<bpmn:collaboration id="c"><bpmn:participant id="p" processRef="root"/>'
        "</bpmn:collaboration><bpmn:process ",
        1,
    )
    with pytest.raises(
        api.DecisionResolutionError, match="Decision 'dmn2_risk' is invalid"
    ):
        if step == "import":
            _validate_bpmn_source(
                bpmn_xml=bpmn.encode(),
                dmn_xml_text=None,
                participant_ids=["root"],
                decision_sources=sources,
            )
        else:
            definition = SimpleNamespace(
                source_bpmn_xml=bpmn,
                source_dmn_xml=None,
                collaboration_metadata={"executable_process_ids": ["root"]},
                **{_IMPORT_SOURCES_ATTRIBUTE: sources},
            )
            _collect_timer_start_payloads_for_definition(definition)


def test_a_broken_single_dmn_keeps_its_existing_error() -> None:
    with pytest.raises(SpiffValidationException):
        _run(_bpmn(_process("root", RULE, nested=True)), dmn_xml=BROKEN_RISK_DMN)


def test_rule_task_without_a_decision_id_keeps_the_no_op_engine() -> None:
    root = _bpmn(_process("root", RULE)).replace(
        "<spiffworkflow:calledDecisionId>dmn2_risk</spiffworkflow:calledDecisionId>",
        "",
    )
    assert _run(root) == {"root_0": None}


# ------------------------------------------------------- import, start, resolver


@pytest.mark.parametrize(
    "variant",
    [{}, {"signal": True}, {"timer_start": True}],
    ids=["plain", "with-signal", "with-timer-start"],
)
def test_import_with_sources_then_start_through_resolver(
    session: Session, variant
) -> None:
    tenant, user = _seed(session)
    definition = _import(
        session,
        tenant,
        user,
        order_bpmn(**variant),
        decision_sources=two_file_sources(),
    )
    contexts: list[api.DecisionResolutionContext] = []

    def resolver(context):
        contexts.append(context)
        return two_file_sources()

    if variant.get("timer_start"):
        return  # timer starts are driven by the scheduler; import is the check
    with api.decision_source_resolver_scope(resolver):
        instance = _start(session, tenant, user, definition)
    assert instance.status == api.ProcessInstanceStatus.complete
    data = _data(instance)
    assert (data["discount_percent"], data["risk_level"]) == (15, "low")
    assert contexts[0].tenant_id == tenant.id
    assert contexts[0].process_model_identifier == "rules/order-rules"
    assert contexts[0].bpmn_version_control_identifier == "1:1"
    assert contexts[0].called_decision_ids == frozenset({"dmn2_discount", "dmn2_risk"})
    assert contexts[0].bpmn_xml == definition.source_bpmn_xml
    assert contexts[0].session is session


def test_import_sources_do_not_outlive_the_import(session: Session) -> None:
    """A start in the import's session asks the resolver, like any other start."""
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), decision_sources=two_file_sources()
    )
    reloaded = session.get(type(definition), definition.id)
    assert reloaded is definition  # the identity map hands back the same object
    assert not hasattr(definition, "_m8f_import_decision_sources")
    assert not hasattr(definition, "_m8f_import_session")
    calls: list[api.DecisionResolutionContext] = []

    def resolver(context):
        calls.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        instance = _start(session, tenant, user, definition)
    assert len(calls) == 1
    assert _data(instance)["discount_percent"] == 15


@pytest.mark.parametrize(
    "resolver",
    [None, lambda _context: None],
    ids=["no-resolver", "resolver-returns-none"],
)
def test_definition_imported_with_sources_never_skips_its_rules(
    session: Session, resolver
) -> None:
    """Without sources at start, the rules fail loudly instead of running as no-ops."""
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), decision_sources=two_file_sources()
    )
    assert definition.properties_json["__m8f_decision_sources"] == [
        "dmn2_discount",
        "dmn2_risk",
    ]
    with (
        api.decision_source_resolver_scope(resolver),
        pytest.raises(api.DecisionResolutionError, match="dmn2_discount, dmn2_risk"),
    ):
        _start(session, tenant, user, definition)


def test_reimport_without_sources_keeps_the_marker(session: Session) -> None:
    """A re-import from a process without a resolver can't turn rules into no-ops."""
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    _import(session, tenant, user, bpmn, decision_sources=two_file_sources())
    definition = _import(session, tenant, user, bpmn)
    assert definition.properties_json["__m8f_decision_sources"] == [
        "dmn2_discount",
        "dmn2_risk",
    ]
    with pytest.raises(api.DecisionResolutionError, match="no decision source"):
        _start(session, tenant, user, definition)


def test_reimport_with_properties_keeps_the_marker(session: Session) -> None:
    """Host properties replace the stored ones, but never the core-owned marker."""
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    _import(session, tenant, user, bpmn, decision_sources=two_file_sources())
    definition = _import(
        session, tenant, user, bpmn, properties_json={"host_setting": 1}
    )
    assert definition.properties_json["host_setting"] == 1
    assert definition.properties_json["__m8f_decision_sources"] == [
        "dmn2_discount",
        "dmn2_risk",
    ]
    with pytest.raises(api.DecisionResolutionError, match="no decision source"):
        _start(session, tenant, user, definition)


def test_host_properties_cannot_set_the_marker(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(
        session,
        tenant,
        user,
        order_bpmn(),
        properties_json={"__m8f_decision_sources": ["dmn2_discount"]},
    )
    assert "__m8f_decision_sources" not in definition.properties_json


def test_reimport_with_a_single_dmn_returns_to_todays_path(session: Session) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn(decisions=("dmn2_discount",))
    sources = {"dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)}
    _import(session, tenant, user, bpmn, decision_sources=sources)
    definition = _import(session, tenant, user, bpmn, source_dmn_xml=DISCOUNT_DMN)
    assert "__m8f_decision_sources" not in definition.properties_json
    instance = _start(session, tenant, user, definition)
    assert _data(instance)["discount_percent"] == 15


def test_import_without_sources_keeps_todays_behaviour(session: Session) -> None:
    """Import still passes, and the start fails with today's error."""
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), source_dmn_xml=DISCOUNT_DMN
    )
    with pytest.raises(Exception, match="No DMN Diagram available"):
        _start(session, tenant, user, definition)


def test_resolver_returning_none_keeps_todays_behaviour(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(session, tenant, user, order_bpmn())
    with api.decision_source_resolver_scope(lambda _context: None):
        instance = _start(session, tenant, user, definition)
    assert instance.status == api.ProcessInstanceStatus.complete
    assert "discount_percent" not in _data(instance)


def test_import_rejects_sources_missing_a_called_decision(session: Session) -> None:
    tenant, user = _seed(session)
    with pytest.raises(api.DecisionResolutionError, match="dmn2_risk"):
        _import(
            session,
            tenant,
            user,
            order_bpmn(),
            decision_sources={
                "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
            },
        )


def test_parent_with_a_call_activity_imports_with_sources(session: Session) -> None:
    """The called process lives in another definition, so import can't resolve
    it; checking the parent's own decisions must not require it."""
    tenant, user = _seed(session)
    definition = _import(
        session,
        tenant,
        user,
        _parent_bpmn(),
        decision_sources={
            "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)
        },
    )
    assert definition.id is not None


def test_call_activity_import_still_checks_the_parent_decisions(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    with pytest.raises(api.DecisionResolutionError, match="dmn2_discount"):
        _import(
            session,
            tenant,
            user,
            _parent_bpmn(),
            decision_sources={"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)},
        )


def test_resolver_errors_are_reported_as_decision_errors(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(session, tenant, user, order_bpmn())

    def broken(_context):
        raise RuntimeError("library store is down")

    with (
        api.decision_source_resolver_scope(broken),
        pytest.raises(api.DecisionResolutionError, match="library store is down"),
    ):
        _start(session, tenant, user, definition)


def test_default_resolver_can_be_installed_and_removed(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(session, tenant, user, order_bpmn())
    api.set_default_decision_source_resolver(lambda _context: two_file_sources())
    try:
        instance = _start(session, tenant, user, definition)
    finally:
        api.set_default_decision_source_resolver(None)
    assert _data(instance)["risk_level"] == "low"


def test_called_decision_ids_reads_every_business_rule_task() -> None:
    assert api.called_decision_ids(order_bpmn()) == frozenset(
        {"dmn2_discount", "dmn2_risk"}
    )
    assert api.called_decision_ids(b"<not-xml") == frozenset()
    assert api.called_decision_ids(None) == frozenset()


# --------------------------------------------------------- guard for new paths

_PARSER_HOOK_EXEMPT = {
    # Reads process ids only; never builds a spec, so it needs no decisions.
    ("workflow_runtime.py", "_select_process_identifier"),
}


def test_every_runtime_parser_construction_can_receive_decision_sources() -> None:
    """A new place that builds specs must thread decision sources through."""
    services = Path(__file__).parents[1] / "src" / "m8flow_core" / "services"
    offenders = []
    for path in sorted(services.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for function in ast.walk(tree):
            if not isinstance(function, ast.FunctionDef):
                continue
            source = ast.get_source_segment(path.read_text(encoding="utf-8"), function)
            if source is None or "_RuntimeSpiffBpmnParser(" not in source:
                continue
            if (path.name, function.name) in _PARSER_HOOK_EXEMPT:
                continue
            if "add_decision_sources" not in source:
                offenders.append(f"{path.name}:{function.name}")
    assert offenders == []


def test_timer_start_import_uses_the_explicit_sources(session: Session) -> None:
    """Import preflights timer starts on a temporary definition; it must see the
    explicit sources, not fall back to the single stored DMN."""
    tenant, user = _seed(session)
    definition = _import(
        session,
        tenant,
        user,
        order_bpmn(timer_start=True),
        source_dmn_xml=DISCOUNT_DMN,
        decision_sources=two_file_sources(),
    )
    assert definition.id is not None


def test_import_preflight_gives_the_resolver_a_session(session: Session) -> None:
    """A host that relies on its resolver alone at import still gets the session."""
    tenant, user = _seed(session)
    sessions: list[object] = []

    def resolver(context):
        sessions.append(context.session)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        _import(session, tenant, user, order_bpmn(timer_start=True))
    assert sessions
    assert all(s is session for s in sessions)


def test_resolver_only_import_is_marked_and_never_skips_its_rules(
    session: Session,
) -> None:
    """Sources a resolver supplies at import are treated like explicit ones."""
    tenant, user = _seed(session)
    contexts: list[api.DecisionResolutionContext] = []

    def resolver(context):
        contexts.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        definition = _import(session, tenant, user, order_bpmn())
    assert contexts[0].process_definition_id is None
    assert contexts[0].process_model_identifier == "rules/order-rules"
    assert contexts[0].called_decision_ids == frozenset({"dmn2_discount", "dmn2_risk"})
    assert definition.properties_json["__m8f_decision_sources"] == [
        "dmn2_discount",
        "dmn2_risk",
    ]
    with pytest.raises(api.DecisionResolutionError, match="no decision source"):
        _start(session, tenant, user, definition)


def test_resolver_only_import_validates_the_sources(session: Session) -> None:
    """A resolver missing a called decision fails the import, not the first start."""
    tenant, user = _seed(session)
    partial = {"dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN)}
    with (
        api.decision_source_resolver_scope(lambda _context: partial),
        pytest.raises(api.DecisionResolutionError, match="dmn2_risk"),
    ):
        _import(session, tenant, user, order_bpmn())


def test_resolver_is_not_asked_when_the_bpmn_calls_no_decisions(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    calls: list[object] = []

    def resolver(context):
        calls.append(context)
        return None

    bpmn = (
        order_bpmn()
        .replace("businessRuleTask", "task")
        .replace("calledDecisionId", "data-unused")
    )
    with api.decision_source_resolver_scope(resolver):
        definition = _import(session, tenant, user, bpmn)
    assert calls == []
    assert "__m8f_decision_sources" not in definition.properties_json


def test_signal_registration_skips_definitions_without_signals(
    session: Session,
) -> None:
    """A marked definition without signals never asks for sources there."""
    from m8flow_core.services.signal_registry import _register_definition_starts

    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), decision_sources=two_file_sources()
    )
    calls: list[object] = []

    def resolver(context):
        calls.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        _register_definition_starts(session, definition, datetime.now(UTC))
    assert calls == []
    # Without a resolver, the same call doesn't fail on the marker either.
    _register_definition_starts(session, definition, datetime.now(UTC))


def _created_instance(session: Session, tenant, user, definition):
    from m8flow_core.models.bpmn_process import BpmnProcessModel

    process = BpmnProcessModel(
        m8f_tenant_id=tenant.id,
        bpmn_process_definition_id=definition.id,
        properties_json={},
        json_data_hash="uninitialized",
    )
    session.add(process)
    session.flush()
    return api.execute_command(
        session,
        api.CreateProcessInstanceCommand(
            tenant.id,
            "rules/order-rules",
            "Order rules",
            user.id,
            definition.id,
            process.id,
        ),
    )


def _initialize(session: Session, tenant, instance, bpmn: str, **kwargs):
    return api.execute_command(
        session,
        api.InitializeProcessInstanceWorkflowCommand(
            tenant.id, instance.id, bpmn, **kwargs
        ),
    )


@pytest.mark.parametrize(
    "resolver",
    [None, lambda _context: None],
    ids=["no-resolver", "resolver-returns-none"],
)
def test_workflow_command_never_skips_a_marked_definitions_rules(
    session: Session, resolver
) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    definition = _import(
        session, tenant, user, bpmn, decision_sources=two_file_sources()
    )
    instance = _created_instance(session, tenant, user, definition)
    with (
        api.decision_source_resolver_scope(resolver),
        pytest.raises(api.DecisionResolutionError, match="dmn2_discount, dmn2_risk"),
    ):
        _initialize(session, tenant, instance, bpmn)


def test_workflow_command_asks_the_resolver_for_the_instances_definition(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    definition = _import(
        session, tenant, user, bpmn, decision_sources=two_file_sources()
    )
    instance = _created_instance(session, tenant, user, definition)
    contexts: list[api.DecisionResolutionContext] = []

    def resolver(context):
        contexts.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        instance = _initialize(session, tenant, instance, bpmn)
    assert [c.process_definition_id for c in contexts] == [definition.id]
    data = _data(instance)
    assert (data["discount_percent"], data["risk_level"]) == (15, "low")


def _never_asked(_context):
    raise AssertionError("the resolver must not be asked")


@pytest.mark.parametrize("resolver", [None, _never_asked], ids=["none", "installed"])
def test_workflow_command_runs_the_callers_dmn(session: Session, resolver) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn(decisions=("dmn2_risk",))
    definition = _import(session, tenant, user, bpmn)
    instance = _created_instance(session, tenant, user, definition)
    callers_dmn = RISK_DMN.replace('"low"', '"from-caller"')
    assert callers_dmn != RISK_DMN
    with api.decision_source_resolver_scope(resolver):
        instance = _initialize(session, tenant, instance, bpmn, dmn_xml=callers_dmn)
    assert _data(instance)["risk_level"] == "from-caller"


@pytest.mark.parametrize("resolver", [None, _never_asked], ids=["none", "installed"])
def test_workflow_command_rejects_a_dmn_for_a_definition_with_sources(
    session: Session, resolver
) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    definition = _import(
        session, tenant, user, bpmn, decision_sources=two_file_sources()
    )
    instance = _created_instance(session, tenant, user, definition)
    with (
        api.decision_source_resolver_scope(resolver),
        pytest.raises(api.DecisionResolutionError, match="pass decision_sources"),
    ):
        _initialize(session, tenant, instance, bpmn, dmn_xml=RISK_DMN)
    assert instance.workflow_state_json is None


def test_workflow_command_rejects_a_dmn_together_with_sources(session: Session) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    definition = _import(session, tenant, user, bpmn)
    instance = _created_instance(session, tenant, user, definition)
    with pytest.raises(api.DecisionResolutionError, match="not both"):
        _initialize(
            session,
            tenant,
            instance,
            bpmn,
            dmn_xml=RISK_DMN,
            decision_sources=two_file_sources(),
        )
    assert instance.workflow_state_json is None


def test_workflow_command_accepts_explicit_sources(session: Session) -> None:
    tenant, user = _seed(session)
    bpmn = order_bpmn()
    definition = _import(session, tenant, user, bpmn)
    instance = _created_instance(session, tenant, user, definition)
    instance = _initialize(
        session, tenant, instance, bpmn, decision_sources=two_file_sources()
    )
    assert _data(instance)["risk_level"] == "low"


@pytest.mark.parametrize("marked", [False, True], ids=["plain", "with-sources"])
def test_start_from_definition_prefers_sources_to_its_stored_dmn(
    session: Session, marked
) -> None:
    """A stored DMN isn't a caller's choice, so the resolver still decides."""
    tenant, user = _seed(session)
    stored = RISK_DMN.replace('"low"', '"from-stored"')
    assert stored != RISK_DMN
    sources = {"dmn2_risk": api.DecisionSource("dmn2_risk", RISK_DMN)}
    definition = _import(
        session,
        tenant,
        user,
        order_bpmn(decisions=("dmn2_risk",)),
        source_dmn_xml=stored,
        decision_sources=sources if marked else None,
    )
    with api.decision_source_resolver_scope(lambda _context: sources):
        instance = _start(session, tenant, user, definition)
    assert _data(instance)["risk_level"] == "low"
    if marked:
        with pytest.raises(api.DecisionResolutionError, match="no decision source"):
            _start(session, tenant, user, definition)
    else:
        instance = _start(session, tenant, user, definition)
        assert _data(instance)["risk_level"] == "from-stored"


def test_start_from_definition_asks_the_resolver_once(session: Session) -> None:
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), decision_sources=two_file_sources()
    )
    calls: list[object] = []

    def resolver(context):
        calls.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        _start(session, tenant, user, definition)
    assert len(calls) == 1


def test_signal_start_registration_never_asks_for_decision_sources(
    session: Session,
) -> None:
    """Registering a signal start reads only signals, so no resolver is needed."""
    from sqlalchemy import select

    from m8flow_core.models.signals import SignalSubscriptionModel
    from m8flow_core.services.signal_registry import _register_definition_starts

    tenant, user = _seed(session)
    bpmn = order_bpmn(signal=True).replace(
        '<bpmn:startEvent id="start"/>',
        '<bpmn:startEvent id="start">'
        '<bpmn:signalEventDefinition signalRef="sig"/></bpmn:startEvent>',
    )
    definition = _import(
        session, tenant, user, bpmn, decision_sources=two_file_sources()
    )
    calls: list[object] = []

    def resolver(context):
        calls.append(context)
        return two_file_sources()

    with api.decision_source_resolver_scope(resolver):
        _register_definition_starts(session, definition, datetime.now(UTC))
    assert calls == []
    # Without a resolver, the marked definition still registers its start.
    _register_definition_starts(session, definition, datetime.now(UTC))
    session.flush()
    starts = session.scalars(
        select(SignalSubscriptionModel).where(
            SignalSubscriptionModel.definition_id == definition.id,
            SignalSubscriptionModel.kind == "start",
        )
    ).all()
    assert [s.signal_name for s in starts] == ["order_decided"]


@pytest.mark.parametrize(
    "dmn_xml", [None, "", b"", 42], ids=["none", "empty", "empty-bytes", "int"]
)
def test_a_source_without_a_dmn_document_fails_clearly(dmn_xml) -> None:
    """For example a resolver reading an empty database column."""
    from m8flow_core.services.decision_sources import normalize_decision_sources

    source = api.DecisionSource("dmn2_risk", dmn_xml)
    with pytest.raises(api.DecisionResolutionError, match="has no DMN document"):
        normalize_decision_sources({"dmn2_risk": source})


def _risk_dmn_without_table_id() -> str:
    import re

    return re.sub(r'<decisionTable id="[^"]*"', "<decisionTable", RISK_DMN, count=1)


def test_a_bad_table_from_sources_raises_a_core_error_at_build() -> None:
    """A resolver can return a different, broken table after import."""
    sources = {
        "dmn2_discount": api.DecisionSource("dmn2_discount", DISCOUNT_DMN),
        "dmn2_risk": api.DecisionSource("dmn2_risk", _risk_dmn_without_table_id()),
    }
    with pytest.raises(api.DecisionResolutionError, match="'dmn2_risk' is invalid"):
        _build_workflow(
            bpmn_xml=order_bpmn(),
            dmn_xml=None,
            bpmn_process_id=None,
            decision_sources=sources,
        )


def test_a_bad_table_from_the_resolver_fails_the_start_with_a_core_error(
    session: Session,
) -> None:
    tenant, user = _seed(session)
    definition = _import(
        session, tenant, user, order_bpmn(), decision_sources=two_file_sources()
    )
    broken = {
        **two_file_sources(),
        "dmn2_risk": api.DecisionSource("dmn2_risk", _risk_dmn_without_table_id()),
    }
    with (
        api.decision_source_resolver_scope(lambda _context: broken),
        pytest.raises(api.BpmnCoreError, match="'dmn2_risk' is invalid"),
    ):
        _start(session, tenant, user, definition)


def test_import_rejects_a_bad_table_with_a_core_error(session: Session) -> None:
    tenant, user = _seed(session)
    broken = {
        **two_file_sources(),
        "dmn2_risk": api.DecisionSource("dmn2_risk", _risk_dmn_without_table_id()),
    }
    with pytest.raises(api.BpmnCoreError, match="dmn2_risk"):
        _import(session, tenant, user, order_bpmn(), decision_sources=broken)
