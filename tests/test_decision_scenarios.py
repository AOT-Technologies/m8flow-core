#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Sample workflows and edge cases for decision sources.

The BPMN files in ``fixtures/decisions/scenarios`` are plain, Designer-shaped
models that can also be uploaded by hand: a single DMN, several DMNs, nested
embedded subprocesses, parallel branches, repeated and multi-instance calls, a
call activity and an event subprocess.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _build_workflow,
    _restore_workflow,
)

DECISIONS = Path(__file__).with_name("fixtures") / "decisions"
SCENARIOS = DECISIONS / "scenarios"
DISCOUNT_DMN = (DECISIONS / "discount.dmn").read_text(encoding="utf-8")
RISK_DMN = (DECISIONS / "risk.dmn").read_text(encoding="utf-8")
BOTH_DMN = (DECISIONS / "order-rules.dmn").read_text(encoding="utf-8")
DMN13 = "https://www.omg.org/spec/DMN/20191111/MODEL/"
DMN12 = "http://www.omg.org/spec/DMN/20180521/MODEL/"


def scenario(name: str, *, amount: int = 1500, customer: str = "gold") -> str:
    xml = (SCENARIOS / name).read_text(encoding="utf-8")
    return xml.replace(
        'amount = 1500\ncustomer_type = "gold"',
        f"amount = {amount}\ncustomer_type = {customer!r}",
    )


def process_id(bpmn: str) -> str:
    match = re.search(r'<bpmn:process id="([^"]+)"', bpmn)
    assert match
    return match.group(1)


def source(decision_id: str, dmn: str, file_name: str | None = None):
    return api.DecisionSource(decision_id, dmn, file_name=file_name)


def two_files(*ids: str) -> dict[str, api.DecisionSource]:
    files = {"dmn2_discount": (DISCOUNT_DMN, "discount.dmn")}
    files["dmn2_risk"] = (RISK_DMN, "risk.dmn")
    wanted = ids or ("dmn2_discount", "dmn2_risk")
    return {d: source(d, *files[d]) for d in wanted}


def one_file(*ids: str) -> dict[str, api.DecisionSource]:
    wanted = ids or ("dmn2_discount", "dmn2_risk")
    return {d: source(d, BOTH_DMN, "order-rules.dmn") for d in wanted}


def run(bpmn: str, sources=None, *, dmn_xml=None, **kwargs):
    workflow = _build_workflow(
        bpmn_xml=bpmn,
        dmn_xml=dmn_xml,
        bpmn_process_id=process_id(bpmn),
        decision_sources=sources,
        **kwargs,
    )
    # run_all, as core's runtime does: plain do_engine_steps() does not deliver
    # an error thrown in a subprocess to an event subprocess.
    workflow.run_all(halt_on_manual=True)
    return workflow


def complete_ready(workflow, bpmn_id: str) -> None:
    for task in workflow.get_tasks(state=TaskState.READY):
        if task.task_spec.bpmn_id == bpmn_id:
            task.run()
    workflow.do_engine_steps()


def outputs(workflow) -> tuple:
    data = workflow.last_task.data
    return data.get("discount_percent"), data.get("risk_level")


def call_context() -> api.CallActivityContext:
    return api.CallActivityContext(
        tenant_id="t",
        called_element="",
        parent_process_instance_id=None,
        parent_process_definition_id=None,
    )


# ------------------------------------------------------------ sample workflows


def test_single_dmn_runs_on_todays_path_without_sources() -> None:
    workflow = run(scenario("single.bpmn"), dmn_xml=DISCOUNT_DMN)
    assert workflow.completed
    assert outputs(workflow) == (15, None)


def test_single_dmn_gives_the_same_result_through_sources() -> None:
    workflow = run(scenario("single.bpmn"), two_files("dmn2_discount"))
    assert workflow.completed
    assert outputs(workflow) == (15, None)


@pytest.mark.parametrize(
    "sources", [two_files, one_file], ids=["two-files", "one-file"]
)
@pytest.mark.parametrize(
    ("amount", "customer", "expected"),
    [
        (1500, "gold", (15, "low")),
        (2500, "new", (0, "medium")),
        (12000, "regular", (5, "high")),
    ],
)
def test_multi_dmn(sources, amount, customer, expected) -> None:
    workflow = run(scenario("multi.bpmn", amount=amount, customer=customer), sources())
    assert workflow.completed
    assert outputs(workflow) == expected


def test_second_decision_of_one_file_alone() -> None:
    bpmn = scenario("single.bpmn").replace("dmn2_discount", "dmn2_risk")
    workflow = run(bpmn, one_file("dmn2_risk"))
    assert workflow.completed
    assert outputs(workflow) == (None, "low")


@pytest.mark.parametrize(
    "sources", [two_files, one_file], ids=["two-files", "one-file"]
)
def test_nested_subprocess_waits_restores_and_finishes(sources) -> None:
    workflow = run(
        scenario("subprocess.bpmn", amount=12000, customer="regular"), sources()
    )
    assert not workflow.completed  # waiting on the review task inside the subprocess
    restored = _restore_workflow(_WORKFLOW_SERIALIZER.serialize_json(workflow))
    complete_ready(restored, "review")
    assert restored.completed
    assert outputs(restored) == (5, "high")


def test_parallel_branches_each_run_their_decision() -> None:
    workflow = run(scenario("parallel.bpmn"), two_files())
    assert workflow.completed
    assert outputs(workflow) == (15, "low")


def test_same_decision_called_repeatedly_and_multi_instance() -> None:
    workflow = run(
        scenario("repeat.bpmn", amount=2500, customer="new"), two_files("dmn2_risk")
    )
    assert workflow.completed
    assert workflow.last_task.data["risk_level"] == "medium"
    runs = [
        t
        for t in workflow.get_tasks(state=TaskState.COMPLETED)
        if t.task_spec.bpmn_id in {"risk_first", "risk_again", "decide_risk_each"}
    ]
    assert len(runs) >= 5  # two plain calls + three loop iterations


def test_event_subprocess_runs_its_decision() -> None:
    workflow = run(scenario("event-subprocess.bpmn"), two_files())
    assert workflow.completed
    assert outputs(workflow) == (15, "low")


@pytest.mark.parametrize(
    "parent_sources",
    [lambda: two_files("dmn2_discount"), lambda: None],
    ids=["parent-with-sources", "parent-on-todays-path"],
)
def test_call_activity_child_with_its_own_sources(parent_sources) -> None:
    child = scenario("child.bpmn")

    def resolver(_context):
        return api.CallActivityDefinition(
            process_id="dmn_child",
            bpmn_xml=child,
            decision_sources=two_files("dmn2_risk"),
        )

    parent_dmn = None if parent_sources() else DISCOUNT_DMN
    workflow = run(
        scenario("parent.bpmn"),
        parent_sources(),
        dmn_xml=parent_dmn,
        call_activity_resolver=resolver,
        call_activity_context=call_context(),
    )
    assert workflow.completed
    assert outputs(workflow) == (15, "low")


def test_two_children_share_one_decision() -> None:
    """Two different called processes use the same decision from one document."""
    parent = (
        scenario("parent.bpmn")
        .replace(
            'targetRef="end" />',
            'targetRef="call_child2" />',
            1,
        )
        .replace(
            '<bpmn:endEvent id="end" />',
            '<bpmn:callActivity id="call_child2" calledElement="dmn_child2" />'
            '<bpmn:endEvent id="end" />'
            '<bpmn:sequenceFlow id="Flow_call_child2_end" sourceRef="call_child2" '
            'targetRef="end" />',
        )
    )
    child = scenario("child.bpmn")

    def resolver(context):
        return api.CallActivityDefinition(
            process_id=context.called_element,
            bpmn_xml=child.replace("dmn_child", context.called_element),
            decision_sources=two_files("dmn2_risk"),
        )

    workflow = run(
        parent,
        two_files("dmn2_discount"),
        call_activity_resolver=resolver,
        call_activity_context=call_context(),
    )
    assert workflow.completed
    assert outputs(workflow) == (15, "low")


# -------------------------------------------------------- import and start


def _seed(session: Session):
    tenant = M8flowTenantModel(id="scn-tenant", name="Scenarios", slug="scn-tenant")
    user = UserModel(
        username="scn",
        email="scn@example.com",
        service="http://localhost/realms/scn-tenant",
        service_id="scn",
        display_name="Scenarios",
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    return tenant, user


def _import_and_start(session, bpmn, sources, *, dmn_xml=None):
    tenant, user = _seed(session)
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier=f"scenarios/{process_id(bpmn)}",
            user_id=user.id,
            source_bpmn_xml=bpmn,
            source_dmn_xml=dmn_xml,
            bpmn_version_control_type="m8flow_release",
            bpmn_version_control_identifier="1:1",
            decision_sources=sources,
        ),
    )
    # A later request: only the resolver can supply the sources now.
    if hasattr(definition, "_m8f_import_decision_sources"):
        delattr(definition, "_m8f_import_decision_sources")
    with api.decision_source_resolver_scope(lambda _context: sources):
        instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )
    return instance, json.loads(instance.workflow_state_json)["data"]


@pytest.mark.parametrize(
    ("name", "sources", "expected"),
    [
        ("single.bpmn", None, (15, None)),
        ("single.bpmn", two_files("dmn2_discount"), (15, None)),
        ("multi.bpmn", two_files(), (15, "low")),
        ("multi.bpmn", one_file(), (15, "low")),
        ("parallel.bpmn", two_files(), (15, "low")),
        ("repeat.bpmn", two_files("dmn2_risk"), (None, "low")),
        ("event-subprocess.bpmn", two_files(), (15, "low")),
    ],
    ids=[
        "single-today",
        "single-sources",
        "multi-2",
        "multi-1",
        "parallel",
        "repeat",
        "event-sub",
    ],
)
def test_import_and_start(session: Session, name, sources, expected) -> None:
    dmn_xml = DISCOUNT_DMN if sources is None else None
    instance, data = _import_and_start(
        session, scenario(name), sources, dmn_xml=dmn_xml
    )
    assert instance.status == api.ProcessInstanceStatus.complete
    assert (data.get("discount_percent"), data.get("risk_level")) == expected


def test_import_and_start_subprocess_waits_on_its_user_task(session: Session) -> None:
    instance, data = _import_and_start(
        session, scenario("subprocess.bpmn"), two_files()
    )
    assert instance.status not in {
        api.ProcessInstanceStatus.complete,
        api.ProcessInstanceStatus.error,
    }
    assert "discount_percent" not in data  # decisions run after the review


# ------------------------------------------------------------------ edge cases


def test_dmn_1_2_namespace_is_accepted() -> None:
    dmn = DISCOUNT_DMN.replace(DMN13, DMN12)
    workflow = run(
        scenario("single.bpmn"), {"dmn2_discount": source("dmn2_discount", dmn)}
    )
    assert outputs(workflow) == (15, None)


def test_prefixed_dmn_elements_are_accepted() -> None:
    dmn = re.sub(
        r"<(/?)(definitions|decision|decisionTable|input|inputExpression|text|output"
        r"|rule|inputEntry|outputEntry|description)\b",
        r"<\1dmn:\2",
        DISCOUNT_DMN.replace(f'xmlns="{DMN13}"', f'xmlns:dmn="{DMN13}"'),
    )
    workflow = run(
        scenario("single.bpmn"), {"dmn2_discount": source("dmn2_discount", dmn)}
    )
    assert outputs(workflow) == (15, None)


def test_called_decision_id_with_surrounding_whitespace() -> None:
    bpmn = scenario("single.bpmn").replace(
        ">dmn2_discount<", ">\n          dmn2_discount\n        <"
    )
    workflow = run(bpmn, two_files("dmn2_discount"))
    assert outputs(workflow) == (15, None)


def test_extra_sources_that_are_never_called_are_harmless() -> None:
    workflow = run(scenario("single.bpmn"), two_files())
    assert outputs(workflow) == (15, None)


def test_sources_for_a_model_without_business_rule_tasks() -> None:
    bpmn = re.sub(
        r'<bpmn:businessRuleTask id="decide_risk".*?</bpmn:businessRuleTask>',
        '<bpmn:scriptTask id="decide_risk"><bpmn:script>pass</bpmn:script>'
        "</bpmn:scriptTask>",
        scenario("child.bpmn"),
        flags=re.S,
    )
    assert run(bpmn, two_files()).completed


def test_no_dmn_and_no_sources_keeps_the_no_op_engine() -> None:
    workflow = run(scenario("multi.bpmn"))
    assert workflow.completed
    assert outputs(workflow) == (None, None)


def test_two_decisions_with_the_same_name_in_different_files() -> None:
    risk = RISK_DMN.replace('name="Order risk"', 'name="Rules"')
    discount = DISCOUNT_DMN.replace('name="Order discount"', 'name="Rules"')
    sources = {
        "dmn2_discount": source("dmn2_discount", discount, "a.dmn"),
        "dmn2_risk": source("dmn2_risk", risk, "b.dmn"),
    }
    assert outputs(run(scenario("multi.bpmn"), sources)) == (15, "low")


def test_collect_hit_policy_returns_every_match() -> None:
    dmn = (
        f'<definitions xmlns="{DMN13}" id="d" name="tags" namespace="x">'
        '<decision id="tags" name="Tags"><decisionTable id="t" hitPolicy="COLLECT">'
        '<input id="i"><inputExpression id="e" typeRef="number"><text>amount</text>'
        '</inputExpression></input><output id="o" name="tag" typeRef="string"/>'
        '<rule id="r1"><inputEntry id="a"><text>&gt; 1000</text></inputEntry>'
        '<outputEntry id="b"><text>"big"</text></outputEntry></rule>'
        '<rule id="r2"><inputEntry id="c"><text></text></inputEntry>'
        '<outputEntry id="d2"><text>"any"</text></outputEntry></rule>'
        "</decisionTable></decision></definitions>"
    )
    bpmn = scenario("single.bpmn").replace("dmn2_discount", "tags")
    workflow = run(bpmn, {"tags": source("tags", dmn)})
    assert workflow.completed
    assert workflow.last_task.data["tag"] == ["big", "any"]


def test_no_matching_rule_leaves_the_output_unset() -> None:
    bpmn = scenario("single.bpmn", customer="new", amount=10)
    dmn = re.sub(
        r'<rule id="Rule_dmn2_discount_4">.*?</rule>', "", DISCOUNT_DMN, flags=re.S
    )
    workflow = run(bpmn, {"dmn2_discount": source("dmn2_discount", dmn)})
    assert workflow.completed
    assert "discount_percent" not in workflow.last_task.data


def _drd(dmn: str) -> str:
    return dmn.replace(
        '<decision id="dmn2_discount" name="Order discount">',
        '<decision id="dmn2_discount" name="Order discount">'
        '<informationRequirement id="ir"><requiredDecision href="#dmn2_risk"/>'
        "</informationRequirement>",
    )


def _literal(dmn: str) -> str:
    return re.sub(
        r"<decisionTable.*?</decisionTable>",
        '<literalExpression id="lit"><text>15</text></literalExpression>',
        dmn,
        flags=re.S,
    )


@pytest.mark.parametrize(
    ("sources", "message"),
    [
        (lambda: {}, "No decision source for 'dmn2_discount'"),
        (
            lambda: {"dmn2_discount": source("dmn2_discount", RISK_DMN, "risk.dmn")},
            "'dmn2_discount' is not defined in risk.dmn",
        ),
        (
            lambda: {
                "dmn2_discount": source("dmn2_discount", "<definitions", "bad.dmn")
            },
            "bad.dmn is not well-formed XML",
        ),
        (
            lambda: {"dmn2_discount": source("dmn2_discount", _drd(DISCOUNT_DMN))},
            "depends on other decisions",
        ),
        (
            lambda: {"dmn2_discount": source("dmn2_discount", _literal(DISCOUNT_DMN))},
            "only decision tables are supported",
        ),
        (
            lambda: {"dmn2_discount": source("dmn2_risk", DISCOUNT_DMN)},
            "does not match its decision_id",
        ),
        (lambda: {"dmn2_discount": "not a source"}, "must be a DecisionSource"),
    ],
    ids=[
        "empty",
        "wrong-file",
        "malformed",
        "drd",
        "literal",
        "key-mismatch",
        "wrong-type",
    ],
)
def test_bad_sources_fail_clearly(sources, message) -> None:
    with pytest.raises(api.DecisionResolutionError, match=re.escape(message)):
        run(scenario("single.bpmn"), sources())


def test_missing_decision_fails_the_import_not_the_first_start(
    session: Session,
) -> None:
    with pytest.raises(api.DecisionResolutionError, match="dmn2_risk"):
        _import_and_start(
            session, scenario("subprocess.bpmn"), two_files("dmn2_discount")
        )


def test_resolver_returning_none_falls_back_to_the_stored_dmn(session: Session) -> None:
    tenant, user = _seed(session)
    bpmn = scenario("single.bpmn")
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier="scenarios/fallback",
            user_id=user.id,
            source_bpmn_xml=bpmn,
            source_dmn_xml=DISCOUNT_DMN,
        ),
    )
    with api.decision_source_resolver_scope(lambda _context: None):
        instance = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=tenant.id,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
            ),
        )
    assert json.loads(instance.workflow_state_json)["data"]["discount_percent"] == 15
