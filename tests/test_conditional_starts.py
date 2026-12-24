#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Conditional start events that watch a process model's facts."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Barrier

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.conditional_starts import (
    ConditionalStartModel,
    ConditionalStartStateModel,
    ProcessModelFactLogModel,
)
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.conditional_starts import (
    MAX_START_DEPTH,
    parse_conditional_starts,
)
from m8flow_core.services.workflow_engine import _restore_workflow

TENANT_ID = "tenant-conditional-start"
MODEL = "inventory/reorder"
T0 = datetime(2026, 1, 1, tzinfo=UTC)

_NS = (
    'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
    'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
    'xmlns:m8flow="https://m8flow.io/schema/bpmn/1.0"'
)


def _bpmn(
    condition: str,
    *,
    options: str = 'key="sku"',
    extra_start: str = "",
    timer: str = "",
    task: str = '<bpmn:userTask id="Task_reorder" />',
) -> str:
    extension = (
        f"<bpmn:extensionElements><m8flow:conditionalStart {options} />"
        "</bpmn:extensionElements>"
        if options
        else ""
    )
    manual_flow = (
        '<bpmn:sequenceFlow id="Flow_manual" sourceRef="StartEvent_manual" '
        'targetRef="Task_reorder" />'
        if extra_start
        else ""
    )
    return (
        f'<?xml version="1.0" encoding="UTF-8"?><bpmn:definitions {_NS} '
        'id="Definitions_reorder" targetNamespace="http://example.com/bpmn">'
        '<bpmn:process id="Process_reorder" isExecutable="true">'
        f'<bpmn:startEvent id="StartEvent_low">{extension}{timer}'
        "<bpmn:conditionalEventDefinition>"
        f'<bpmn:condition xsi:type="bpmn:tFormalExpression">{condition}'
        "</bpmn:condition></bpmn:conditionalEventDefinition></bpmn:startEvent>"
        f"{extra_start}{task}"
        '<bpmn:endEvent id="EndEvent_done" />'
        '<bpmn:sequenceFlow id="Flow_start" sourceRef="StartEvent_low" '
        'targetRef="Task_reorder" />'
        f"{manual_flow}"
        '<bpmn:sequenceFlow id="Flow_done" sourceRef="Task_reorder" '
        'targetRef="EndEvent_done" />'
        "</bpmn:process></bpmn:definitions>"
    )


LOW_STOCK = _bpmn("stock_level &lt; 50")


@pytest.fixture()
def user(session: Session) -> UserModel:
    tenant = M8flowTenantModel(id=TENANT_ID, name="Conditional", slug=TENANT_ID)
    user = UserModel(
        username="conditional-admin",
        email="conditional-admin@example.com",
        service="http://localhost:7002/realms/tenant-conditional-start",
        service_id="conditional-admin",
        display_name="Conditional Admin",
        created_at=T0,
        updated_at=T0,
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=TENANT_ID, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    return user


def _import(session: Session, user: UserModel, bpmn_xml: str):
    return api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier=MODEL,
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
            created_at=T0,
            updated_at=T0,
        ),
    )


def _publish(session: Session, definition_id: int | None, at: datetime = T0):
    return api.reconcile_conditional_starts(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        active_definition_ids=[] if definition_id is None else [definition_id],
        timestamp=at,
    )


def _write(session: Session, at: datetime = T0, key: str | None = "A1", **values):
    return api.write_process_model_facts(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        values=values,
        key=key,
        source="push",
        source_ref="test",
        timestamp=at,
    )


def _actions(result) -> list[str]:
    return [outcome["action"] for outcome in result.starts]


def _run_jobs(session: Session, at: datetime = T0) -> None:
    api.run_due_scheduler_jobs(session, now=at, tenant_id=TENANT_ID)
    session.expire_all()


def _instances(session: Session):
    return api.execute_query(
        session, api.ListProcessInstancesQuery(tenant_id=TENANT_ID)
    )


def _jobs(session: Session, job_type: str) -> list[SchedulerJobModel]:
    return list(
        session.scalars(
            select(SchedulerJobModel).where(
                SchedulerJobModel.m8f_tenant_id == TENANT_ID,
                SchedulerJobModel.job_type == job_type,
            )
        )
    )


def _instance_data(session: Session, instance) -> dict:
    """The data the instance's first waiting task holds."""
    workflow = _restore_workflow(instance.workflow_state_json)
    [task] = [t for t in workflow.get_tasks() if t.task_spec.name == "Task_reorder"]
    return dict(task.data)


# ---------------------------------------------------------------------------
# Parsing


def test_parse_reads_options_and_fact_names() -> None:
    [start] = parse_conditional_starts(
        _bpmn(
            "stock_level &lt; reorder_level and sku.startswith('A') "
            "and all(x &gt; 0 for x in [stock_level])",
            options='key="sku" singleActive="true" holdFor="PT10M"',
        )
    )
    assert start.start_event_id == "StartEvent_low"
    assert start.key_name == "sku"
    assert start.single_active is True
    assert start.hold_for_seconds == 600
    assert start.fact_names == ("reorder_level", "stock_level")


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ('key="not a name"', "key"),
        ('holdFor="soon"', "holdFor"),
    ],
)
def test_parse_rejects_bad_options(options: str, message: str) -> None:
    with pytest.raises(api.ValidationError, match=message):
        parse_conditional_starts(_bpmn("stock_level &lt; 50", options=options))


def test_import_leaves_starts_inactive_until_published(
    session: Session, user: UserModel
) -> None:
    _import(session, user, LOW_STOCK)
    _write(session, stock_level=10)

    assert _instances(session) == []
    assert _jobs(session, "conditional_start_occurrence") == []


# ---------------------------------------------------------------------------
# Edge-triggered starts


def test_a_true_edge_starts_one_instance_with_the_facts(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=90)) == ["none"]
    assert _actions(_write(session, stock_level=40)) == ["queued"]
    assert _actions(_write(session, stock_level=30)) == ["none"]
    _run_jobs(session)

    [instance] = _instances(session)
    assert _instance_data(session, instance) == {"stock_level": 40, "sku": "A1"}
    metadata = api.execute_query(
        session,
        api.GetProcessInstanceMetadataQuery(
            tenant_id=TENANT_ID, process_instance_id=instance.id
        ),
    )
    assert {m.key: m.value for m in metadata}.items() >= {
        "conditional_start_event": "StartEvent_low",
        "conditional_start_key": "A1",
        "conditional_start_depth": "1",
    }.items()
    assert [t.task_name for t in session.scalars(select(WorkItemModel))] == [
        "Task_reorder"
    ]

    # Going false re-arms; the next true edge starts again.
    assert _actions(_write(session, stock_level=80)) == ["rearmed"]
    assert _actions(_write(session, stock_level=20)) == ["queued"]
    _run_jobs(session)
    assert len(_instances(session)) == 2


def test_a_started_instance_gets_every_fact_of_its_key(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    _write(session, supplier="Acme")
    _write(session, key="B2", supplier="Other")

    assert _actions(_write(session, stock_level=10)) == ["queued"]
    _run_jobs(session)
    [instance] = _instances(session)
    assert _instance_data(session, instance) == {
        "stock_level": 10,
        "supplier": "Acme",
        "sku": "A1",
    }


def test_a_fact_cannot_name_task_owners(session: Session, user: UserModel) -> None:
    _publish(session, _import(session, user, LOW_STOCK).id)

    _write(session, stock_level=40, lane_owners={"Approver": ["someone"]})
    _run_jobs(session)

    data = _instance_data(session, _instances(session)[0])
    assert data["stock_level"] == 40
    assert "lane_owners" not in data


def test_keys_are_tracked_separately(session: Session, user: UserModel) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)

    assert _actions(_write(session, key="A1", stock_level=10)) == ["queued"]
    assert _actions(_write(session, key="B2", stock_level=10)) == ["queued"]
    _run_jobs(session)

    keys = sorted(
        _instance_data(session, instance)["sku"] for instance in _instances(session)
    )
    assert keys == ["A1", "B2"]


def test_two_thresholds_start_their_own_instances(
    session: Session, user: UserModel
) -> None:
    second = (
        '<bpmn:startEvent id="StartEvent_critical">'
        '<bpmn:extensionElements><m8flow:conditionalStart key="sku" />'
        "</bpmn:extensionElements><bpmn:conditionalEventDefinition>"
        '<bpmn:condition xsi:type="bpmn:tFormalExpression">stock_level &lt; 10'
        "</bpmn:condition></bpmn:conditionalEventDefinition></bpmn:startEvent>"
        '<bpmn:sequenceFlow id="Flow_critical" sourceRef="StartEvent_critical" '
        'targetRef="Task_reorder" />'
    )
    definition = _import(
        session,
        user,
        _bpmn(
            "stock_level &lt; 50", task=second + '<bpmn:userTask id="Task_reorder" />'
        ),
    )
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=40)) == ["queued", "none"]
    assert _actions(_write(session, stock_level=5)) == ["none", "queued"]
    _run_jobs(session)

    assert len(_instances(session)) == 2


def test_missing_facts_wait_and_errors_are_kept(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, _bpmn("stock_level &lt; reorder_level"))
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=10)) == ["waiting_for_facts"]
    result = _write(session, reorder_level="fifty")
    assert _actions(result) == ["error"]
    state = session.scalar(select(ConditionalStartStateModel))
    assert state is not None and "TypeError" in (state.last_error or "")

    assert _actions(_write(session, reorder_level=50)) == ["queued"]
    assert state.last_error is None


def test_one_write_is_evaluated_together_and_unchanged_values_do_nothing(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, _bpmn("stock_level &lt; reorder_level"))
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=10, reorder_level=50)) == ["queued"]
    unchanged = _write(session, stock_level=10, reorder_level=50)
    assert unchanged.changed == [] and unchanged.starts == []
    assert session.scalar(select(ProcessModelFactLogModel.changes_json)) == {
        "stock_level": {"old": None, "new": 10},
        "reorder_level": {"old": None, "new": 50},
    }


def test_a_repeated_delivery_replays_the_first_result(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)

    def deliver(level: int):
        return api.write_process_model_facts(
            session,
            tenant_id=TENANT_ID,
            process_model_identifier=MODEL,
            values={"stock_level": level},
            key="A1",
            source="push",
            source_ref="erp",
            delivery_id="delivery-1",
            timestamp=T0,
        )

    first = deliver(10)
    again = deliver(99)
    assert not first.replayed and again.replayed
    assert again.starts == first.starts
    assert len(_jobs(session, "conditional_start_occurrence")) == 1


def test_a_repeat_delivery_replays_after_the_key_setup_changes(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)

    def deliver():
        return api.write_process_model_facts(
            session,
            tenant_id=TENANT_ID,
            process_model_identifier=MODEL,
            values={"stock_level": 10},
            key="A1",
            source="push",
            source_ref="erp",
            delivery_id="delivery-1",
            timestamp=T0,
        )

    first = deliver()
    # A new version drops the key, so a fresh keyed write would be refused.
    _publish(
        session, _import(session, user, _bpmn("stock_level &lt; 50", options="")).id
    )
    again = deliver()
    assert again.replayed and again.starts == first.starts


def test_a_concurrent_repeat_delivery_replays_the_first_write(
    engine, session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    session.commit()
    ready = Barrier(2)

    def deliver(level: int):
        with Session(engine) as worker, worker.begin():
            ready.wait(timeout=10)
            return api.write_process_model_facts(
                worker,
                tenant_id=TENANT_ID,
                process_model_identifier=MODEL,
                values={"stock_level": level},
                key="A1",
                source="push",
                source_ref="test",
                delivery_id="same",
                timestamp=T0,
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(deliver, level) for level in (10, 20)]
        results = [future.result(timeout=30) for future in futures]
    first, repeat = sorted(results, key=lambda result: result.replayed)
    assert not first.replayed and repeat.replayed
    assert _actions(first) == ["queued"] and repeat.starts == first.starts
    with Session(engine) as check:
        assert len(_jobs(check, "conditional_start_occurrence")) == 1
        assert len(check.scalars(select(ProcessModelFactLogModel)).all()) == 1


def test_the_key_must_match_the_model(session: Session, user: UserModel) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    with pytest.raises(api.ValidationError, match="send a key"):
        _write(session, key=None, stock_level=10)

    keyless = _bpmn("stock_level &lt; 50", options="")
    second = _import(session, user, keyless)
    _publish(session, second.id)
    with pytest.raises(api.ValidationError, match="no key"):
        _write(session, key="A1", stock_level=10)
    assert _actions(_write(session, key=None, stock_level=10)) == ["queued"]


def test_single_active_skips_while_an_instance_is_open(
    session: Session, user: UserModel
) -> None:
    definition = _import(
        session,
        user,
        _bpmn("stock_level &lt; 50", options='key="sku" singleActive="true"'),
    )
    _publish(session, definition.id)

    _write(session, stock_level=10)
    _run_jobs(session)
    _write(session, stock_level=90)
    assert _actions(_write(session, stock_level=10)) == ["skipped_active"]


def test_a_chain_of_starts_is_refused_as_a_loop(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)

    result = api.write_process_model_facts(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        values={"stock_level": 10},
        key="A1",
        source="workflow",
        source_ref="1",
        timestamp=T0,
        depth=10,
    )
    assert _actions(result) == ["refused_loop"]


# ---------------------------------------------------------------------------
# Publishing


def test_publishing_starts_keys_already_true_and_a_new_version_keeps_memory(
    session: Session, user: UserModel
) -> None:
    first = _import(session, user, LOW_STOCK)
    _write(session, key="A1", stock_level=10)
    _write(session, key="B2", stock_level=90)

    outcomes = _publish(session, first.id)
    assert sorted((o["key"], o["action"]) for o in outcomes) == [
        ("A1", "queued"),
        ("B2", "none"),
    ]
    _run_jobs(session)
    assert len(_instances(session)) == 1

    second = _import(session, user, _bpmn("stock_level &lt; 50.0"))
    outcomes = _publish(session, second.id)
    assert {o["action"] for o in outcomes} == {"none"}
    assert session.scalars(
        select(ConditionalStartModel.definition_id).where(
            ConditionalStartModel.active.is_(True)
        )
    ).all() == [second.id]


def test_every_published_definition_of_a_model_watches_its_facts(
    session: Session, user: UserModel
) -> None:
    reorder = _import(session, user, LOW_STOCK)
    audit = _import(
        session,
        user,
        _bpmn("stock_level &lt; 5").replace("Process_reorder", "Process_audit"),
    )
    api.reconcile_conditional_starts(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        active_definition_ids=[reorder.id, audit.id],
        timestamp=T0,
    )

    assert _actions(_write(session, stock_level=3)) == ["queued", "queued"]
    _run_jobs(session)
    assert len(_instances(session)) == 2

    _publish(session, reorder.id)
    assert session.scalars(
        select(ConditionalStartModel.definition_id).where(
            ConditionalStartModel.active.is_(True)
        )
    ).all() == [reorder.id]


def test_a_write_fires_only_starts_with_its_key_mode(
    session: Session, user: UserModel
) -> None:
    keyed = _import(session, user, LOW_STOCK)
    unkeyed = _import(
        session,
        user,
        _bpmn("stock_level &lt; 50", options="").replace(
            "Process_reorder", "Process_total"
        ),
    )
    api.reconcile_conditional_starts(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        active_definition_ids=[keyed.id, unkeyed.id],
        timestamp=T0,
    )

    assert [o["bpmnProcessId"] for o in _write(session, stock_level=10).starts] == [
        "Process_reorder"
    ]
    assert [
        o["bpmnProcessId"] for o in _write(session, key=None, stock_level=10).starts
    ] == ["Process_total"]
    _run_jobs(session)
    assert len(_instances(session)) == 2


def test_unpublishing_drops_pending_starts(session: Session, user: UserModel) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    _write(session, stock_level=10)
    assert len(_jobs(session, "conditional_start_occurrence")) == 1

    _publish(session, None)
    assert _jobs(session, "conditional_start_occurrence") == []
    _run_jobs(session)
    assert _instances(session) == []


def test_hold_for_starts_only_if_still_true(session: Session, user: UserModel) -> None:
    definition = _import(
        session, user, _bpmn("stock_level &lt; 50", options='key="sku" holdFor="PT10M"')
    )
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=10)) == ["held"]
    assert _actions(_write(session, stock_level=90)) == ["rearmed"]
    assert _jobs(session, "conditional_start_hold") == []

    _write(session, stock_level=10)
    _run_jobs(session, T0 + timedelta(minutes=5))
    assert _instances(session) == []
    _run_jobs(session, T0 + timedelta(minutes=10))
    _run_jobs(session, T0 + timedelta(minutes=10))
    assert len(_instances(session)) == 1


def test_a_fractional_hold_rounds_up_to_a_whole_second(
    session: Session, user: UserModel
) -> None:
    options = 'key="sku" holdFor="PT0.5S"'
    definition = _import(session, user, _bpmn("stock_level &lt; 50", options=options))
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=10)) == ["held"]
    [hold] = _jobs(session, "conditional_start_hold")
    assert hold.run_at == T0 + timedelta(seconds=1)
    _run_jobs(session, T0 + timedelta(milliseconds=500))
    assert _instances(session) == []


def test_a_queued_start_survives_a_restart_and_runs_once(
    engine, session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    assert _actions(_write(session, stock_level=10)) == ["queued"]
    session.commit()

    # Each run is a fresh process: only the committed job carries the start.
    for expected in (1, 0):
        with Session(engine) as restarted:
            assert (
                api.run_due_scheduler_jobs(restarted, now=T0, tenant_id=TENANT_ID)
                == expected
            )
            restarted.commit()
    with Session(engine) as restarted:
        assert len(_instances(restarted)) == 1
        assert _jobs(restarted, "conditional_start_occurrence") == []


# ---------------------------------------------------------------------------
# Start shapes


def test_manual_start_without_data_is_refused_when_only_conditions_start(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    with pytest.raises(api.ValidationError, match="condition"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                started_at=T0,
            ),
        )


def test_manual_start_with_data_meeting_the_condition_starts_beside_the_watcher(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            submission_metadata={"stock_level": "10"},
            started_at=T0,
        ),
    )
    _publish(session, definition.id)
    _write(session, stock_level=10)
    _run_jobs(session)

    assert len(_instances(session)) == 2
    assert len(list(session.scalars(select(WorkItemModel)))) == 2


def test_manual_start_condition_can_read_typed_start_input(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)

    result = api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            start_input={"stock_level": 10},
            started_at=T0,
        ),
    )

    assert isinstance(result, ProcessInstanceModel)
    assert result.start_input == {"stock_level": 10}
    assert len(result.work_items) == 1


def test_manual_start_works_beside_a_conditional_start(
    session: Session, user: UserModel
) -> None:
    definition = _import(
        session,
        user,
        _bpmn(
            "stock_level &lt; 50",
            extra_start='<bpmn:startEvent id="StartEvent_manual" />',
        ),
    )
    api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=T0,
        ),
    )
    _publish(session, definition.id)
    _write(session, stock_level=10)
    _run_jobs(session)

    assert len(_instances(session)) == 2
    assert len(list(session.scalars(select(WorkItemModel)))) == 2


def test_a_multiple_start_fires_on_its_condition(
    session: Session, user: UserModel
) -> None:
    timer = (
        '<bpmn:timerEventDefinition><bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'
        "'R/PT24H'</bpmn:timeCycle></bpmn:timerEventDefinition>"
    )
    definition = _import(session, user, _bpmn("stock_level &lt; 50", timer=timer))
    _publish(session, definition.id)
    _write(session, stock_level=10)
    _run_jobs(session)

    [instance] = _instances(session)
    assert _instance_data(session, instance)["stock_level"] == 10


# ---------------------------------------------------------------------------
# Workflow-written facts


def test_a_script_writes_facts_with_set_fact(session: Session, user: UserModel) -> None:
    watcher = _import(session, user, LOW_STOCK)
    _publish(session, watcher.id)
    writer = (
        f'<?xml version="1.0" encoding="UTF-8"?><bpmn:definitions {_NS} '
        'id="Definitions_writer" targetNamespace="http://example.com/bpmn">'
        '<bpmn:process id="Process_writer" isExecutable="true">'
        '<bpmn:startEvent id="StartEvent_go" />'
        '<bpmn:scriptTask id="Task_count"><bpmn:script>'
        f'set_fact("{MODEL}", "stock_level", 5, key="A1")'
        "</bpmn:script></bpmn:scriptTask>"
        '<bpmn:endEvent id="EndEvent_go" />'
        '<bpmn:sequenceFlow id="F1" sourceRef="StartEvent_go" targetRef="Task_count" />'
        '<bpmn:sequenceFlow id="F2" sourceRef="Task_count" targetRef="EndEvent_go" />'
        "</bpmn:process></bpmn:definitions>"
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="stock-counter",
            user_id=user.id,
            source_bpmn_xml=writer,
            created_at=T0,
            updated_at=T0,
        ),
    )
    api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_process_definition_id=definition.id,
            process_initiator_id=user.id,
            started_at=T0,
        ),
    )

    [log] = session.scalars(select(ProcessModelFactLogModel)).all()
    assert log.source == "workflow"
    assert [o["action"] for o in log.outcome_json] == ["queued"]


def test_a_model_that_restarts_itself_stops_at_the_loop_limit(
    session: Session, user: UserModel
) -> None:
    echo = (
        f'<?xml version="1.0" encoding="UTF-8"?><bpmn:definitions {_NS} '
        'id="Definitions_echo" targetNamespace="http://example.com/bpmn">'
        '<bpmn:process id="Process_echo" isExecutable="true">'
        '<bpmn:startEvent id="StartEvent_ping"><bpmn:conditionalEventDefinition>'
        '<bpmn:condition xsi:type="bpmn:tFormalExpression">ping == 1</bpmn:condition>'
        "</bpmn:conditionalEventDefinition></bpmn:startEvent>"
        '<bpmn:scriptTask id="Task_pong"><bpmn:script>'
        f'set_fact("{MODEL}", "ping", 0)\nset_fact("{MODEL}", "ping", 1)'
        "</bpmn:script></bpmn:scriptTask>"
        '<bpmn:endEvent id="EndEvent_pong" />'
        '<bpmn:sequenceFlow id="F1" sourceRef="StartEvent_ping" '
        'targetRef="Task_pong" />'
        '<bpmn:sequenceFlow id="F2" sourceRef="Task_pong" targetRef="EndEvent_pong" />'
        "</bpmn:process></bpmn:definitions>"
    )
    _publish(session, _import(session, user, echo).id)
    _write(session, key=None, ping=1)
    for _ in range(15):
        _run_jobs(session)

    assert len(_instances(session)) == MAX_START_DEPTH
    state = session.scalar(select(ConditionalStartStateModel))
    assert "loop" in state.last_error
    assert state.last_process_instance_id == max(i.id for i in _instances(session))


# ---------------------------------------------------------------------------
# Pulled facts


@dataclass
class _StockConnector:
    connector_key: str = "erp"
    payload: object = None
    raises: Exception | None = None

    def list_commands(self):
        return (
            api.ServiceTaskCommandDefinition(
                connector_key=self.connector_key, command_name="Stock"
            ),
        )

    def execute(self, request):
        if self.raises is not None:
            raise self.raises
        return api.ServiceTaskResult(payload=self.payload)


def test_a_fact_source_polls_a_connector(session: Session, user: UserModel) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    source = api.save_fact_source(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        name="stock_level",
        connector="erp/Stock",
        parameters={},
        items_path="items",
        key_path="sku",
        value_path="qty",
        interval_seconds=300,
        timestamp=T0,
    )
    connector = _StockConnector(
        payload={"items": [{"sku": "A1", "qty": 10}, {"sku": "B2", "qty": 90}]}
    )
    with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
        _run_jobs(session, T0 + timedelta(minutes=5))
        _run_jobs(session, T0 + timedelta(minutes=5))

    [instance] = _instances(session)
    assert _instance_data(session, instance)["sku"] == "A1"
    session.refresh(source)
    assert source.failure_count == 0 and source.last_error is None
    [poll] = _jobs(session, "fact_source_poll")
    assert poll.run_at == T0 + timedelta(minutes=10)

    connector.payload = {"items": "broken"}
    with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
        _run_jobs(session, T0 + timedelta(minutes=10))
    session.refresh(source)
    assert source.failure_count == 1 and "not a list" in (source.last_error or "")
    [poll] = _jobs(session, "fact_source_poll")
    assert poll.run_at == T0 + timedelta(minutes=20)

    # Through a connector proxy: paths start at the connector's body, and the
    # connector's own error is reported.
    connector.payload = {
        "command_response": {"body": {"items": [{"sku": "B2", "qty": 95}]}},
        "error": None,
    }
    with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
        _run_jobs(session, T0 + timedelta(minutes=20))
    session.refresh(source)
    assert source.failure_count == 0 and source.last_error is None
    connector.payload = {
        "command_response": {"body": {}},
        "error": {"error_code": "ConnectorError", "message": "ERP is down"},
    }
    with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
        _run_jobs(session, T0 + timedelta(minutes=30))
    session.refresh(source)
    assert source.last_error == "ValueError: Connector failed: ERP is down"


def test_a_connector_exception_is_recorded_on_the_fact_source(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    source = api.save_fact_source(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        name="stock_level",
        connector="erp/Stock",
        parameters={},
        items_path="items",
        key_path="sku",
        value_path="qty",
        interval_seconds=300,
        timestamp=T0,
    )
    connector = _StockConnector(raises=RuntimeError("ERP timed out"))
    with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
        _run_jobs(session, T0 + timedelta(minutes=5))
    session.refresh(source)
    assert source.failure_count == 1
    assert source.last_error == "RuntimeError: ERP timed out"
    [poll] = _jobs(session, "fact_source_poll")  # one failure doubles the interval
    assert poll.run_at == T0 + timedelta(minutes=15)


def test_a_keyed_fact_source_reply_is_a_snapshot(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    _publish(session, definition.id)
    api.save_fact_source(
        session,
        tenant_id=TENANT_ID,
        process_model_identifier=MODEL,
        name="stock_level",
        connector="erp/Stock",
        parameters={},
        items_path="items",
        key_path="sku",
        value_path="qty",
        interval_seconds=300,
        timestamp=T0,
    )
    _write(session, key="C3", stock_level=70)
    connector = _StockConnector(payload={"items": [{"sku": "A1", "qty": 10}]})

    def poll(minutes: int) -> None:
        with api.service_task_registry_scope(api.ServiceTaskRegistry((connector,))):
            _run_jobs(session, T0 + timedelta(minutes=minutes))
            _run_jobs(session, T0 + timedelta(minutes=minutes))

    def keys() -> list[str]:
        facts = api.list_process_model_facts(
            session, tenant_id=TENANT_ID, process_model_identifier=MODEL
        )
        return sorted(fact.fact_key for fact in facts)

    poll(5)
    assert len(_instances(session)) == 1
    assert keys() == ["A1", "C3"]

    # A1 leaves the reply: its fact goes and its start re-arms. C3 was written
    # by someone else, so the source leaves it alone.
    connector.payload = {"items": []}
    poll(10)
    assert keys() == ["C3"]
    removal = session.scalars(
        select(ProcessModelFactLogModel)
        .where(ProcessModelFactLogModel.fact_key == "A1")
        .order_by(ProcessModelFactLogModel.id.desc())
    ).first()
    assert removal is not None
    assert removal.changes_json == {
        "stock_level": {"old": 10, "new": None, "removed": True}
    }
    assert [outcome["action"] for outcome in removal.outcome_json] == ["rearmed"]

    # Back with the condition still true: a new edge, a new instance.
    connector.payload = {"items": [{"sku": "A1", "qty": 10}]}
    poll(15)
    assert len(_instances(session)) == 2


def _supply_collaboration() -> str:
    pool = _bpmn("stock_level &lt; 50")
    retailer = (
        '<bpmn:process id="Process_retailer" isExecutable="true">'
        '<bpmn:startEvent id="StartEvent_order" />'
        '<bpmn:userTask id="Task_order" />'
        '<bpmn:sequenceFlow id="Flow_order" sourceRef="StartEvent_order" '
        'targetRef="Task_order" /></bpmn:process>'
    )
    collaboration = (
        '<bpmn:collaboration id="Collaboration_supply">'
        '<bpmn:participant id="Participant_retailer" processRef="Process_retailer" />'
        '<bpmn:participant id="Participant_supplier" processRef="Process_reorder" />'
        "</bpmn:collaboration>"
    )
    return pool.replace("<bpmn:process ", f"{collaboration}{retailer}<bpmn:process ", 1)


def test_a_collaboration_pool_starts_on_its_condition(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, _supply_collaboration())
    _publish(session, definition.id)
    _write(session, stock_level=10)
    _run_jobs(session)

    [instance] = _instances(session)
    assert _instance_data(session, instance)["sku"] == "A1"


def test_a_non_executable_pool_does_not_start_on_its_condition(
    session: Session, user: UserModel
) -> None:
    source = _supply_collaboration().replace(
        '"Process_reorder" isExecutable="true"',
        '"Process_reorder" isExecutable="false"',
    )
    definition = _import(session, user, source)
    _publish(session, definition.id)

    assert _actions(_write(session, stock_level=10)) == []
    _run_jobs(session)
    assert _instances(session) == []


def test_a_conditional_only_pool_is_refused_by_hand_even_with_data(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, _supply_collaboration())
    with pytest.raises(api.ValidationError) as raised:
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                bpmn_process_id="Process_reorder",
                submission_metadata={"stock_level": "10"},
                started_at=T0,
            ),
        )
    assert str(raised.value) == api.CONDITIONAL_START_ONLY_MESSAGE


def test_a_manual_start_without_data_leaves_no_instance(
    session: Session, user: UserModel
) -> None:
    definition = _import(session, user, LOW_STOCK)
    with pytest.raises(api.ValidationError):
        api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_process_definition_id=definition.id,
                process_initiator_id=user.id,
                started_at=T0,
            ),
        )
    assert _instances(session) == []
