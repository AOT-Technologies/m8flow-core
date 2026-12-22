#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Verify that ``import_bpmn_process_definition`` rejects bad BPMN at import.

Before this validation existed, an unparseable or empty BPMN file would land
in the database and surface as a workflow-runtime error on first execution.
The contract now fails fast with ``api.ValidationError``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.bpmn_process import BpmnProcessModel
from m8flow_core.models.bpmn_process_definition import BpmnProcessDefinitionModel
from m8flow_core.models.conditional_starts import ConditionalStartModel
from m8flow_core.models.process_model_bpmn_version import ProcessModelBpmnVersionModel
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

VALID_BPMN_PATH = Path(__file__).with_name("fixtures") / "invoice_approval_poc.bpmn"
GATEWAY_BPMN_PATH = Path(__file__).with_name("fixtures") / "signal_timer_gateway.bpmn"
TENANT_ID = "tenant-bpmn-validation"
TENANT_SLUG = "bpmn-validation"


def _make_tenant(session: Session) -> tuple[M8flowTenantModel, UserModel]:
    tenant = M8flowTenantModel(id=TENANT_ID, name="BPMN Validation", slug=TENANT_SLUG)
    user = UserModel(
        username="bpmn-admin",
        email="bpmn-admin@example.com",
        service=f"http://localhost:7002/realms/{TENANT_SLUG}",
        service_id="bpmn-admin-keycloak",
        display_name="BPMN Admin",
        created_at=datetime.fromtimestamp(1, UTC),
        updated_at=datetime.fromtimestamp(1, UTC),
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


def _timer_start_bpmn(cycle_expression: str) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:process id="timer_start_validation" isExecutable="true">
    <bpmn:startEvent id="TimerStart">
      <bpmn:timerEventDefinition>
        <bpmn:timeCycle
          xsi:type="bpmn:tFormalExpression">{cycle_expression}</bpmn:timeCycle>
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="End" />
    <bpmn:sequenceFlow id="flow" sourceRef="TimerStart" targetRef="End" />
  </bpmn:process>
</bpmn:definitions>"""


def _collaboration_timer_start_bpmn(
    cycle_expression: str, timer_element: str = "timeCycle"
) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  targetNamespace="http://m8flow.example/timers">
  <bpmn:collaboration id="TimerCollaboration">
    <bpmn:participant id="TimerParticipant" processRef="TimerProcess" />
    <bpmn:participant id="OtherParticipant" processRef="OtherProcess" />
  </bpmn:collaboration>
  <bpmn:process id="TimerProcess" isExecutable="true">
    <bpmn:startEvent id="TimerStart">
      <bpmn:timerEventDefinition>
      <bpmn:{timer_element}
        xsi:type="bpmn:tFormalExpression">{cycle_expression}</bpmn:{timer_element}>
      </bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="TimerEnd" />
    <bpmn:sequenceFlow id="TimerFlow" sourceRef="TimerStart" targetRef="TimerEnd" />
  </bpmn:process>
  <bpmn:process id="OtherProcess" isExecutable="true">
    <bpmn:startEvent id="OtherStart" />
    <bpmn:endEvent id="OtherEnd" />
    <bpmn:sequenceFlow id="OtherFlow" sourceRef="OtherStart" targetRef="OtherEnd" />
  </bpmn:process>
</bpmn:definitions>"""


def test_import_accepts_well_formed_bpmn(session: Session) -> None:
    _tenant, user = _make_tenant(session)
    bpmn_xml = VALID_BPMN_PATH.read_text(encoding="utf-8")

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="invoice-approval",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
        ),
    )

    assert definition.id is not None
    assert definition.source_bpmn_xml == bpmn_xml


def test_import_accepts_timer_expression_that_evaluates_to_iso_cycle(
    session: Session,
) -> None:
    _tenant, user = _make_tenant(session)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="conditional-timer-cycle",
            user_id=user.id,
            source_bpmn_xml=_timer_start_bpmn("'R/PT5M' if True else 'R/PT10M'"),
        ),
    )

    assert definition.id is not None
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == TENANT_ID,
                SchedulerJobModel.bpmn_process_definition_id == definition.id,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is not None
    )


@pytest.mark.parametrize(
    ("cycle_expression", "expected_message"),
    [
        ("not a cron expression", "Invalid timer start expression"),
        ("nonsense", "Invalid timer start expression"),
        ("R/PTX", "Invalid timer start expression"),
        ("R/PT0S", "Invalid timer start expression"),
        ("R", "Invalid timer start expression"),
        ("0 99 0 1 1 ?", "Invalid or unsupported Camunda cron expression"),
        ("'R/PTX' if True else 'R/PT5M'", "Invalid timer start expression"),
        (
            "'R/PT5M' if schedule_flag else 'R/PT10M'",
            "Invalid timer start expression",
        ),
    ],
    ids=[
        "arbitrary-text",
        "bare-identifier",
        "malformed-iso",
        "non-positive-iso",
        "incomplete-iso",
        "invalid-cron",
        "conditional-invalid-cycle",
        "unresolved-runtime-expression",
    ],
)
def test_import_rejects_invalid_timer_start_cycles_before_persisting(
    session: Session,
    cycle_expression: str,
    expected_message: str,
) -> None:
    _tenant, user = _make_tenant(session)
    bpmn_identifier = "invalid-timer-start-cycle"

    with pytest.raises(api.ValidationError, match=expected_message) as exc:
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier=bpmn_identifier,
                user_id=user.id,
                source_bpmn_xml=_timer_start_bpmn(cycle_expression),
            ),
        )

    if cycle_expression != "0 99 0 1 1 ?":
        assert "ISO 8601 repeating interval" in str(exc.value)
    assert (
        session.scalar(
            select(BpmnProcessDefinitionModel.id).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == TENANT_ID,
                BpmnProcessDefinitionModel.process_model_identifier == bpmn_identifier,
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(ProcessModelBpmnVersionModel.id).where(
                ProcessModelBpmnVersionModel.m8f_tenant_id == TENANT_ID,
                ProcessModelBpmnVersionModel.process_model_identifier
                == bpmn_identifier,
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == TENANT_ID,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is None
    )


def test_collaboration_import_rejects_invalid_timer_start_cycle_before_persisting(
    session: Session,
) -> None:
    _tenant, user = _make_tenant(session)

    with pytest.raises(api.ValidationError, match="Invalid timer start expression"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="invalid-collaboration-timer-cycle",
                user_id=user.id,
                source_bpmn_xml=_collaboration_timer_start_bpmn("R/PTX"),
            ),
        )

    assert (
        session.scalar(
            select(BpmnProcessDefinitionModel.id).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == TENANT_ID,
                BpmnProcessDefinitionModel.process_model_identifier
                == "invalid-collaboration-timer-cycle",
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == TENANT_ID,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(ProcessModelBpmnVersionModel.id).where(
                ProcessModelBpmnVersionModel.m8f_tenant_id == TENANT_ID,
                ProcessModelBpmnVersionModel.process_model_identifier
                == "invalid-collaboration-timer-cycle",
            )
        )
        is None
    )


@pytest.mark.parametrize(
    ("timer_element", "expression", "expected_format"),
    [
        ("timeDate", "'garbage'", "ISO 8601 date/time"),
        ("timeDuration", "'nope'", "ISO 8601 duration"),
    ],
)
def test_collaboration_import_rejects_invalid_timer_start_date_and_duration(
    session: Session,
    timer_element: str,
    expression: str,
    expected_format: str,
) -> None:
    _tenant, user = _make_tenant(session)
    bpmn_identifier = f"invalid-collaboration-{timer_element}"

    with pytest.raises(api.ValidationError, match=expected_format):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier=bpmn_identifier,
                user_id=user.id,
                source_bpmn_xml=_collaboration_timer_start_bpmn(
                    expression, timer_element=timer_element
                ),
            ),
        )

    assert (
        session.scalar(
            select(BpmnProcessDefinitionModel.id).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == TENANT_ID,
                BpmnProcessDefinitionModel.process_model_identifier == bpmn_identifier,
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(SchedulerJobModel.id).where(
                SchedulerJobModel.m8f_tenant_id == TENANT_ID,
                SchedulerJobModel.job_type == "timer_start",
            )
        )
        is None
    )
    assert (
        session.scalar(
            select(ProcessModelBpmnVersionModel.id).where(
                ProcessModelBpmnVersionModel.m8f_tenant_id == TENANT_ID,
                ProcessModelBpmnVersionModel.process_model_identifier
                == bpmn_identifier,
            )
        )
        is None
    )


def test_collaboration_import_accepts_unquoted_iso_timer_start_cycle(
    session: Session,
) -> None:
    _tenant, user = _make_tenant(session)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="collaboration-unquoted-iso-cycle",
            user_id=user.id,
            source_bpmn_xml=_collaboration_timer_start_bpmn("R3/PT5M"),
        ),
    )

    job = session.scalar(
        select(SchedulerJobModel).where(
            SchedulerJobModel.m8f_tenant_id == TENANT_ID,
            SchedulerJobModel.bpmn_process_definition_id == definition.id,
            SchedulerJobModel.job_type == "timer_start",
        )
    )
    assert job is not None
    assert job.payload_json["timer_task"]["event_value"]["duration"] == 300


def test_non_timer_value_error_is_not_reported_as_timer_cycle_validation(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _tenant, user = _make_tenant(session)

    from m8flow_core.services import process_definitions

    def fail_for_another_bpmn_element(_definition) -> None:
        raise ValueError("non-timer BPMN element failed")

    monkeypatch.setattr(
        process_definitions,
        "_collect_timer_start_payloads_for_definition",
        fail_for_another_bpmn_element,
    )
    with pytest.raises(api.ValidationError, match="non-timer BPMN element") as exc:
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="valid-timer-non-timer-error",
                user_id=user.id,
                source_bpmn_xml=_collaboration_timer_start_bpmn("0 0/5 * * * ?"),
            ),
        )
    assert isinstance(exc.value, api.BpmnCoreError)
    assert "Invalid timer start expression" not in str(exc.value)
    assert (
        session.scalar(
            select(BpmnProcessDefinitionModel.id).where(
                BpmnProcessDefinitionModel.m8f_tenant_id == TENANT_ID,
                BpmnProcessDefinitionModel.process_model_identifier
                == "valid-timer-non-timer-error",
            )
        )
        is None
    )


def test_import_rejects_malformed_xml(session: Session) -> None:
    _tenant, user = _make_tenant(session)

    with pytest.raises(api.ValidationError, match="not parseable"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="bad-xml",
                user_id=user.id,
                source_bpmn_xml="<this is not valid xml",
            ),
        )


def test_import_rejects_xml_with_no_executable_process(session: Session) -> None:
    _tenant, user = _make_tenant(session)
    # Well-formed BPMN file but with no <bpmn:process> defined.
    empty_bpmn = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<bpmn:definitions "
        'xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'targetNamespace="http://example.com/bpmn" />'
    )

    with pytest.raises(api.ValidationError):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="empty-bpmn",
                user_id=user.id,
                source_bpmn_xml=empty_bpmn,
            ),
        )


def test_import_rejects_malformed_dmn(session: Session) -> None:
    _tenant, user = _make_tenant(session)
    bpmn_xml = VALID_BPMN_PATH.read_text(encoding="utf-8")

    with pytest.raises(api.ValidationError, match="not parseable"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="invoice-approval-bad-dmn",
                user_id=user.id,
                source_bpmn_xml=bpmn_xml,
                source_dmn_xml="<bad dmn",
            ),
        )


def _gateway_with_attributes(attributes: str) -> str:
    return GATEWAY_BPMN_PATH.read_text(encoding="utf-8").replace(
        'id="wait" eventGatewayType="Exclusive"', f'id="wait"{attributes}'
    )


@pytest.mark.parametrize(
    ("attributes", "reason"),
    [
        (' eventGatewayType="Parallel"', "eventGatewayType='Parallel'"),
        (' instantiate="true"', "instantiate='true'"),
        (' instantiate="1"', "instantiate='1'"),
    ],
    ids=["parallel", "instantiating", "instantiating-numeric"],
)
def test_import_rejects_unsupported_event_gateway_without_storing_state(
    session: Session, attributes: str, reason: str
) -> None:
    _tenant, user = _make_tenant(session)

    with pytest.raises(api.ValidationError, match=f"gateway 'wait'.*{reason}"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                TENANT_ID, "gateway-race", user.id, _gateway_with_attributes(attributes)
            ),
        )

    assert session.scalar(select(BpmnProcessDefinitionModel)) is None
    assert session.scalar(select(SchedulerJobModel)) is None


@pytest.mark.parametrize(
    "attributes",
    [
        "",
        ' eventGatewayType="Exclusive" instantiate="false"',
        ' eventGatewayType="Exclusive" instantiate="0"',
    ],
    ids=["defaults", "explicit", "explicit-numeric"],
)
def test_import_accepts_non_instantiating_exclusive_event_gateway(
    session: Session, attributes: str
) -> None:
    _tenant, user = _make_tenant(session)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            TENANT_ID, "gateway-race", user.id, _gateway_with_attributes(attributes)
        ),
    )

    assert definition.id is not None


def _gateway_model(*, scope: str = "process", qualified: bool = False) -> str:
    xml = GATEWAY_BPMN_PATH.read_text(encoding="utf-8")
    second_timer = """
    <sequenceFlow id="wait_second" sourceRef="wait" targetRef="second_catch"/>
    <intermediateCatchEvent id="second_catch"><timerEventDefinition>
      <timeDate>'2098-01-01T00:00:00+00:00'</timeDate>
    </timerEventDefinition></intermediateCatchEvent>
    <sequenceFlow id="second_end" sourceRef="second_catch" targetRef="end_second"/>
    <endEvent id="end_second"/>
    """
    xml = xml.replace("</process>", second_timer + "</process>")
    if qualified:
        xml = xml.replace(
            'targetNamespace="urn:m8flow:signal-timer-gateway"',
            'targetNamespace="urn:m8flow:signal-timer-gateway" '
            'xmlns:local="urn:m8flow:signal-timer-gateway"',
        ).replace('sourceRef="wait"', 'sourceRef="local:wait"')
        xml = xml.replace('targetRef="timer_catch"', 'targetRef="local:timer_catch"')
        xml = xml.replace('targetRef="second_catch"', 'targetRef="local:second_catch"')
    if scope == "subprocess":
        xml = xml.replace(
            '<process id="signal_timer_gateway" isExecutable="true">',
            '<process id="signal_timer_gateway" isExecutable="true">'
            '<startEvent id="outer_start"/>'
            '<sequenceFlow id="enter_sub" sourceRef="outer_start" targetRef="sub"/>'
            '<subProcess id="sub">',
        ).replace(
            "</process>",
            '</subProcess><sequenceFlow id="leave_sub" sourceRef="sub" '
            'targetRef="outer_end"/><endEvent id="outer_end"/></process>',
        )
    elif scope == "collaboration":
        xml = xml.replace(
            "</definitions>",
            '<process id="other" isExecutable="true"><startEvent id="other_start"/>'
            '<sequenceFlow id="other_flow" sourceRef="other_start" '
            'targetRef="other_end"/><endEvent id="other_end"/></process>'
            '<collaboration id="group"><participant id="one" '
            'processRef="signal_timer_gateway"/><participant id="two" '
            'processRef="other"/></collaboration></definitions>',
        )
    return xml


@pytest.mark.parametrize("scope", ["process", "subprocess", "collaboration"])
@pytest.mark.parametrize("qualified", [False, True])
@pytest.mark.parametrize("with_signal", [False, True])
def test_import_rejects_multiple_gateway_timers_without_storing_state(
    session: Session, scope: str, qualified: bool, with_signal: bool
) -> None:
    _tenant, user = _make_tenant(session)
    xml = _gateway_model(scope=scope, qualified=qualified)
    if not with_signal:
        xml = xml.replace(
            '<signalEventDefinition signalRef="notice" />',
            "<timerEventDefinition><timeDuration>'PT5M'</timeDuration>"
            "</timerEventDefinition>",
        )
    with pytest.raises(api.ValidationError, match="gateway 'wait'.*at most one timer"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                TENANT_ID, "timer-race", user.id, xml
            ),
        )
    assert session.scalar(select(BpmnProcessDefinitionModel)) is None
    assert session.scalar(select(SchedulerJobModel)) is None


def test_direct_initialization_rejects_multiple_gateway_timers(
    session: Session,
) -> None:
    _tenant, user = _make_tenant(session)
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            TENANT_ID, "initial", user.id, VALID_BPMN_PATH.read_text(encoding="utf-8")
        ),
    )
    process = BpmnProcessModel(
        m8f_tenant_id=TENANT_ID,
        bpmn_process_definition_id=definition.id,
        properties_json={},
        json_data_hash="uninitialized",
    )
    session.add(process)
    session.flush()
    instance = api.execute_command(
        session,
        api.CreateProcessInstanceCommand(
            TENANT_ID,
            "initial",
            "Initial",
            user.id,
            definition.id,
            process.id,
        ),
    )
    with pytest.raises(api.ValidationError, match="at most one timer"):
        api.execute_command(
            session,
            api.InitializeProcessInstanceWorkflowCommand(
                TENANT_ID, instance.id, _gateway_model()
            ),
        )
    assert instance.workflow_state_json is None
    assert session.scalar(select(SchedulerJobModel)) is None


def test_resolved_call_activity_rejects_multiple_gateway_timers() -> None:
    from m8flow_core.services.workflow_engine import _build_workflow

    parent = (Path(__file__).parent / "fixtures/simple-call-activity.bpmn").read_text(
        encoding="utf-8"
    )
    child = _gateway_model().replace('id="signal_timer_gateway"', 'id="child_process"')
    with pytest.raises(api.CallActivityResolutionError, match="at most one timer"):
        _build_workflow(
            bpmn_xml=parent,
            dmn_xml=None,
            bpmn_process_id=None,
            call_activity_context=api.CallActivityContext(
                "tenant", "child_process", None, None
            ),
            call_activity_resolver=lambda _: api.CallActivityDefinition(
                "child_process", child
            ),
        )


@pytest.mark.parametrize("timer_count", [0, 1])
@pytest.mark.parametrize("second_gateway", [False, True])
def test_import_accepts_independent_timers_and_one_timer_per_gateway(
    session: Session, timer_count: int, second_gateway: bool
) -> None:
    _tenant, user = _make_tenant(session)
    # The second timer is a standalone catch after the first gateway's outcome.
    xml = (
        _gateway_model()
        .replace(
            'sourceRef="wait" targetRef="second_catch"',
            'sourceRef="timer_won" targetRef="second_catch"',
        )
        .replace(
            '<sequenceFlow id="timer_end" sourceRef="timer_won" '
            'targetRef="end_timer" />',
            "",
        )
        .replace('<endEvent id="end_timer" />', "")
    )
    if second_gateway:
        xml = xml.replace(
            'sourceRef="timer_won" targetRef="second_catch"',
            'sourceRef="second_wait" targetRef="second_catch"',
        ).replace(
            "</process>",
            '<sequenceFlow id="next_gateway" sourceRef="timer_won" '
            'targetRef="second_wait"/><eventBasedGateway id="second_wait"/>'
            '<sequenceFlow id="second_signal" sourceRef="second_wait" '
            'targetRef="other_signal"/><intermediateCatchEvent id="other_signal">'
            '<signalEventDefinition signalRef="notice"/></intermediateCatchEvent>'
            '<sequenceFlow id="other_signal_end" sourceRef="other_signal" '
            'targetRef="other_end"/><endEvent id="other_end"/></process>',
        )
    if timer_count == 0:
        xml = xml.replace(
            "<timeDate>'2099-01-01T00:00:00+00:00'</timeDate>",
            "<timeDuration>'PT5M'</timeDuration>",
        ).replace(
            "<timerEventDefinition>\n        <timeDuration>'PT5M'</timeDuration>"
            "\n      </timerEventDefinition>",
            '<signalEventDefinition signalRef="notice"/>',
        )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(TENANT_ID, "valid", user.id, xml),
    )
    assert definition.id is not None


_CONDITION = (
    "<bpmn:conditionalEventDefinition>"
    '<bpmn:condition xsi:type="bpmn:tFormalExpression">'
    "stock_level &lt; reorder_level</bpmn:condition>"
    "</bpmn:conditionalEventDefinition>"
)
_TIMER_CYCLE = (
    '<bpmn:timerEventDefinition><bpmn:timeCycle xsi:type="bpmn:tFormalExpression">'
    '"R/PT24H"</bpmn:timeCycle></bpmn:timerEventDefinition>'
)


def _process(starts: str, process_id: str = "Process_reorder") -> str:
    """A process whose start events all lead to one user task, then an end."""
    task, end = f"{process_id}_task", f"{process_id}_end"
    start_ids = [
        start_id
        for start_id in ("StartEvent_manual", "StartEvent_condition")
        if f'id="{start_id}"' in starts
    ]
    flows = "".join(
        f'<bpmn:sequenceFlow id="{process_id}_{start_id}" '
        f'sourceRef="{start_id}" targetRef="{task}" />'
        for start_id in start_ids
    )
    return (
        f'<bpmn:process id="{process_id}" isExecutable="true">{starts}'
        f'<bpmn:userTask id="{task}" />'
        f'<bpmn:sequenceFlow id="{process_id}_done" '
        f'sourceRef="{task}" targetRef="{end}" />'
        f'<bpmn:endEvent id="{end}" />{flows}</bpmn:process>'
    )


def _definitions(body: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
        'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'id="Definitions_reorder" targetNamespace="http://example.com/bpmn">'
        f"{body}</bpmn:definitions>"
    )


_CONDITIONAL_START = (
    f'<bpmn:startEvent id="StartEvent_condition">{_CONDITION}</bpmn:startEvent>'
)


@pytest.mark.parametrize(
    "bpmn_xml",
    [
        pytest.param(_definitions(_process(_CONDITIONAL_START)), id="single"),
        pytest.param(
            _definitions(
                _process(
                    '<bpmn:startEvent id="StartEvent_manual" />' + _CONDITIONAL_START
                )
            ),
            id="alongside-none-start",
        ),
        pytest.param(
            _definitions(
                _process(
                    '<bpmn:startEvent id="StartEvent_condition">'
                    f"{_TIMER_CYCLE}{_CONDITION}</bpmn:startEvent>"
                )
            ),
            id="multiple-start",
        ),
        pytest.param(
            _definitions(
                '<bpmn:collaboration id="Collaboration_supply">'
                '<bpmn:participant id="Participant_retailer" '
                'processRef="Process_retailer" />'
                '<bpmn:participant id="Participant_supplier" '
                'processRef="Process_supplier" />'
                "</bpmn:collaboration>"
                + _process(
                    '<bpmn:startEvent id="StartEvent_manual" />', "Process_retailer"
                )
                + _process(_CONDITIONAL_START, "Process_supplier")
            ),
            id="collaboration-participant",
        ),
    ],
)
def test_import_records_conditional_start_on_a_process(
    session: Session, bpmn_xml: str
) -> None:
    _tenant, user = _make_tenant(session)

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="conditional-start",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
        ),
    )

    starts = session.scalars(
        select(ConditionalStartModel).where(
            ConditionalStartModel.definition_id == definition.id
        )
    ).all()
    assert [(row.start_event_id, row.active) for row in starts] == [
        ("StartEvent_condition", False)
    ]
    assert starts[0].fact_names == ["reorder_level", "stock_level"]


@pytest.mark.parametrize(
    ("condition", "message"),
    [
        ("stock_level &lt;", "invalid condition"),
        ("len([1, 2]) &gt; 1", "reads no facts"),
        ("", "has no condition"),
    ],
)
def test_import_rejects_an_unusable_start_condition(
    session: Session, condition: str, message: str
) -> None:
    _tenant, user = _make_tenant(session)
    start = (
        '<bpmn:startEvent id="StartEvent_condition">'
        "<bpmn:conditionalEventDefinition>"
        f'<bpmn:condition xsi:type="bpmn:tFormalExpression">{condition}'
        "</bpmn:condition></bpmn:conditionalEventDefinition></bpmn:startEvent>"
    )

    with pytest.raises(api.ValidationError, match=f"StartEvent_condition.*{message}"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=TENANT_ID,
                bpmn_identifier="conditional-start-invalid",
                user_id=user.id,
                source_bpmn_xml=_definitions(_process(start)),
            ),
        )


def test_import_keeps_conditional_event_subprocess_start(session: Session) -> None:
    _tenant, user = _make_tenant(session)
    handler = (
        '<bpmn:subProcess id="SubProcess_alert" triggeredByEvent="true">'
        '<bpmn:startEvent id="StartEvent_condition" isInterrupting="false">'
        f"{_CONDITION}</bpmn:startEvent>"
        '<bpmn:sequenceFlow id="Flow_alert" sourceRef="StartEvent_condition" '
        'targetRef="EndEvent_alert" />'
        '<bpmn:endEvent id="EndEvent_alert" /></bpmn:subProcess>'
    )
    bpmn_xml = _definitions(
        _process('<bpmn:startEvent id="StartEvent_manual" />').replace(
            "</bpmn:process>", handler + "</bpmn:process>"
        )
    )

    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=TENANT_ID,
            bpmn_identifier="conditional-event-subprocess",
            user_id=user.id,
            source_bpmn_xml=bpmn_xml,
        ),
    )

    assert definition.id is not None
    assert (
        session.scalars(
            select(ConditionalStartModel).where(
                ConditionalStartModel.definition_id == definition.id
            )
        ).all()
        == []
    )
