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
from m8flow_core.models.conditional_starts import ConditionalStartModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

VALID_BPMN_PATH = Path(__file__).with_name("fixtures") / "invoice_approval_poc.bpmn"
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
