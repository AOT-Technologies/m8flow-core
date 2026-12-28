#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models import (
    BpmnProcessModel,
    M8flowTenantModel,
    ProcessInstanceModel,
    UserModel,
)
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

STARTS = 10
FIXTURES = Path(__file__).parents[1] / "tests/fixtures"


@pytest.mark.parametrize(
    "fixture", ["invoice_approval_poc.bpmn", "signal_waiting.bpmn"]
)
def test_simultaneous_starts_create_one_instance(
    postgres_engine: Engine, fixture: str
) -> None:
    tenant_id = "business-key-" + uuid4().hex
    with Session(postgres_engine) as session:
        user = UserModel(username=tenant_id, service=tenant_id, service_id=tenant_id)
        session.add_all(
            [M8flowTenantModel(id=tenant_id, name=tenant_id, slug=tenant_id), user]
        )
        session.flush()
        user_id = user.id
        ensure_v1_role(
            session, tenant_id=tenant_id, role_name=ROLE_ADMIN, user_ids=[user_id]
        )
        definition_id = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant_id,
                bpmn_identifier="orders/create",
                user_id=user_id,
                source_bpmn_xml=(FIXTURES / fixture).read_text(encoding="utf-8"),
            ),
        ).id
        session.commit()
    ready = Barrier(STARTS)

    def start(_: int) -> tuple[str, int]:
        with Session(postgres_engine) as session:
            ready.wait(timeout=20)
            try:
                instance = api.execute_command(
                    session,
                    api.InitializeProcessInstanceFromDefinitionCommand(
                        tenant_id=tenant_id,
                        bpmn_process_definition_id=definition_id,
                        process_initiator_id=user_id,
                        business_key="ORD-1001",
                    ),
                )
                session.commit()
            except api.DuplicateBusinessKeyError as exc:
                session.commit()
                return "duplicate", exc.process_instance_id
            return "started", instance.id

    with ThreadPoolExecutor(max_workers=STARTS) as pool:
        results = list(pool.map(start, range(STARTS), timeout=60))

    with Session(postgres_engine) as session:
        [instance_id] = session.scalars(
            select(ProcessInstanceModel.id).where(
                ProcessInstanceModel.m8f_tenant_id == tenant_id
            )
        )
        assert (
            session.scalar(
                select(func.count())
                .select_from(BpmnProcessModel)
                .where(BpmnProcessModel.m8f_tenant_id == tenant_id)
            )
            == 1
        )
    assert sorted(results) == sorted(
        [("started", instance_id)] + [("duplicate", instance_id)] * (STARTS - 1)
    )
