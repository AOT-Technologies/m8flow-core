#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Route internal and external messages within one collaboration group."""

from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_engine, create_schema
from m8flow_core.models import M8flowTenantModel, ProcessInstanceModel, UserModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role


def main() -> None:
    engine = build_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    tenant = "correlation-demo"
    source = (
        Path(__file__).resolve().parents[1]
        / "tests/fixtures/correlated-collaboration.bpmn"
    )
    with Session(engine) as session, session.begin():
        user = UserModel(
            username="operator",
            email="operator@example.test",
            service="https://example.test/realms/demo",
            service_id="operator",
            realm_identifier=tenant,
        )
        session.add_all(
            [M8flowTenantModel(id=tenant, name="Orders", slug=tenant), user]
        )
        session.flush()
        ensure_v1_role(
            session, tenant_id=tenant, role_name=ROLE_ADMIN, user_ids=[user.id]
        )
        actor = user.id
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id=tenant,
                bpmn_identifier="correlated-orders",
                user_id=actor,
                source_bpmn_xml=source.read_bytes(),
            ),
        )

        def start(process: str, order: int, group: str = "order-group") -> int:
            return api.execute_command(
                session,
                api.InitializeProcessInstanceFromDefinitionCommand(
                    tenant_id=tenant,
                    bpmn_process_definition_id=definition.id,
                    process_initiator_id=actor,
                    bpmn_process_id=process,
                    collaboration_correlation_key=group,
                    submission_metadata={"order_id": str(order), "region": "west"},
                ),
            ).id

        first = start("Receiver", 17)
        second = start("Receiver", 18)
        other_group = start("Receiver", 17, "another-group")
        start("Sender", 17)
    with Session(engine) as session, session.begin():
        assert (
            api.run_due_scheduler_jobs(session, tenant_id=tenant, now=datetime.now(UTC))
            == 1
        )
        assert session.get(ProcessInstanceModel, first).status == "complete"
        assert session.get(ProcessInstanceModel, second).status == "waiting"
        assert session.get(ProcessInstanceModel, other_group).status == "waiting"
        print(
            "Internal delivery selected order 17; "
            "order 18 and the other group still wait."
        )
        receipt = api.execute_command(
            session,
            api.CorrelateMessageCommand(
                tenant_id=tenant,
                message_name="Order received",
                user_id=actor,
                delivery_id="order-18",
                payload={"order": {"id": 18, "region": "west"}},
                collaboration_correlation_key="order-group",
            ),
        )
        assert receipt.process_instance_id == second
        print("External delivery selected order 18 in order-group.")
    engine.dispose()


if __name__ == "__main__":
    main()
