#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Run a persisted signal/timer gateway race with either event winning."""

from __future__ import annotations

import argparse
import time
from datetime import UTC, datetime
from pathlib import Path

from signal_event_gateway import add_tenant, start_instance
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_engine, create_schema
from m8flow_core.models import SchedulerJobModel


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--winner", choices=("signal", "timer"), default="signal")
    winner = parser.parse_args().winner
    engine = build_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    tenant_id = "signal-timer-example"
    xml = (
        (
            Path(__file__).resolve().parents[1]
            / "tests/fixtures/signal_timer_gateway.bpmn"
        )
        .read_text(encoding="utf-8")
        .replace(
            "<timeDate>'2099-01-01T00:00:00+00:00'</timeDate>",
            "<timeDuration>'PT1S'</timeDuration>",
        )
    )
    with Session(engine) as session:
        user_id = add_tenant(session, tenant_id, datetime.now(UTC))
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id, "signal-timer-race", user_id, source_bpmn_xml=xml
            ),
        )
        instance = start_instance(session, tenant_id, user_id, definition.id)
        assert instance.status == "waiting"
        assert session.scalar(select(SchedulerJobModel)) is not None
        api.execute_command(
            session, api.PublishSignalCommand(tenant_id, "Notice", user_id, "race")
        )
        session.commit()
        print("Committed gateway wait and queued Notice publication.")

    if winner == "timer":
        time.sleep(2.1)
        with Session(engine) as session:
            assert api.run_due_scheduler_jobs(session, tenant_id=tenant_id) == 1
            session.commit()
    with Session(engine) as session:
        deliveries = api.run_signal_deliveries(session, tenant_id=tenant_id)
        assert [r.status for r in deliveries] == [
            "skipped" if winner == "timer" else "delivered"
        ]
        session.commit()
    with Session(engine) as session:
        tasks = api.get_pending_tasks(session, tenant_id=tenant_id, user_id=user_id)
        assert [task.task_name for task in tasks] == [f"{winner}_won"]
        assert session.scalar(select(SchedulerJobModel)) is None
        assert api.run_due_scheduler_jobs(session, tenant_id=tenant_id) == 0
        assert api.run_signal_deliveries(session, tenant_id=tenant_id) == []
        print(f"Only {winner}_won is available; late polls cannot reopen the race.")
    engine.dispose()


if __name__ == "__main__":
    main()
