#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier, Event, local
from typing import Any, cast

import pytest
from sqlalchemy import func, select
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.db import build_session_factory
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.task_definition import TaskDefinitionModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role

_START = datetime(2026, 12, 22, tzinfo=UTC)
_BPMN = """<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  id="StartKeyDefinitions" targetNamespace="urn:m8flow:start-key">
  <bpmn:process id="StartKeyProcess" isExecutable="true">
    <bpmn:startEvent id="start_key_start">
      <bpmn:outgoing>start_key_flow_1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="start_key_flow_1" sourceRef="start_key_start"
      targetRef="start_key_review" />
    <bpmn:userTask id="start_key_review" name="Review">
      <bpmn:incoming>start_key_flow_1</bpmn:incoming>
      <bpmn:outgoing>start_key_flow_2</bpmn:outgoing>
    </bpmn:userTask>
    <bpmn:sequenceFlow id="start_key_flow_2" sourceRef="start_key_review"
      targetRef="start_key_end" />
    <bpmn:endEvent id="start_key_end">
      <bpmn:incoming>start_key_flow_2</bpmn:incoming>
    </bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>
"""

_SHARED_TRANSACTION_BPMN = (
    Path(__file__).parent / "fixtures" / "signal_waiting.bpmn"
).read_text(encoding="utf-8")


def _postgres_only(engine) -> None:
    if engine.dialect.name != "postgresql":
        pytest.skip("start concurrency and process-kill checks require PostgreSQL")


def _seed(
    session: Session, suffix: str, source: str = _BPMN, *, commit: bool = True
) -> tuple[M8flowTenantModel, UserModel, int]:
    tenant = M8flowTenantModel(id=f"start-key-{suffix}", name=suffix, slug=suffix)
    user = UserModel(
        username=f"start-key-user-{suffix}",
        email=f"start-key-user-{suffix}@example.com",
        service=f"https://identity.example/realms/start-key-{suffix}",
        service_id=f"start-key-user-{suffix}",
    )
    session.add_all([tenant, user])
    session.flush()
    ensure_v1_role(
        session, tenant_id=tenant.id, role_name=ROLE_ADMIN, user_ids=[user.id]
    )
    definition = api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            tenant_id=tenant.id,
            bpmn_identifier=f"start-key-model-{suffix}",
            user_id=user.id,
            source_bpmn_xml=source,
        ),
    )
    if commit:
        session.commit()
    return tenant, user, definition.id


def _start(
    session: Session,
    *,
    tenant_id: str,
    user_id: int,
    definition_id: int,
    key: str,
) -> api.ProcessInstanceStartResult:
    return api.execute_command(
        session,
        api.InitializeProcessInstanceFromDefinitionCommand(
            tenant_id=tenant_id,
            bpmn_process_definition_id=definition_id,
            process_initiator_id=user_id,
            start_input={"key_in_form": key},
            start_key=key,
            start_caller_id="postgres-test-host",
            started_at=_START,
        ),
    )


def test_eight_concurrent_starts_with_one_key_create_one_instance(
    engine, session: Session
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, "concurrent")
    session_factory = build_session_factory(engine)

    def start_once() -> int:
        with session_factory() as worker:
            result = _start(
                worker,
                tenant_id=tenant.id,
                user_id=user.id,
                definition_id=definition_id,
                key="same-concurrent-key",
            )
            worker.commit()
            return result.instance.id

    with ThreadPoolExecutor(max_workers=8) as pool:
        instance_ids = list(pool.map(lambda _: start_once(), range(8)))

    assert len(set(instance_ids)) == 1
    assert (
        session.scalar(
            select(func.count())
            .select_from(ProcessInstanceModel)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.start_key == "same-concurrent-key",
            )
        )
        == 1
    )


def test_concurrent_distinct_key_starts_seed_new_model_task_definitions_once(
    engine: Engine, session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, "distinct-key-concurrent")
    assert (
        session.scalar(
            select(func.count())
            .select_from(TaskDefinitionModel)
            .where(
                TaskDefinitionModel.m8f_tenant_id == tenant.id,
                TaskDefinitionModel.bpmn_process_definition_id == definition_id,
            )
        )
        == 0
    )

    from m8flow_core.services import workflow_runtime

    original_upsert = workflow_runtime._upsert_task_definition_from_payload
    first_definition_lookups = Barrier(6)
    thread_state = local()

    def synchronize_first_definition_lookup(
        *args: Any, **kwargs: Any
    ) -> TaskDefinitionModel:
        if not getattr(thread_state, "waited", False):
            thread_state.waited = True
            first_definition_lookups.wait(timeout=30)
        return original_upsert(*args, **kwargs)

    monkeypatch.setattr(
        workflow_runtime,
        "_upsert_task_definition_from_payload",
        synchronize_first_definition_lookup,
    )
    session_factory = build_session_factory(engine)

    def start_once(worker_number: int) -> tuple[int, bool, bool]:
        with session_factory() as worker:
            result = _start(
                worker,
                tenant_id=tenant.id,
                user_id=user.id,
                definition_id=definition_id,
                key=f"distinct-key-{worker_number}",
            )
            worker.commit()
            return (
                result.instance.id,
                result.created,
                result.instance.workflow_state_json is not None,
            )

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(start_once, range(6)))

    assert len({instance_id for instance_id, _, _ in results}) == 6
    assert all(created for _, created, _ in results)
    assert all(has_workflow_state for _, _, has_workflow_state in results)
    assert (
        session.scalar(
            select(func.count())
            .select_from(TaskDefinitionModel)
            .where(
                TaskDefinitionModel.m8f_tenant_id == tenant.id,
                TaskDefinitionModel.bpmn_process_definition_id == definition_id,
            )
        )
        > 0
    )


def test_keyed_start_with_uncommitted_definition_runs_in_caller_transaction(
    engine, session: Session
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, "uncommitted", commit=False)

    first = _start(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        definition_id=definition_id,
        key="uncommitted-definition-key",
    )
    repeated = _start(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        definition_id=definition_id,
        key="uncommitted-definition-key",
    )

    assert first.created is True
    assert first.instance.workflow_state_json is not None
    assert first.instance.execution_started_at is not None
    assert repeated.created is False
    assert repeated.instance.id == first.instance.id


def test_keyed_start_retry_after_caller_rollback_runs_workflow_again(
    engine, session: Session
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, "caller-rollback")
    first = _start(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        definition_id=definition_id,
        key="caller-rollback-key",
    )
    process_instance_id = first.instance.id

    assert first.created is True
    assert first.instance.workflow_state_json is not None
    assert first.instance.execution_started_at is not None

    session.rollback()
    rolled_back_instance = session.scalar(
        select(ProcessInstanceModel).where(
            ProcessInstanceModel.m8f_tenant_id == tenant.id,
            ProcessInstanceModel.id == process_instance_id,
        )
    )
    assert rolled_back_instance is not None
    assert rolled_back_instance.execution_started_at is None
    assert rolled_back_instance.workflow_state_json is None

    retried = _start(
        session,
        tenant_id=tenant.id,
        user_id=user.id,
        definition_id=definition_id,
        key="caller-rollback-key",
    )
    session.commit()

    assert retried.created is False
    assert retried.instance.id == process_instance_id
    assert retried.instance.workflow_state_json is not None
    assert retried.instance.execution_started_at is not None


def test_connection_bound_concurrent_keyed_start_claims_once(
    engine, session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, "connection-concurrent")
    first_claimed = Event()
    release_first = Event()
    thread_state = local()

    from m8flow_core.services import workflow_runtime

    original_claim = workflow_runtime._claim_start_execution_before_first_step
    original_build = workflow_runtime._build_workflow

    def fail_build(**_kwargs: Any) -> None:
        raise RuntimeError("leave a persisted keyed instance for claim contention")

    monkeypatch.setattr(workflow_runtime, "_build_workflow", fail_build)
    with pytest.raises(RuntimeError, match="leave a persisted keyed instance"):
        _start(
            session,
            tenant_id=tenant.id,
            user_id=user.id,
            definition_id=definition_id,
            key="connection-concurrent-key",
        )
    monkeypatch.setattr(workflow_runtime, "_build_workflow", original_build)
    process_instance_id = session.scalar(
        select(ProcessInstanceModel.id).where(
            ProcessInstanceModel.m8f_tenant_id == tenant.id,
            ProcessInstanceModel.start_key == "connection-concurrent-key",
        )
    )
    assert process_instance_id is not None
    session.commit()

    command = api.InitializeProcessInstanceWorkflowCommand(
        tenant_id=tenant.id,
        process_instance_id=process_instance_id,
        bpmn_xml=_BPMN,
        started_at=_START,
    )

    def has_workflow_state(connection: Connection, instance_id: int) -> bool:
        with Session(bind=connection, autoflush=False) as state_session:
            instance = state_session.get(ProcessInstanceModel, instance_id)
            return instance is not None and instance.workflow_state_json is not None

    def pause_first_after_claim(*args: Any, **kwargs: Any) -> bool:
        claimed = original_claim(*args, **kwargs)
        if claimed and getattr(thread_state, "pause_after_claim", False):
            first_claimed.set()
            if not release_first.wait(timeout=30):
                raise TimeoutError("the concurrent Connection start did not finish")
        return claimed

    monkeypatch.setattr(
        workflow_runtime,
        "_claim_start_execution_before_first_step",
        pause_first_after_claim,
    )

    def first_start() -> tuple[int, bool]:
        with engine.connect() as connection:
            transaction = connection.begin()
            thread_state.pause_after_claim = True
            result = cast(
                ProcessInstanceModel, api.execute_command(connection, command)
            )
            transaction.commit()
            return result.id, has_workflow_state(connection, result.id)

    with ThreadPoolExecutor(max_workers=1) as pool:
        first_future = pool.submit(first_start)
        try:
            assert first_claimed.wait(timeout=30)
            with engine.connect() as connection:
                transaction = connection.begin()
                repeated = cast(
                    ProcessInstanceModel, api.execute_command(connection, command)
                )
                repeated_has_state = has_workflow_state(connection, repeated.id)
                transaction.rollback()
        finally:
            release_first.set()
        first_instance_id, first_has_state = first_future.result(timeout=30)

    assert repeated.created is False
    assert repeated.id == first_instance_id
    assert repeated_has_state is False
    assert first_has_state is True


def test_shared_transaction_key_conflict_uses_savepoint_and_one_instance(
    engine, session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(
        session, "shared-concurrent", _SHARED_TRANSACTION_BPMN
    )
    session_factory = build_session_factory(engine)
    initial_lookups = Barrier(8)
    thread_state = local()

    from m8flow_core.services import workflow_runtime

    find_start_key = workflow_runtime._find_start_key

    def synchronize_initial_lookup(*args, **kwargs):
        if not getattr(thread_state, "waited", False):
            thread_state.waited = True
            initial_lookups.wait(timeout=30)
        return find_start_key(*args, **kwargs)

    monkeypatch.setattr(workflow_runtime, "_find_start_key", synchronize_initial_lookup)

    def start_once(worker_number: int) -> tuple[int, bool]:
        with session_factory() as worker:
            marker_id = f"start-key-savepoint-marker-{worker_number}"
            worker.add(
                M8flowTenantModel(
                    id=marker_id,
                    name=marker_id,
                    slug=marker_id,
                )
            )
            worker.flush()
            result = _start(
                worker,
                tenant_id=tenant.id,
                user_id=user.id,
                definition_id=definition_id,
                key="same-shared-transaction-key",
            )
            worker.commit()
            return result.instance.id, result.created

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(start_once, range(8)))

    assert len({instance_id for instance_id, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    assert (
        session.scalar(
            select(func.count())
            .select_from(ProcessInstanceModel)
            .where(
                ProcessInstanceModel.m8f_tenant_id == tenant.id,
                ProcessInstanceModel.start_key == "same-shared-transaction-key",
            )
        )
        == 1
    )
    assert (
        session.scalar(
            select(func.count())
            .select_from(M8flowTenantModel)
            .where(M8flowTenantModel.id.like("start-key-savepoint-marker-%"))
        )
        == 8
    )


@pytest.mark.parametrize("crash_point", ["before_marker", "after_marker"])
def test_child_process_crash_windows_are_idempotent(
    engine,
    session: Session,
    crash_point: str,
) -> None:
    _postgres_only(engine)
    tenant, user, definition_id = _seed(session, f"crash-{crash_point}")
    database_url = engine.url.render_as_string(hide_password=False)
    child_source = r"""
import os
import sys
from sqlalchemy.orm import Session
from m8flow_core import api
from m8flow_core.db import build_engine
import m8flow_core.services.workflow_runtime as runtime

database_url, tenant_id, user_id, definition_id, key, point = sys.argv[1:]
engine = build_engine(database_url)
session = Session(bind=engine)
if point == "before_marker":
    runtime._claim_start_execution_independently = lambda *args, **kwargs: os._exit(71)
else:
    original = runtime._claim_start_execution_independently
    def claim_then_exit(*args, **kwargs):
        original(*args, **kwargs)
        os._exit(72)
    runtime._claim_start_execution_independently = claim_then_exit
api.execute_command(session, api.InitializeProcessInstanceFromDefinitionCommand(
    tenant_id=tenant_id,
    bpmn_process_definition_id=int(definition_id),
    process_initiator_id=int(user_id),
    start_input={"key_in_form": key},
    start_key=key,
    start_caller_id="postgres-test-host",
))
"""
    key = f"crash-key-{crash_point}"
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            child_source,
            database_url,
            tenant.id,
            str(user.id),
            str(definition_id),
            key,
            crash_point,
        ],
        cwd=Path(__file__).resolve().parents[1],
        check=False,
        timeout=60,
        capture_output=True,
        text=True,
        env=os.environ.copy(),
    )
    assert child.returncode == (71 if crash_point == "before_marker" else 72), (
        child.stdout,
        child.stderr,
    )

    if crash_point == "before_marker":
        session_factory = build_session_factory(engine)

        def retry_start() -> tuple[int, bool]:
            with session_factory() as worker:
                result = _start(
                    worker,
                    tenant_id=tenant.id,
                    user_id=user.id,
                    definition_id=definition_id,
                    key=key,
                )
                worker.commit()
                return result.instance.id, result.created

        with ThreadPoolExecutor(max_workers=8) as pool:
            retries = list(pool.map(lambda _: retry_start(), range(8)))
        assert len({instance_id for instance_id, _ in retries}) == 1
        result = _start(
            session,
            tenant_id=tenant.id,
            user_id=user.id,
            definition_id=definition_id,
            key=key,
        )
    else:
        result = _start(
            session,
            tenant_id=tenant.id,
            user_id=user.id,
            definition_id=definition_id,
            key=key,
        )
    session.commit()

    assert result.created is False
    if crash_point == "before_marker":
        assert result.instance.workflow_state_json is not None
        assert (
            session.scalar(
                select(func.count())
                .select_from(WorkItemModel)
                .where(
                    WorkItemModel.m8f_tenant_id == tenant.id,
                    WorkItemModel.process_instance_id == result.instance.id,
                )
            )
            == 1
        )
    else:
        assert result.instance.execution_started_at is not None
        assert result.instance.workflow_state_json is None
