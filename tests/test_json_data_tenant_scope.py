#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, local

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from m8flow_core.db import build_session_factory
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.tenant import M8flowTenantModel


def _add_tenant(session, tenant_id: str) -> None:
    session.add(
        M8flowTenantModel(
            id=tenant_id,
            name=tenant_id,
            slug=tenant_id,
        )
    )
    session.flush()


def test_equal_payload_hashes_are_isolated_by_tenant(session) -> None:
    _add_tenant(session, "tenant-a")
    _add_tenant(session, "tenant-b")

    hash_a = JsonDataModel.create_or_update_from_payload(
        session, "tenant-a", {"shared": True}
    )
    hash_b = JsonDataModel.create_or_update_from_payload(
        session, "tenant-b", {"shared": True}
    )
    session.flush()

    assert hash_a == hash_b
    assert JsonDataModel.get_for_tenant(session, "tenant-a", hash_a) is not None
    assert JsonDataModel.get_for_tenant(session, "tenant-b", hash_b) is not None
    assert JsonDataModel.get_for_tenant(session, "tenant-a", "missing") is None
    assert session.scalar(select(func.count()).select_from(JsonDataModel)) == 2


def test_payload_update_does_not_cross_tenant_boundary(session) -> None:
    _add_tenant(session, "tenant-a")
    _add_tenant(session, "tenant-b")

    payload_hash = JsonDataModel.create_or_update_from_payload(
        session, "tenant-a", {"value": "original"}
    )
    JsonDataModel.create_or_update_from_payload(
        session, "tenant-b", {"value": "original"}
    )
    updated_hash = JsonDataModel.create_or_update_from_payload(
        session, "tenant-a", {"value": "updated"}
    )
    session.flush()

    assert JsonDataModel.get_for_tenant(session, "tenant-a", payload_hash).data == {
        "value": "original"
    }
    assert JsonDataModel.get_for_tenant(session, "tenant-b", payload_hash).data == {
        "value": "original"
    }
    assert JsonDataModel.get_for_tenant(session, "tenant-a", updated_hash).data == {
        "value": "updated"
    }
    assert JsonDataModel.get_for_tenant(session, "tenant-b", updated_hash) is None


def test_concurrent_same_tenant_payload_insert_is_idempotent(
    engine, session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    if engine.dialect.name != "postgresql":
        pytest.skip("Concurrent JSON payload inserts require PostgreSQL")

    tenant_id = "tenant-concurrent-json"
    _add_tenant(session, tenant_id)
    session.commit()

    session_factory = build_session_factory(engine)
    both_lookups_missed = Barrier(2)
    thread_state = local()
    original_lookup = JsonDataModel.get_for_tenant

    def synchronized_lookup(
        cls: type[JsonDataModel],
        worker: Session,
        lookup_tenant_id: str,
        payload_hash: str,
    ) -> JsonDataModel | None:
        record = original_lookup(worker, lookup_tenant_id, payload_hash)
        if (
            worker is not session
            and lookup_tenant_id == tenant_id
            and not getattr(thread_state, "waited", False)
        ):
            thread_state.waited = True
            both_lookups_missed.wait(timeout=30)
        return record

    monkeypatch.setattr(
        JsonDataModel, "get_for_tenant", classmethod(synchronized_lookup)
    )

    def insert_payload() -> str:
        with session_factory() as worker:
            payload_hash = JsonDataModel.create_or_update_from_payload(
                worker, tenant_id, {"same": "payload"}
            )
            worker.commit()
            return payload_hash

    with ThreadPoolExecutor(max_workers=2) as pool:
        hashes = list(pool.map(lambda _: insert_payload(), range(2)))

    assert hashes[0] == hashes[1]
    assert (
        session.scalar(
            select(func.count())
            .select_from(JsonDataModel)
            .where(
                JsonDataModel.m8f_tenant_id == tenant_id,
                JsonDataModel.hash == hashes[0],
            )
        )
        == 1
    )
    assert JsonDataModel.get_for_tenant(session, tenant_id, hashes[0]).data == {
        "same": "payload"
    }
