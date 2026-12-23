#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("migration_path", "table_sql", "insert_sql", "error_message"),
    [
        (
            "alembic/versions/dmn_version_snapshot.py",
            "CREATE TABLE process_model_bpmn_version ("
            "m8f_tenant_id TEXT, process_model_identifier TEXT, "
            "bpmn_xml_hash TEXT, dmn_xml_hash TEXT)",
            "INSERT INTO process_model_bpmn_version VALUES "
            "('tenant', 'model', 'bpmn-hash', 'dmn-one'), "
            "('tenant', 'model', 'bpmn-hash', 'dmn-two')",
            "multiple DMN snapshots",
        ),
        (
            "sample_app/alembic/versions/20261222_0016_dmn_version_snapshot.py",
            "CREATE TABLE process_model_bpmn_version ("
            "m8f_tenant_id TEXT, process_model_identifier TEXT, "
            "bpmn_xml_hash TEXT, dmn_xml_hash TEXT)",
            "INSERT INTO process_model_bpmn_version VALUES "
            "('tenant', 'model', 'bpmn-hash', 'dmn-one'), "
            "('tenant', 'model', 'bpmn-hash', 'dmn-two')",
            "multiple DMN snapshots",
        ),
        (
            "alembic/versions/start_key_scope.py",
            "CREATE TABLE process_instance (m8f_tenant_id TEXT, start_key TEXT, "
            "start_caller_id TEXT, process_model_identifier TEXT)",
            "INSERT INTO process_instance VALUES "
            "('tenant', 'same-key', 'caller-one', 'model-one'), "
            "('tenant', 'same-key', 'caller-two', 'model-two')",
            "key is shared across scopes",
        ),
        (
            "sample_app/alembic/versions/20261222_0017_start_key_scope.py",
            "CREATE TABLE process_instance (m8f_tenant_id TEXT, start_key TEXT, "
            "start_caller_id TEXT, process_model_identifier TEXT)",
            "INSERT INTO process_instance VALUES "
            "('tenant', 'same-key', 'caller-one', 'model-one'), "
            "('tenant', 'same-key', 'caller-two', 'model-two')",
            "key is shared across scopes",
        ),
    ],
)
def test_downgrade_rejects_data_that_breaks_legacy_uniqueness(
    tmp_path: Path,
    migration_path: str,
    table_sql: str,
    insert_sql: str,
    error_message: str,
) -> None:
    spec = importlib.util.spec_from_file_location(
        f"migration_{Path(migration_path).stem}", ROOT / migration_path
    )
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)

    engine = sa.create_engine(f"sqlite+pysqlite:///{tmp_path / 'downgrade.db'}")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(table_sql)
            connection.exec_driver_sql(insert_sql)
        with engine.connect() as connection:
            with Operations.context(MigrationContext.configure(connection)):
                with pytest.raises(RuntimeError, match=error_message):
                    migration.downgrade()
    finally:
        engine.dispose()
