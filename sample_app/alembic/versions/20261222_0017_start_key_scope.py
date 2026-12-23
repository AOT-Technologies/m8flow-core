#
# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Scope process start idempotency by caller and process model."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261222_0017"
down_revision = "20261222_0016"
branch_labels = None
depends_on = None

_OLD_INDEX = "uq_process_instance_tenant_start_key"
_NEW_INDEX = "uq_process_instance_start_scope_key"
_TABLE = "process_instance"


def upgrade() -> None:
    bind = op.get_bind()
    columns = {column["name"] for column in sa.inspect(bind).get_columns(_TABLE)}
    indexes = {index["name"] for index in sa.inspect(bind).get_indexes(_TABLE)}
    if "start_caller_id" not in columns:
        op.add_column(
            _TABLE, sa.Column("start_caller_id", sa.String(255), nullable=True)
        )
    if _OLD_INDEX in indexes:
        op.drop_index(_OLD_INDEX, table_name=_TABLE)
    if _NEW_INDEX not in indexes:
        op.create_index(
            _NEW_INDEX,
            _TABLE,
            [
                "m8f_tenant_id",
                "start_caller_id",
                "process_model_identifier",
                "start_key",
            ],
            unique=True,
        )


def downgrade() -> None:
    bind = op.get_bind()
    duplicate = bind.execute(
        sa.text(
            "SELECT 1 FROM process_instance WHERE start_key IS NOT NULL "
            "GROUP BY m8f_tenant_id, start_key HAVING COUNT(*) > 1 LIMIT 1"
        )
    ).first()
    if duplicate is not None:
        raise RuntimeError(
            "Cannot remove caller and process-model start-key scope while a key "
            "is shared across scopes"
        )
    indexes = {index["name"] for index in sa.inspect(bind).get_indexes(_TABLE)}
    if _NEW_INDEX in indexes:
        op.drop_index(_NEW_INDEX, table_name=_TABLE)
    if _OLD_INDEX not in indexes:
        op.create_index(_OLD_INDEX, _TABLE, ["m8f_tenant_id", "start_key"], unique=True)
    columns = {column["name"] for column in sa.inspect(bind).get_columns(_TABLE)}
    if "start_caller_id" in columns:
        op.drop_column(_TABLE, "start_caller_id")
