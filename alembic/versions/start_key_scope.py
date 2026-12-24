#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Scope process start idempotency by caller and process model."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "start_key_scope"
down_revision = "dmn_version_snapshot"
branch_labels = None
depends_on = None

_OLD_INDEX = "uq_process_instance_tenant_start_key"
_NEW_INDEX = "uq_process_instance_start_scope_key"
_TABLE = "process_instance"


def upgrade() -> None:
    op.add_column(_TABLE, sa.Column("start_caller_id", sa.String(255), nullable=True))
    op.drop_index(_OLD_INDEX, table_name=_TABLE)
    op.create_index(
        _NEW_INDEX,
        _TABLE,
        ["m8f_tenant_id", "start_caller_id", "process_model_identifier", "start_key"],
        unique=True,
    )


def downgrade() -> None:
    duplicate = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT 1 FROM process_instance WHERE start_key IS NOT NULL "
                "GROUP BY m8f_tenant_id, start_key HAVING COUNT(*) > 1 LIMIT 1"
            )
        )
        .first()
    )
    if duplicate is not None:
        raise RuntimeError(
            "Cannot remove caller and process-model start-key scope while a key "
            "is shared across scopes"
        )
    op.drop_index(_NEW_INDEX, table_name=_TABLE)
    op.create_index(_OLD_INDEX, _TABLE, ["m8f_tenant_id", "start_key"], unique=True)
    op.drop_column(_TABLE, "start_caller_id")
