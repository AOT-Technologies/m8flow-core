#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add process start input and idempotency fields to the sample schema."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261222_0012"
down_revision = "20261221_0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    columns = {
        column["name"] for column in sa.inspect(bind).get_columns("process_instance")
    }
    for column in (
        sa.Column("start_input", sa.JSON(), nullable=True),
        sa.Column("start_key", sa.String(255), nullable=True),
        sa.Column("start_request_digest", sa.String(64), nullable=True),
    ):
        if column.name not in columns:
            op.add_column("process_instance", column)
    indexes = {
        index["name"] for index in sa.inspect(bind).get_indexes("process_instance")
    }
    if "uq_process_instance_tenant_start_key" not in indexes:
        op.create_index(
            "uq_process_instance_tenant_start_key",
            "process_instance",
            ["m8f_tenant_id", "start_key"],
            unique=True,
        )


def downgrade() -> None:
    bind = op.get_bind()
    indexes = {
        index["name"] for index in sa.inspect(bind).get_indexes("process_instance")
    }
    if "uq_process_instance_tenant_start_key" in indexes:
        op.drop_index(
            "uq_process_instance_tenant_start_key", table_name="process_instance"
        )
    columns = {
        column["name"] for column in sa.inspect(bind).get_columns("process_instance")
    }
    for name in ("start_request_digest", "start_key", "start_input"):
        if name in columns:
            op.drop_column("process_instance", name)
