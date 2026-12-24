#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Store typed process start input and idempotency keys."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "start_input_idempotency"
down_revision = "merge_task_assignment_retry"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "process_instance", sa.Column("start_input", sa.JSON(), nullable=True)
    )
    op.add_column(
        "process_instance", sa.Column("start_key", sa.String(255), nullable=True)
    )
    op.add_column(
        "process_instance",
        sa.Column("start_request_digest", sa.String(64), nullable=True),
    )
    op.create_index(
        "uq_process_instance_tenant_start_key",
        "process_instance",
        ["m8f_tenant_id", "start_key"],
        unique=True,
    )


def downgrade() -> None:
    op.drop_index("uq_process_instance_tenant_start_key", table_name="process_instance")
    op.drop_column("process_instance", "start_request_digest")
    op.drop_column("process_instance", "start_key")
    op.drop_column("process_instance", "start_input")
