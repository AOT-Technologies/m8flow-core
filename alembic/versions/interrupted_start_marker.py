#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Track when a keyed start may have begun workflow execution."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "interrupted_start_marker"
down_revision = "start_input_idempotency"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "process_instance",
        sa.Column("execution_started_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("process_instance", "execution_started_at")
