#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Track the start execution marker in the sample schema."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261222_0013"
down_revision = "20261222_0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    columns = {
        column["name"]
        for column in sa.inspect(op.get_bind()).get_columns("process_instance")
    }
    if "execution_started_at" not in columns:
        op.add_column(
            "process_instance",
            sa.Column(
                "execution_started_at", sa.DateTime(timezone=True), nullable=True
            ),
        )


def downgrade() -> None:
    columns = {
        column["name"]
        for column in sa.inspect(op.get_bind()).get_columns("process_instance")
    }
    if "execution_started_at" in columns:
        op.drop_column("process_instance", "execution_started_at")
