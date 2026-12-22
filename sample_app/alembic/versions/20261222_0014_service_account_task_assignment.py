#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Identify service accounts in the sample schema."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261222_0014"
down_revision = "20261222_0013"
branch_labels = None
depends_on = None


def upgrade() -> None:
    columns = {
        column["name"] for column in sa.inspect(op.get_bind()).get_columns("user")
    }
    if "is_service_account" not in columns:
        op.add_column(
            "user", sa.Column("is_service_account", sa.Boolean(), nullable=True)
        )


def downgrade() -> None:
    columns = {
        column["name"] for column in sa.inspect(op.get_bind()).get_columns("user")
    }
    if "is_service_account" in columns:
        op.drop_column("user", "is_service_account")
