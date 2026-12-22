#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Identify service accounts for human task assignment."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "service_account_task_assignment"
down_revision = "interrupted_start_marker"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("user", sa.Column("is_service_account", sa.Boolean(), nullable=True))


def downgrade() -> None:
    op.drop_column("user", "is_service_account")
