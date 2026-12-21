#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Track task claim time and assignment audit details."""

import sqlalchemy as sa
from alembic import op

revision = "20261216_0010"
down_revision = "20261215_0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    inspector = sa.inspect(op.get_bind())
    if "claimed_at" not in {
        column["name"] for column in inspector.get_columns("work_item")
    }:
        op.add_column("work_item", sa.Column("claimed_at", sa.DateTime(timezone=True)))
    if "assignment" not in {
        column["name"] for column in inspector.get_columns("process_instance_event")
    }:
        op.add_column("process_instance_event", sa.Column("assignment", sa.JSON()))


def downgrade() -> None:
    op.drop_column("process_instance_event", "assignment")
    op.drop_column("work_item", "claimed_at")
