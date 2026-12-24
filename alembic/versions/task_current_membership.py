# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Track outside-lane ownership and backfill claim timestamps."""

import sqlalchemy as sa
from alembic import op

revision = "task_current_membership"
down_revision = "task_search_variables"
branch_labels = None
depends_on = None


def upgrade() -> None:
    inspector = sa.inspect(op.get_bind())
    if "owner_assigned_outside_lane" not in {
        column["name"] for column in inspector.get_columns("work_item")
    }:
        op.add_column(
            "work_item",
            sa.Column(
                "owner_assigned_outside_lane",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
        )
    if "directory_managed_lanes" not in {
        column["name"] for column in inspector.get_columns("m8flow_tenant")
    }:
        op.add_column(
            "m8flow_tenant",
            sa.Column(
                "directory_managed_lanes",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
        )
    item = sa.table(
        "work_item",
        sa.column("actual_owner_id", sa.Integer()),
        sa.column("claimed_at", sa.DateTime(timezone=True)),
        sa.column("updated_at", sa.DateTime(timezone=True)),
        sa.column("completed", sa.Boolean()),
    )
    op.execute(
        item.update()
        .where(
            item.c.completed.is_(False),
            item.c.actual_owner_id.is_not(None),
            item.c.claimed_at.is_(None),
            item.c.updated_at.is_not(None),
        )
        .values(claimed_at=item.c.updated_at)
    )


def downgrade() -> None:
    op.drop_column("m8flow_tenant", "directory_managed_lanes")
    op.drop_column("work_item", "owner_assigned_outside_lane")
