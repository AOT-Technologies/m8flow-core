# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Track outside-lane ownership and backfill it and claim timestamps."""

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
    # Open claims held outside the lane (no candidate row, not a group member)
    # stay eligible only through the new flag.
    owned = sa.table(
        "work_item",
        sa.column("id", sa.Integer()),
        sa.column("actual_owner_id", sa.Integer()),
        sa.column("lane_assignment_id", sa.Integer()),
        sa.column("completed", sa.Boolean()),
        sa.column("owner_assigned_outside_lane", sa.Boolean()),
    )
    candidate = sa.table(
        "work_item_user",
        sa.column("work_item_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
    )
    member = sa.table(
        "user_group_assignment",
        sa.column("group_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
    )
    op.execute(
        owned.update()
        .where(
            owned.c.completed.is_(False),
            owned.c.actual_owner_id.is_not(None),
            owned.c.lane_assignment_id.is_not(None),
            ~sa.exists().where(
                candidate.c.work_item_id == owned.c.id,
                candidate.c.user_id == owned.c.actual_owner_id,
            ),
            ~sa.exists().where(
                member.c.group_id == owned.c.lane_assignment_id,
                member.c.user_id == owned.c.actual_owner_id,
            ),
        )
        .values(owner_assigned_outside_lane=True)
    )


def downgrade() -> None:
    op.drop_column("m8flow_tenant", "directory_managed_lanes")
    op.drop_column("work_item", "owner_assigned_outside_lane")
