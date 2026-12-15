#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add persisted progress for Parallel Multiple Signal Starts."""

import sqlalchemy as sa
from alembic import op

revision = "20261210_0008"
down_revision = "20261117_0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if sa.inspect(op.get_bind()).has_table("signal_start_progress"):
        return
    op.create_table(
        "signal_start_progress",
        sa.Column(
            "m8f_tenant_id",
            sa.String(255),
            sa.ForeignKey("m8flow_tenant.id"),
            primary_key=True,
        ),
        sa.Column("subscription_id", sa.Integer(), primary_key=True),
        sa.Column("publication_id", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id", "subscription_id"],
            ["signal_subscription.m8f_tenant_id", "signal_subscription.id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id", "publication_id"],
            ["signal_publication.m8f_tenant_id", "signal_publication.id"],
        ),
    )


def downgrade() -> None:
    op.execute("UPDATE signal_registry_state SET version = 1 WHERE version = 2")
    op.execute(
        "UPDATE signal_delivery SET status = 'skipped', "
        "last_error = 'Multiple Signal Starts are unavailable after schema downgrade', "
        "delivered_at = CURRENT_TIMESTAMP "
        "WHERE status = 'pending' AND EXISTS (SELECT 1 FROM signal_subscription "
        "WHERE signal_subscription.m8f_tenant_id = signal_delivery.m8f_tenant_id "
        "AND signal_subscription.id = signal_delivery.subscription_id "
        "AND (subscription_key LIKE 'parallel-start:%' "
        "OR subscription_key LIKE 'multiple-start:%'))"
    )
    op.execute(
        "UPDATE signal_subscription SET active = false "
        "WHERE subscription_key LIKE 'parallel-start:%' "
        "OR subscription_key LIKE 'multiple-start:%'"
    )
    op.drop_table("signal_start_progress")
