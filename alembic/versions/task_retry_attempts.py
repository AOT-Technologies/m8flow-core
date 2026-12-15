#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add durable manual task retry attempts."""

import sqlalchemy as sa
from alembic import op

revision = "task_retry_attempts"
down_revision = "message_correlation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "task_retry_attempt",
        sa.Column("m8f_tenant_id", sa.String(255), nullable=False),
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("process_instance_id", sa.Integer(), nullable=False),
        sa.Column("task_run_id", sa.String(36), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("actor_user_id", sa.Integer(), nullable=True),
        sa.Column("request_metadata", sa.JSON(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("outcome", sa.String(20), nullable=False),
        sa.Column("failure_type", sa.String(255), nullable=True),
        sa.Column("failure_message", sa.String(4000), nullable=True),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id"], ["m8flow_tenant.id"], name="m8f_task_retry_tenant_fk"
        ),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id", "process_instance_id"],
            ["process_instance.m8f_tenant_id", "process_instance.id"],
            ondelete="CASCADE",
            name="m8f_task_retry_instance_fk",
        ),
        sa.ForeignKeyConstraint(
            ["actor_user_id"], ["user.id"], name="m8f_task_retry_actor_fk"
        ),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "task_run_id",
            "attempt_number",
            name="m8f_task_retry_run_attempt_key",
        ),
        sa.CheckConstraint(
            "attempt_number > 0", name="m8f_task_retry_positive_attempt"
        ),
        sa.CheckConstraint(
            "outcome IN ('running', 'succeeded', 'failed')",
            name="m8f_task_retry_outcome",
        ),
    )
    op.create_index(
        "m8f_task_retry_instance_run",
        "task_retry_attempt",
        ["m8f_tenant_id", "process_instance_id", "task_run_id"],
    )
    op.create_index(
        "ix_task_retry_attempt_m8f_tenant_id",
        "task_retry_attempt",
        ["m8f_tenant_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_task_retry_attempt_m8f_tenant_id", table_name="task_retry_attempt"
    )
    op.drop_index("m8f_task_retry_instance_run", table_name="task_retry_attempt")
    op.drop_table("task_retry_attempt")
