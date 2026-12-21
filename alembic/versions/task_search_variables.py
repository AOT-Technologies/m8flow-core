# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Store typed live and historical variable values for task search."""

import sqlalchemy as sa
from alembic import op

revision = "task_search_variables"
down_revision = "merge_task_assignment_retry"
branch_labels = None
depends_on = None

TABLE = "task_search_variable"


def upgrade() -> None:
    op.create_table(
        "task_search_configuration",
        sa.Column(
            "m8f_tenant_id",
            sa.String(255),
            sa.ForeignKey("m8flow_tenant.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("process_model_identifier", sa.String(255), primary_key=True),
        sa.Column("version", sa.String(32), nullable=False),
        sa.Column("fields", sa.JSON(), nullable=False),
    )
    op.create_table(
        TABLE,
        sa.Column("m8f_tenant_id", sa.String(255), primary_key=True),
        sa.Column("process_instance_id", sa.Integer(), primary_key=True),
        sa.Column("scope", sa.String(10), primary_key=True),
        sa.Column("task_guid", sa.String(36), primary_key=True),
        sa.Column("name", sa.String(255), primary_key=True),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("configuration_version", sa.String(32), nullable=False),
        sa.Column("field_key", sa.String(64), nullable=False),
        sa.Column("snapshot", sa.Boolean(), nullable=False),
        sa.Column("string_value", sa.Text()),
        sa.Column("folded_value", sa.Text()),
        sa.Column("date_value", sa.String(27)),
        sa.Column("string_digest", sa.String(64)),
        sa.Column("number_value", sa.Numeric()),
        sa.Column("boolean_value", sa.Boolean()),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id", "process_instance_id"],
            ["process_instance.m8f_tenant_id", "process_instance.id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "ix_task_search_variable_model",
        TABLE,
        ["m8f_tenant_id", "process_model_identifier"],
    )
    for suffix, value_column in (
        ("number", "number_value"),
        ("date", "date_value"),
        ("string", "string_digest"),
        ("boolean", "boolean_value"),
    ):
        op.create_index(
            f"ix_task_search_variable_{suffix}",
            TABLE,
            ["m8f_tenant_id", "scope", "name", value_column],
        )


def downgrade() -> None:
    op.drop_table(TABLE)
    op.drop_table("task_search_configuration")
