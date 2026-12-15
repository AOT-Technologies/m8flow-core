#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add process model facts and the conditional start events that watch them."""

import sqlalchemy as sa
from alembic import op

revision = "conditional_start_watcher"
down_revision = "signal_start_progress"
branch_labels = None
depends_on = None


def _tenant() -> sa.Column:
    return sa.Column(
        "m8f_tenant_id",
        sa.String(255),
        sa.ForeignKey("m8flow_tenant.id"),
        nullable=False,
    )


def _tenant_index(table: str) -> None:
    op.create_index(f"ix_{table}_m8f_tenant_id", table, ["m8f_tenant_id"])


def upgrade() -> None:
    op.create_table(
        "conditional_start",
        sa.Column("id", sa.Integer(), primary_key=True),
        _tenant(),
        sa.Column("definition_id", sa.Integer(), nullable=False),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("bpmn_process_id", sa.String(255), nullable=False),
        sa.Column("start_event_id", sa.String(255), nullable=False),
        sa.Column("condition_expression", sa.Text(), nullable=False),
        sa.Column("fact_names", sa.JSON(), nullable=False),
        sa.Column("key_name", sa.String(255)),
        sa.Column("single_active", sa.Boolean(), nullable=False),
        sa.Column("hold_for_seconds", sa.Integer()),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["m8f_tenant_id", "definition_id"],
            ["bpmn_process_definition.m8f_tenant_id", "bpmn_process_definition.id"],
            ondelete="CASCADE",
            name="m8f_cond_start_definition_fk",
        ),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "definition_id",
            "bpmn_process_id",
            "start_event_id",
            name="uq_conditional_start_event",
        ),
    )
    _tenant_index("conditional_start")
    op.create_index(
        "ix_conditional_start_model",
        "conditional_start",
        ["m8f_tenant_id", "process_model_identifier", "active"],
    )
    op.create_table(
        "process_model_fact",
        sa.Column("id", sa.Integer(), primary_key=True),
        _tenant(),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("fact_key", sa.String(255), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("value_json", sa.JSON(none_as_null=False), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_by", sa.String(255), nullable=False),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "fact_key",
            "name",
            name="uq_process_model_fact",
        ),
    )
    _tenant_index("process_model_fact")
    op.create_table(
        "process_model_fact_log",
        sa.Column("id", sa.Integer(), primary_key=True),
        _tenant(),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("fact_key", sa.String(255), nullable=False),
        sa.Column("changes_json", sa.JSON(), nullable=False),
        sa.Column("source", sa.String(16), nullable=False),
        sa.Column("source_ref", sa.String(255), nullable=False),
        sa.Column("delivery_id", sa.String(255)),
        sa.Column("outcome_json", sa.JSON(), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "source IN ('push', 'workflow', 'pull')", name="m8f_fact_log_source"
        ),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "delivery_id",
            name="uq_process_model_fact_log_delivery",
        ),
    )
    _tenant_index("process_model_fact_log")
    op.create_index(
        "ix_process_model_fact_log_recorded",
        "process_model_fact_log",
        ["m8f_tenant_id", "process_model_identifier", "recorded_at"],
    )
    op.create_table(
        "conditional_start_state",
        sa.Column("id", sa.Integer(), primary_key=True),
        _tenant(),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("bpmn_process_id", sa.String(255), nullable=False),
        sa.Column("start_event_id", sa.String(255), nullable=False),
        sa.Column("fact_key", sa.String(255), nullable=False),
        sa.Column("last_result", sa.Boolean()),
        sa.Column("true_since", sa.DateTime(timezone=True)),
        sa.Column("last_fired_at", sa.DateTime(timezone=True)),
        sa.Column("last_process_instance_id", sa.Integer()),
        sa.Column("last_error", sa.String(2000)),
        sa.Column("evaluated_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "bpmn_process_id",
            "start_event_id",
            "fact_key",
            name="uq_conditional_start_state",
        ),
    )
    _tenant_index("conditional_start_state")
    op.create_table(
        "process_model_fact_source",
        sa.Column("id", sa.Integer(), primary_key=True),
        _tenant(),
        sa.Column("process_model_identifier", sa.String(255), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("connector", sa.String(255), nullable=False),
        sa.Column("parameters_json", sa.JSON(), nullable=False),
        sa.Column("items_path", sa.String(255)),
        sa.Column("key_path", sa.String(255)),
        sa.Column("value_path", sa.String(255), nullable=False),
        sa.Column("interval_seconds", sa.Integer(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("failure_count", sa.Integer(), nullable=False),
        sa.Column("last_run_at", sa.DateTime(timezone=True)),
        sa.Column("last_success_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.String(2000)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("interval_seconds >= 60", name="m8f_fact_source_interval"),
        sa.UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "name",
            name="uq_process_model_fact_source",
        ),
    )
    _tenant_index("process_model_fact_source")


def downgrade() -> None:
    op.drop_table("process_model_fact_source")
    op.drop_table("conditional_start_state")
    op.drop_table("process_model_fact_log")
    op.drop_table("process_model_fact")
    op.drop_table("conditional_start")
