#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Process model facts and the conditional start events that watch them."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from m8flow_core.models.base import Base
from m8flow_core.models.tenant_scoped import M8fTenantScopedMixin, TenantScoped

FACT_SOURCES = ("push", "workflow", "pull")


class ConditionalStartModel(M8fTenantScopedMixin, TenantScoped, Base):
    """A conditional start event of one imported definition."""

    __tablename__ = "conditional_start"
    __table_args__ = (
        ForeignKeyConstraint(
            ["m8f_tenant_id", "definition_id"],
            ["bpmn_process_definition.m8f_tenant_id", "bpmn_process_definition.id"],
            ondelete="CASCADE",
            name="m8f_cond_start_definition_fk",
        ),
        UniqueConstraint(
            "m8f_tenant_id",
            "definition_id",
            "bpmn_process_id",
            "start_event_id",
            name="uq_conditional_start_event",
        ),
        Index(
            "ix_conditional_start_model",
            "m8f_tenant_id",
            "process_model_identifier",
            "active",
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    definition_id: Mapped[int] = mapped_column(Integer, nullable=False)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    bpmn_process_id: Mapped[str] = mapped_column(String(255), nullable=False)
    start_event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    condition_expression: Mapped[str] = mapped_column(Text, nullable=False)
    fact_names: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    key_name: Mapped[str | None] = mapped_column(String(255))
    single_active: Mapped[bool] = mapped_column(Boolean, nullable=False)
    hold_for_seconds: Mapped[int | None] = mapped_column(Integer)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ProcessModelFactModel(M8fTenantScopedMixin, TenantScoped, Base):
    """The latest value of one named fact, per key, of a process model."""

    __tablename__ = "process_model_fact"
    __table_args__ = (
        UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "fact_key",
            "name",
            name="uq_process_model_fact",
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    fact_key: Mapped[str] = mapped_column(String(255), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    value_json: Mapped[Any] = mapped_column(JSON(none_as_null=False))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_by: Mapped[str] = mapped_column(String(255), nullable=False)


class ProcessModelFactLogModel(M8fTenantScopedMixin, TenantScoped, Base):
    """One write to a process model's facts and what it started."""

    __tablename__ = "process_model_fact_log"
    __table_args__ = (
        CheckConstraint(
            "source IN ('push', 'workflow', 'pull')",
            name="m8f_fact_log_source",
        ),
        UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "delivery_id",
            name="uq_process_model_fact_log_delivery",
        ),
        Index(
            "ix_process_model_fact_log_recorded",
            "m8f_tenant_id",
            "process_model_identifier",
            "recorded_at",
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    fact_key: Mapped[str] = mapped_column(String(255), nullable=False)
    changes_json: Mapped[Any] = mapped_column(JSON, nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    source_ref: Mapped[str] = mapped_column(String(255), nullable=False)
    delivery_id: Mapped[str | None] = mapped_column(String(255))
    outcome_json: Mapped[Any] = mapped_column(JSON, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ConditionalStartStateModel(M8fTenantScopedMixin, TenantScoped, Base):
    """The last result of one conditional start for one key.

    Keyed by process model, not definition, so a new version keeps it.
    """

    __tablename__ = "conditional_start_state"
    __table_args__ = (
        UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "bpmn_process_id",
            "start_event_id",
            "fact_key",
            name="uq_conditional_start_state",
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    bpmn_process_id: Mapped[str] = mapped_column(String(255), nullable=False)
    start_event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    fact_key: Mapped[str] = mapped_column(String(255), nullable=False)
    last_result: Mapped[bool | None] = mapped_column(Boolean)
    true_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_fired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_process_instance_id: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(String(2000))
    evaluated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ProcessModelFactSourceModel(M8fTenantScopedMixin, TenantScoped, Base):
    """A connector call that fills one fact of a process model on a schedule."""

    __tablename__ = "process_model_fact_source"
    __table_args__ = (
        CheckConstraint("interval_seconds >= 60", name="m8f_fact_source_interval"),
        UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "name",
            name="uq_process_model_fact_source",
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    connector: Mapped[str] = mapped_column(String(255), nullable=False)
    parameters_json: Mapped[Any] = mapped_column(JSON, nullable=False)
    items_path: Mapped[str | None] = mapped_column(String(255))
    key_path: Mapped[str | None] = mapped_column(String(255))
    value_path: Mapped[str] = mapped_column(String(255), nullable=False)
    interval_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False)
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(2000))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
