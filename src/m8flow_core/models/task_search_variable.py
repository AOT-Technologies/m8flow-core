# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from decimal import Decimal

from sqlalchemy import (
    JSON,
    Boolean,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Numeric,
    String,
    Text,
)
from sqlalchemy.orm import Mapped, mapped_column

from m8flow_core.models.base import Base
from m8flow_core.models.tenant_scoped import M8fTenantScopedMixin, TenantScoped


class TaskSearchVariableModel(M8fTenantScopedMixin, TenantScoped, Base):
    __tablename__ = "task_search_variable"
    __table_args__ = (
        ForeignKeyConstraint(
            ["m8f_tenant_id", "process_instance_id"],
            ["process_instance.m8f_tenant_id", "process_instance.id"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_task_search_variable_model", "m8f_tenant_id", "process_model_identifier"
        ),
        Index(
            "ix_task_search_variable_date",
            "m8f_tenant_id",
            "scope",
            "name",
            "date_value",
        ),
        Index(
            "ix_task_search_variable_number",
            "m8f_tenant_id",
            "scope",
            "name",
            "number_value",
        ),
        Index(
            "ix_task_search_variable_string",
            "m8f_tenant_id",
            "scope",
            "name",
            "string_digest",
        ),
        Index(
            "ix_task_search_variable_boolean",
            "m8f_tenant_id",
            "scope",
            "name",
            "boolean_value",
        ),
    )

    m8f_tenant_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    process_instance_id: Mapped[int] = mapped_column(primary_key=True)
    scope: Mapped[str] = mapped_column(String(10), primary_key=True)
    task_guid: Mapped[str] = mapped_column(String(36), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(String(255), nullable=False)
    configuration_version: Mapped[str] = mapped_column(String(32), nullable=False)
    field_key: Mapped[str] = mapped_column(String(64), nullable=False)
    snapshot: Mapped[bool] = mapped_column(Boolean, nullable=False)
    string_value: Mapped[str | None] = mapped_column(Text)
    folded_value: Mapped[str | None] = mapped_column(Text)
    date_value: Mapped[str | None] = mapped_column(String(27))
    string_digest: Mapped[str | None] = mapped_column(String(64))
    number_value: Mapped[Decimal | None] = mapped_column(Numeric)
    boolean_value: Mapped[bool | None] = mapped_column(Boolean)


class TaskSearchConfigurationModel(M8fTenantScopedMixin, TenantScoped, Base):
    __tablename__ = "task_search_configuration"

    m8f_tenant_id: Mapped[str] = mapped_column(
        ForeignKey("m8flow_tenant.id", ondelete="CASCADE"), primary_key=True
    )
    process_model_identifier: Mapped[str] = mapped_column(String(255), primary_key=True)
    version: Mapped[str] = mapped_column(String(32), nullable=False)
    fields: Mapped[list[dict[str, str]]] = mapped_column(JSON, nullable=False)
