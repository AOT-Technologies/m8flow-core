#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from m8flow_core.models.base import Base
from m8flow_core.models.tenant_scoped import M8fTenantScopedMixin, TenantScoped


class TaskRetryAttemptModel(M8fTenantScopedMixin, TenantScoped, Base):
    __tablename__ = "task_retry_attempt"
    __table_args__ = (
        ForeignKeyConstraint(
            ("m8f_tenant_id", "process_instance_id"),
            ("process_instance.m8f_tenant_id", "process_instance.id"),
            ondelete="CASCADE",
            name="m8f_task_retry_instance_fk",
        ),
        UniqueConstraint(
            "m8f_tenant_id",
            "task_run_id",
            "attempt_number",
            name="m8f_task_retry_run_attempt_key",
        ),
        CheckConstraint("attempt_number > 0", name="m8f_task_retry_positive_attempt"),
        CheckConstraint(
            "outcome IN ('running', 'succeeded', 'failed')",
            name="m8f_task_retry_outcome",
        ),
        Index(
            "m8f_task_retry_instance_run",
            "m8f_tenant_id",
            "process_instance_id",
            "task_run_id",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    process_instance_id: Mapped[int] = mapped_column(Integer, nullable=False)
    task_run_id: Mapped[str] = mapped_column(String(36), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    actor_user_id: Mapped[int | None] = mapped_column(ForeignKey("user.id"))
    request_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    outcome: Mapped[str] = mapped_column(String(20), nullable=False)
    failure_type: Mapped[str | None] = mapped_column(String(255))
    failure_message: Mapped[str | None] = mapped_column(String(4000))
