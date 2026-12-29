#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    DDL,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    and_,
    event,
    inspect,
    text,
)
from sqlalchemy.orm import (
    Mapped,
    mapped_column,
    object_session,
    relationship,
    validates,
)

from m8flow_core.errors import InvalidStateError
from m8flow_core.models.base import Base
from m8flow_core.models.bpmn_process import BpmnProcessModel
from m8flow_core.models.json_data import JsonDataModel
from m8flow_core.models.tenant_scoped import M8fTenantScopedMixin, TenantScoped

WORKFLOW_STATE_JSON_DATA_KEY = "__m8f_workflow_state_json"


class ProcessInstanceStatus(StrEnum):
    """Lifecycle states stored in ``process_instance.status``."""

    not_started = "not_started"
    running = "running"
    user_input_required = "user_input_required"
    waiting = "waiting"
    suspended = "suspended"
    complete = "complete"
    error = "error"
    terminated = "terminated"
    cancelling = "cancelling"
    cancelled = "cancelled"


_TERMINAL_STATUSES: frozenset[str] = frozenset(
    {
        ProcessInstanceStatus.complete.value,
        ProcessInstanceStatus.error.value,
        ProcessInstanceStatus.terminated.value,
        ProcessInstanceStatus.cancelled.value,
    }
)
_ACTIVE_STATUSES: tuple[str, ...] = (
    ProcessInstanceStatus.not_started.value,
    ProcessInstanceStatus.running.value,
    ProcessInstanceStatus.user_input_required.value,
    ProcessInstanceStatus.waiting.value,
    ProcessInstanceStatus.cancelling.value,
)

# An instance holds its business key until it reaches one of these. An errored
# instance can still be retried, so it keeps its key. The migration that creates
# the unique index repeats this list.
KEY_RELEASING_STATUSES: tuple[str, ...] = (
    ProcessInstanceStatus.complete.value,
    ProcessInstanceStatus.terminated.value,
    ProcessInstanceStatus.cancelled.value,
)
HOLDS_BUSINESS_KEY = text(
    "business_key IS NOT NULL AND status NOT IN ('complete', 'terminated', 'cancelled')"
)


class ProcessInstanceModel(M8fTenantScopedMixin, TenantScoped, Base):
    __tablename__ = "process_instance"
    __table_args__ = (
        ForeignKeyConstraint(
            ("m8f_tenant_id", "bpmn_process_id"),
            ("bpmn_process.m8f_tenant_id", "bpmn_process.id"),
            name="fk_process_instance_process_tenant",
        ),
        ForeignKeyConstraint(
            ("m8f_tenant_id", "bpmn_process_definition_id"),
            ("bpmn_process_definition.m8f_tenant_id", "bpmn_process_definition.id"),
            name="fk_process_instance_definition_tenant",
        ),
        Index("m8f_process_instance_tenant_id_key", "m8f_tenant_id", "id", unique=True),
        Index(
            "ix_process_instance_collaboration_lookup",
            "m8f_tenant_id",
            "bpmn_process_definition_id",
            "bpmn_version_id",
            "collaboration_correlation_key",
        ),
        Index(
            "uq_process_instance_active_business_key",
            "m8f_tenant_id",
            "process_model_identifier",
            "business_key",
            unique=True,
            postgresql_where=HOLDS_BUSINESS_KEY,
            sqlite_where=HOLDS_BUSINESS_KEY,
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(
        String(255), index=True, nullable=False
    )
    process_model_display_name: Mapped[str] = mapped_column(
        String(255), index=True, nullable=False
    )
    summary: Mapped[str | None] = mapped_column(String(255))
    process_initiator_id: Mapped[int] = mapped_column(
        ForeignKey("user.id"), index=True, nullable=False
    )
    bpmn_process_definition_id: Mapped[int | None] = mapped_column(
        ForeignKey("bpmn_process_definition.id"),
        index=True,
    )
    bpmn_process_id: Mapped[int | None] = mapped_column(
        ForeignKey("bpmn_process.id"),
        index=True,
    )
    workflow_engine_version: Mapped[str | None] = mapped_column(String(50))
    status: Mapped[str] = mapped_column(
        String(50), index=True, nullable=False, default="running"
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ended_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    task_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    bpmn_version_control_type: Mapped[str | None] = mapped_column(String(50))
    bpmn_version_control_identifier: Mapped[str | None] = mapped_column(String(255))
    last_milestone_bpmn_name: Mapped[str | None] = mapped_column(
        String(255), index=True
    )
    bpmn_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("process_model_bpmn_version.id"),
        index=True,
    )
    collaboration_correlation_key: Mapped[str | None] = mapped_column(String(255))
    business_key: Mapped[str | None] = mapped_column(String(255))

    process_initiator = relationship("UserModel")
    # Keep the original ID-only synchronization; the composite FK validates
    # the tenant already assigned to this instance.
    bpmn_process_definition = relationship(
        "BpmnProcessDefinitionModel", foreign_keys=[bpmn_process_definition_id]
    )
    bpmn_process = relationship(
        BpmnProcessModel,
        primaryjoin=lambda: and_(
            ProcessInstanceModel.bpmn_process_id == BpmnProcessModel.id,
            ProcessInstanceModel.m8f_tenant_id == BpmnProcessModel.m8f_tenant_id,
        ),
        foreign_keys=[bpmn_process_id],
    )
    tasks = relationship(
        "TaskModel", back_populates="process_instance", cascade="all, delete-orphan"
    )
    work_items = relationship(
        "WorkItemModel",
        back_populates="process_instance",
        cascade="all, delete-orphan",
    )
    active_work_items = relationship(
        "WorkItemModel",
        primaryjoin=(
            "and_(WorkItemModel.process_instance_id == ProcessInstanceModel.id, "
            "WorkItemModel.completed == False)"
        ),
        viewonly=True,
    )
    process_instance_events = relationship(
        "ProcessInstanceEventModel",
        back_populates="process_instance",
        cascade="all, delete-orphan",
    )
    process_metadata = relationship(
        "ProcessInstanceMetadataModel",
        back_populates="process_instance",
        cascade="all, delete-orphan",
    )
    scheduler_jobs = relationship(
        "SchedulerJobModel",
        back_populates="process_instance",
        cascade="all, delete-orphan",
    )

    def has_terminal_status(self) -> bool:
        """Return whether the instance is complete, errored, terminated or cancelled."""
        return self.status in _TERMINAL_STATUSES

    @classmethod
    def active_statuses(cls) -> list[str]:
        """Return the status values of live instances, excluding suspended."""
        return list(_ACTIVE_STATUSES)

    @validates("status")
    def validate_status(self, key: str, value: Any) -> Any:
        return ProcessInstanceStatus(value).value

    @validates("business_key")
    def validate_business_key(self, key: str, value: str | None) -> str | None:
        if inspect(self).has_identity and value != self.business_key:
            raise InvalidStateError(
                "A business key cannot be changed after the instance is created"
            )
        return value

    @property
    def workflow_state_json(self) -> str | None:
        process = self.bpmn_process
        if process is None or process.m8f_tenant_id != self.m8f_tenant_id:
            return None
        session = object_session(self)
        if session is None:
            return None
        json_data = JsonDataModel.get_for_tenant(
            session,
            self.m8f_tenant_id,
            process.json_data_hash,
        )
        if json_data is None:
            return None
        value = json_data.data.get(WORKFLOW_STATE_JSON_DATA_KEY)
        return value if isinstance(value, str) else None


# The database also refuses a changed key, for updates that bypass the model. The
# migration that adds the column repeats these statements.
_POSTGRESQL_FUNCTION = """
CREATE OR REPLACE FUNCTION process_instance_business_key_fixed() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'A business key cannot be changed after the instance is created'
        USING ERRCODE = 'integrity_constraint_violation';
END
$$ LANGUAGE plpgsql
"""
_POSTGRESQL_TRIGGER = """
CREATE TRIGGER process_instance_business_key_fixed
BEFORE UPDATE OF business_key ON process_instance FOR EACH ROW
WHEN (OLD.business_key IS DISTINCT FROM NEW.business_key)
EXECUTE FUNCTION process_instance_business_key_fixed()
"""
_SQLITE_TRIGGER = """
CREATE TRIGGER process_instance_business_key_fixed
BEFORE UPDATE OF business_key ON process_instance
WHEN OLD.business_key IS NOT NEW.business_key
BEGIN
    SELECT RAISE(
        ABORT, 'A business key cannot be changed after the instance is created'
    );
END
"""
for _dialect, _statement in (
    ("postgresql", _POSTGRESQL_FUNCTION),
    ("postgresql", _POSTGRESQL_TRIGGER),
    ("sqlite", _SQLITE_TRIGGER),
):
    event.listen(
        ProcessInstanceModel.__table__,
        "after_create",
        DDL(_statement).execute_if(dialect=_dialect),
    )
