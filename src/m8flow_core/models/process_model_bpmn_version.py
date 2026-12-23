#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import hashlib
from datetime import datetime

from sqlalchemy import DateTime, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from m8flow_core.models.base import Base
from m8flow_core.models.tenant_scoped import M8fTenantScopedMixin, TenantScoped

_EMPTY_DMN_XML_HASH = hashlib.sha256(b"").hexdigest()


class ProcessModelBpmnVersionModel(M8fTenantScopedMixin, TenantScoped, Base):
    __tablename__ = "process_model_bpmn_version"
    __table_args__ = (
        UniqueConstraint(
            "m8f_tenant_id",
            "process_model_identifier",
            "bpmn_xml_hash",
            "dmn_xml_hash",
            name="uq_process_model_bpmn_version_tenant_model_bpmn_dmn_hash",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    process_model_identifier: Mapped[str] = mapped_column(
        String(255), nullable=False, index=True
    )
    bpmn_xml_hash: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    bpmn_xml_file_contents: Mapped[str] = mapped_column(Text, nullable=False)
    dmn_xml_hash: Mapped[str] = mapped_column(
        String(64), default=_EMPTY_DMN_XML_HASH, nullable=False, index=True
    )
    dmn_xml_file_contents: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
