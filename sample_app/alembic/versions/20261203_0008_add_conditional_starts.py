#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add the library's conditional start and fact tables to the sample app schema."""

from alembic import op
from m8flow_core.models import Base as BpmnCoreBase

revision = "20261203_0008"
down_revision = "20261117_0007"
branch_labels = None
depends_on = None

TABLE_NAMES = (
    "conditional_start",
    "conditional_start_state",
    "process_model_fact",
    "process_model_fact_log",
    "process_model_fact_source",
)


def upgrade() -> None:
    bind = op.get_bind()
    for name in TABLE_NAMES:
        BpmnCoreBase.metadata.tables[name].create(bind=bind, checkfirst=True)


def downgrade() -> None:
    bind = op.get_bind()
    for name in reversed(TABLE_NAMES):
        BpmnCoreBase.metadata.tables[name].drop(bind=bind, checkfirst=True)
