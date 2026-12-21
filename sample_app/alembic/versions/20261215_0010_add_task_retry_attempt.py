#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Add the task retry attempt table to the sample app schema."""

from alembic import op
from m8flow_core.models import Base as BpmnCoreBase

revision = "20261215_0010"
down_revision = "20261215_0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    BpmnCoreBase.metadata.tables["task_retry_attempt"].create(
        bind=op.get_bind(), checkfirst=True
    )


def downgrade() -> None:
    BpmnCoreBase.metadata.tables["task_retry_attempt"].drop(
        bind=op.get_bind(), checkfirst=True
    )
