#
# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0
#

"""Add the live and completed task variable index to the sample app schema."""

from alembic import op
from m8flow_core.models import TaskSearchConfigurationModel, TaskSearchVariableModel

revision = "20261215_0010"
down_revision = "20261215_0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    TaskSearchConfigurationModel.__table__.create(op.get_bind(), checkfirst=True)
    TaskSearchVariableModel.__table__.create(op.get_bind(), checkfirst=True)


def downgrade() -> None:
    TaskSearchVariableModel.__table__.drop(op.get_bind(), checkfirst=True)
    TaskSearchConfigurationModel.__table__.drop(op.get_bind(), checkfirst=True)
