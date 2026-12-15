#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Track task claim time and assignment audit details."""

import sqlalchemy as sa
from alembic import op

revision = "task_assignment"
down_revision = "signal_start_progress"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("work_item", sa.Column("claimed_at", sa.DateTime(timezone=True)))
    op.add_column("process_instance_event", sa.Column("assignment", sa.JSON()))


def downgrade() -> None:
    op.drop_column("process_instance_event", "assignment")
    op.drop_column("work_item", "claimed_at")
