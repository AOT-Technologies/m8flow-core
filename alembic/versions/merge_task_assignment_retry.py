#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#


"""Merge task assignment and manual retry migration heads."""

revision = "merge_task_assignment_retry"
down_revision = ("task_assignment", "m8f_merge_retry_heads")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
