#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Merge the task retry and conditional start migration heads."""

revision = "m8f_merge_retry_conditional_starts"
down_revision = ("task_retry_attempts", "conditional_start_watcher")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
