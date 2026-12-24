# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Merge keyed-start and task-search migration histories."""

revision = "merge_start_task_search"
down_revision = ("service_account_task_assignment", "task_search_variables")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
