# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Let a caller's business key identify one unfinished process instance."""

import sqlalchemy as sa
from alembic import op

revision = "process_instance_business_key"
down_revision = "task_search_variables"
branch_labels = None
depends_on = None

TABLE = "process_instance"
INDEX = "uq_process_instance_active_business_key"
HOLDS_BUSINESS_KEY = sa.text(
    "business_key IS NOT NULL AND status NOT IN ('complete', 'terminated', 'cancelled')"
)


def upgrade() -> None:
    op.add_column(TABLE, sa.Column("business_key", sa.String(255)))
    op.create_index(
        INDEX,
        TABLE,
        ["m8f_tenant_id", "process_model_identifier", "business_key"],
        unique=True,
        postgresql_where=HOLDS_BUSINESS_KEY,
        sqlite_where=HOLDS_BUSINESS_KEY,
    )


def downgrade() -> None:
    op.drop_index(INDEX, table_name=TABLE)
    op.drop_column(TABLE, "business_key")
