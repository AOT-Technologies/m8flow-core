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
    if op.get_bind().dialect.name == "postgresql":
        op.execute(_POSTGRESQL_FUNCTION)
        op.execute(_POSTGRESQL_TRIGGER)
    elif op.get_bind().dialect.name == "sqlite":
        op.execute(_SQLITE_TRIGGER)


def downgrade() -> None:
    if op.get_bind().dialect.name == "postgresql":
        op.execute(f"DROP TRIGGER process_instance_business_key_fixed ON {TABLE}")
        op.execute("DROP FUNCTION process_instance_business_key_fixed()")
    elif op.get_bind().dialect.name == "sqlite":
        op.execute("DROP TRIGGER process_instance_business_key_fixed")
    op.drop_index(INDEX, table_name=TABLE)
    op.drop_column(TABLE, "business_key")
