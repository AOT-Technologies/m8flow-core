#
# SPDX-FileCopyrightText: 2026 AOT Technologies
#
# SPDX-License-Identifier: Apache-2.0

"""Store DMN content with the BPMN version snapshots in the sample schema."""

from __future__ import annotations

import hashlib

import sqlalchemy as sa
from alembic import op

revision = "20261222_0016"
down_revision = "20261222_0015"
branch_labels = None
depends_on = None

_EMPTY_DMN_HASH = hashlib.sha256(b"").hexdigest()
_TABLE = "process_model_bpmn_version"
_OLD_UNIQUE = "uq_process_model_bpmn_version_tenant_model_hash"
_NEW_UNIQUE = "uq_process_model_bpmn_version_tenant_model_bpmn_dmn_hash"
_DMN_HASH_INDEX = "ix_process_model_bpmn_version_dmn_xml_hash"


def upgrade() -> None:
    inspector = sa.inspect(op.get_bind())
    columns = {column["name"] for column in inspector.get_columns(_TABLE)}
    unique_constraints = {
        constraint["name"] for constraint in inspector.get_unique_constraints(_TABLE)
    }
    indexes = {index["name"] for index in inspector.get_indexes(_TABLE)}
    hash_added = "dmn_xml_hash" not in columns

    with op.batch_alter_table(_TABLE) as batch:
        if hash_added:
            batch.add_column(
                sa.Column(
                    "dmn_xml_hash",
                    sa.String(64),
                    nullable=False,
                    server_default=_EMPTY_DMN_HASH,
                )
            )
        if "dmn_xml_file_contents" not in columns:
            batch.add_column(
                sa.Column("dmn_xml_file_contents", sa.Text(), nullable=True)
            )
        if _OLD_UNIQUE in unique_constraints:
            batch.drop_constraint(_OLD_UNIQUE, type_="unique")
        if _NEW_UNIQUE not in unique_constraints:
            batch.create_unique_constraint(
                _NEW_UNIQUE,
                [
                    "m8f_tenant_id",
                    "process_model_identifier",
                    "bpmn_xml_hash",
                    "dmn_xml_hash",
                ],
            )
        if _DMN_HASH_INDEX not in indexes:
            batch.create_index(_DMN_HASH_INDEX, ["dmn_xml_hash"], unique=False)

    if hash_added:
        with op.batch_alter_table(_TABLE) as batch:
            batch.alter_column("dmn_xml_hash", server_default=None)


def downgrade() -> None:
    duplicate = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT 1 FROM process_model_bpmn_version "
                "GROUP BY m8f_tenant_id, process_model_identifier, bpmn_xml_hash "
                "HAVING COUNT(*) > 1 LIMIT 1"
            )
        )
        .first()
    )
    if duplicate is not None:
        raise RuntimeError(
            "Cannot remove DMN versioning while one BPMN version has multiple "
            "DMN snapshots; merge the snapshots and repoint process instances first"
        )
    inspector = sa.inspect(op.get_bind())
    columns = {column["name"] for column in inspector.get_columns(_TABLE)}
    unique_constraints = {
        constraint["name"] for constraint in inspector.get_unique_constraints(_TABLE)
    }
    indexes = {index["name"] for index in inspector.get_indexes(_TABLE)}

    with op.batch_alter_table(_TABLE) as batch:
        if _NEW_UNIQUE in unique_constraints:
            batch.drop_constraint(_NEW_UNIQUE, type_="unique")
        if _DMN_HASH_INDEX in indexes:
            batch.drop_index(_DMN_HASH_INDEX)
        if "dmn_xml_file_contents" in columns:
            batch.drop_column("dmn_xml_file_contents")
        if "dmn_xml_hash" in columns:
            batch.drop_column("dmn_xml_hash")
        if _OLD_UNIQUE not in unique_constraints:
            batch.create_unique_constraint(
                _OLD_UNIQUE,
                ["m8f_tenant_id", "process_model_identifier", "bpmn_xml_hash"],
            )
