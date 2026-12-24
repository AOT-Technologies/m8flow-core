#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Pin DMN content alongside each BPMN process-model snapshot."""

from __future__ import annotations

import hashlib

import sqlalchemy as sa
from alembic import op

revision = "dmn_version_snapshot"
down_revision = "merge_start_task_search"
branch_labels = None
depends_on = None

_EMPTY_DMN_HASH = hashlib.sha256(b"").hexdigest()
_TABLE = "process_model_bpmn_version"
_OLD_UNIQUE = "uq_process_model_bpmn_version_tenant_model_hash"
_NEW_UNIQUE = "uq_process_model_bpmn_version_tenant_model_bpmn_dmn_hash"
_DMN_HASH_INDEX = "ix_process_model_bpmn_version_dmn_xml_hash"


def upgrade() -> None:
    with op.batch_alter_table(_TABLE) as batch:
        batch.add_column(
            sa.Column(
                "dmn_xml_hash",
                sa.String(64),
                nullable=False,
                server_default=_EMPTY_DMN_HASH,
            )
        )
        batch.add_column(sa.Column("dmn_xml_file_contents", sa.Text(), nullable=True))
        batch.drop_constraint(_OLD_UNIQUE, type_="unique")
        batch.create_unique_constraint(
            _NEW_UNIQUE,
            [
                "m8f_tenant_id",
                "process_model_identifier",
                "bpmn_xml_hash",
                "dmn_xml_hash",
            ],
        )
        batch.create_index(_DMN_HASH_INDEX, ["dmn_xml_hash"], unique=False)

    # Keep the server default in place during SQLite's batch table copy so
    # pre-existing version rows receive the empty-DMN hash.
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
    with op.batch_alter_table(_TABLE) as batch:
        batch.drop_constraint(_NEW_UNIQUE, type_="unique")
        batch.drop_index(_DMN_HASH_INDEX)
        batch.drop_column("dmn_xml_file_contents")
        batch.drop_column("dmn_xml_hash")
        batch.create_unique_constraint(
            _OLD_UNIQUE,
            ["m8f_tenant_id", "process_model_identifier", "bpmn_xml_hash"],
        )
