"""optimize storage: payments fillfactor, outbox without published rows

Revision ID: 3a1c5e7d9b2f
Revises: f70562c8cfe9
Create Date: 2026-12-07 23:00:35.263979

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "3a1c5e7d9b2f"
down_revision: str | Sequence[str] | None = "f70562c8cfe9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    # Free space on each page keeps the single update a payment gets (pending -> result)
    # HOT. Applies to pages written from now on.
    op.execute("ALTER TABLE payments SET (fillfactor = 90)")

    # The relay deletes published events instead of marking them: the outbox holds only
    # the backlog, and time-ordered ids replace the created_at index.
    op.execute("DELETE FROM outbox WHERE published_at IS NOT NULL")
    op.drop_index(
        "ix_outbox_unpublished", table_name="outbox", postgresql_where="published_at IS NULL"
    )
    op.drop_column("outbox", "published_at")
    # Give back the space of the deleted rows once (only the backlog is left, so this is
    # quick). VACUUM can't run inside the migration's transaction.
    with op.get_context().autocommit_block():
        op.execute("VACUUM FULL outbox")


def downgrade() -> None:
    """Downgrade schema."""
    op.add_column("outbox", sa.Column("published_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["created_at"],
        unique=False,
        postgresql_where="published_at IS NULL",
    )
    op.execute("ALTER TABLE payments RESET (fillfactor)")
