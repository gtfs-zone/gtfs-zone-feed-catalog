"""source predecessor

The row a source row succeeds, or the row whose identity it carries.

Revision ID: c81f5e2d7a94
Revises: f3b6d0e2a9c4
Create Date: 2026-12-01 12:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c81f5e2d7a94"
down_revision: str | Sequence[str] | None = "f3b6d0e2a9c4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("source", sa.Column("predecessor", sa.String(255), nullable=True))


def downgrade() -> None:
    op.drop_column("source", "predecessor")
