"""etl control tables (banco próprio do ETL)

Revision ID: 001_etl_control_tables
Revises:
Create Date: 2026-11-28 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = '001_etl_control_tables'
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        'etl_runs',
        sa.Column('id', sa.Uuid(), nullable=False),
        sa.Column('status', sa.String(length=20), nullable=False),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('ended_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('triggered_by', sa.String(length=255), nullable=False),
        sa.Column('current_routine', sa.String(length=100), nullable=True),
        sa.Column('routines', sa.JSON(), nullable=False),
        sa.Column('lattes_ids', sa.JSON(), nullable=True),
        sa.Column('steps', sa.JSON(), nullable=False),
        sa.Column('error_message', sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index(
        op.f('ix_etl_runs_status'), 'etl_runs', ['status'], unique=False
    )

    op.create_table(
        'consistency_reports',
        sa.Column('id', sa.String(length=64), nullable=False),
        sa.Column('etl_run_id', sa.Uuid(), nullable=True),
        sa.Column('pipeline_log_id', sa.String(length=128), nullable=True),
        sa.Column('scope', sa.String(length=20), nullable=False),
        sa.Column('type', sa.String(length=100), nullable=False),
        sa.Column('origin', sa.String(length=32), nullable=False),
        sa.Column('coverage', sa.String(length=20), nullable=False),
        sa.Column('status', sa.String(length=32), nullable=False),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('ended_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('reference_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('before', sa.JSON(), nullable=False),
        sa.Column('after', sa.JSON(), nullable=True),
        sa.Column('result', sa.JSON(), nullable=True),
        sa.Column('error', sa.Text(), nullable=True),
        sa.CheckConstraint(
            "scope = 'simcc'", name='ck_consistency_reports_scope'
        ),
        sa.ForeignKeyConstraint(
            ['etl_run_id'], ['etl_runs.id'], ondelete='SET NULL'
        ),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('pipeline_log_id'),
    )
    for col in ('etl_run_id', 'started_at', 'status', 'type'):
        op.create_index(
            op.f(f'ix_consistency_reports_{col}'),
            'consistency_reports',
            [col],
            unique=False,
        )


def downgrade() -> None:
    op.drop_table('consistency_reports')
    op.drop_table('etl_runs')
