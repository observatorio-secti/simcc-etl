from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    ForeignKey,
    String,
    Text,
    TypeDecorator,
    create_engine,
    event,
)
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    Session,
    mapped_column,
    sessionmaker,
)

from simcc_etl.core.settings import Settings

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = PROJECT_ROOT / 'migrations'


class UtcDateTime(TypeDecorator):
    """DateTime que sempre grava e devolve valores aware em UTC.

    O SQLite não guarda fuso horário; sem isso os valores voltariam naive e
    comparações com ``datetime.now(timezone.utc)`` falhariam.
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value, dialect):  # noqa: PLR6301
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        value = value.astimezone(timezone.utc)
        if dialect.name == 'sqlite':
            return value.replace(tzinfo=None)
        return value

    def process_result_value(self, value, dialect):  # noqa: PLR6301
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """Tabelas de controle do ETL, que vivem no banco próprio (SQLite)."""


class EtlRun(Base):
    __tablename__ = 'etl_runs'

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    status: Mapped[str] = mapped_column(
        String(20), default='PENDING', index=True
    )
    started_at: Mapped[datetime] = mapped_column(
        UtcDateTime(),
        default=_utcnow,
    )
    ended_at: Mapped[datetime | None] = mapped_column(
        UtcDateTime(), nullable=True
    )
    triggered_by: Mapped[str] = mapped_column(String(255), default='system')
    current_routine: Mapped[str | None] = mapped_column(
        String(100), nullable=True
    )
    routines: Mapped[list[str]] = mapped_column(JSON, default=list)
    lattes_ids: Mapped[list[str] | None] = mapped_column(JSON, nullable=True)
    steps: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class ConsistencyReport(Base):
    """Stores consistency and freshness reports per routine or manual event."""

    __tablename__ = 'consistency_reports'
    __table_args__ = (
        CheckConstraint(
            "scope = 'simcc'", name='ck_consistency_reports_scope'
        ),
    )

    id: Mapped[str] = mapped_column(
        String(64), primary_key=True, default=lambda: str(uuid4())
    )
    etl_run_id: Mapped[UUID | None] = mapped_column(
        ForeignKey('etl_runs.id', ondelete='SET NULL'),
        nullable=True,
        index=True,
    )
    pipeline_log_id: Mapped[str | None] = mapped_column(
        String(128), unique=True, nullable=True
    )
    scope: Mapped[str] = mapped_column(String(20), default='simcc')
    type: Mapped[str] = mapped_column(String(100), index=True)
    origin: Mapped[str] = mapped_column(String(32), default='system')
    coverage: Mapped[str] = mapped_column(String(20), default='FULL')
    status: Mapped[str] = mapped_column(
        String(32), default='IN_PROGRESS', index=True
    )
    started_at: Mapped[datetime] = mapped_column(
        UtcDateTime(),
        default=_utcnow,
        index=True,
    )
    ended_at: Mapped[datetime | None] = mapped_column(
        UtcDateTime(), nullable=True
    )
    reference_at: Mapped[datetime | None] = mapped_column(
        UtcDateTime(), nullable=True
    )
    before: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    after: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)


def _set_sqlite_pragmas(dbapi_conn, _record) -> None:
    cur = dbapi_conn.cursor()
    try:
        cur.execute('PRAGMA journal_mode=WAL')
        cur.execute('PRAGMA synchronous=NORMAL')
        cur.execute('PRAGMA foreign_keys=ON')
        cur.execute('PRAGMA busy_timeout=30000')
    finally:
        cur.close()


def make_etl_engine(url: str) -> Engine:
    """Cria o engine do banco próprio do ETL (SQLite por padrão)."""
    parsed = make_url(url)
    kwargs: dict[str, Any] = {'future': True}
    if parsed.get_backend_name() == 'sqlite':
        db_path = parsed.database
        if db_path and db_path != ':memory:':
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        kwargs['connect_args'] = {'check_same_thread': False}
    else:
        kwargs['pool_pre_ping'] = True
    engine = create_engine(url, **kwargs)
    if parsed.get_backend_name() == 'sqlite':
        event.listen(engine, 'connect', _set_sqlite_pragmas)
    return engine


@lru_cache(maxsize=1)
def get_etl_engine() -> Engine:
    return make_etl_engine(Settings().etl_database_url)


def get_etl_session(engine: Engine | None = None) -> Session:
    """Sessão do banco de controle (etl_runs, consistency_reports)."""
    eng = engine or get_etl_engine()
    return sessionmaker(eng, expire_on_commit=False)()


@lru_cache(maxsize=1)
def get_write_engine() -> Engine:
    """Engine do write_db (Postgres do SIMCC). Usado só para dados."""
    cfg = Settings()
    return create_engine(
        cfg.WRITE_DATABASE_URL,
        pool_pre_ping=True,
        future=True,
    )


@lru_cache(maxsize=1)
def get_read_engine() -> Engine:
    cfg = Settings()
    return create_engine(
        cfg.READ_DATABASE_URL,
        pool_pre_ping=True,
        future=True,
    )


def get_write_session(engine: Engine | None = None) -> Session:
    """Sessão de dados no write_db (Postgres do SIMCC)."""
    eng = engine or get_write_engine()
    return sessionmaker(eng, expire_on_commit=False)()


def init_etl_db(engine: Engine | None = None) -> None:
    """Aplica as migrations do banco próprio do ETL (alembic upgrade head)."""
    from alembic import command
    from alembic.config import Config

    eng = engine or get_etl_engine()
    cfg = Config()
    cfg.set_main_option('script_location', str(MIGRATIONS_DIR))
    with eng.begin() as conn:
        cfg.attributes['connection'] = conn
        command.upgrade(cfg, 'head')
