"""Migrations do banco próprio do simcc-etl (SQLite por padrão).

Este banco guarda só o estado do ETL (etl_runs, consistency_reports). O
Postgres do SIMCC não é tocado por estas migrations: o schema dele pertence
ao simcc-back.
"""

from logging.config import fileConfig

from alembic import context

from simcc_etl.core.database import Base, make_etl_engine
from simcc_etl.core.settings import Settings

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata
VERSION_TABLE = 'alembic_version_etl'


def get_url() -> str:
    return Settings().etl_database_url


def _configure(**kwargs) -> None:
    context.configure(
        target_metadata=target_metadata,
        version_table=VERSION_TABLE,
        render_as_batch=True,
        **kwargs,
    )


def run_migrations_offline() -> None:
    _configure(
        url=get_url(),
        literal_binds=True,
        dialect_opts={'paramstyle': 'named'},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connection = config.attributes.get('connection')
    if connection is not None:
        _configure(connection=connection)
        with context.begin_transaction():
            context.run_migrations()
        return

    engine = make_etl_engine(get_url())
    try:
        with engine.connect() as conn:
            _configure(connection=conn)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
