from datetime import datetime, timedelta, timezone

from sqlalchemy import inspect, select

from simcc_etl.core.database import (
    Base,
    EtlRun,
    get_etl_session,
    init_etl_db,
    make_etl_engine,
)


def _engine(tmp_path):
    return make_etl_engine(f'sqlite:///{tmp_path / "etl.db"}')


def test_migrations_match_orm_metadata(tmp_path):
    engine = _engine(tmp_path)
    init_etl_db(engine)
    init_etl_db(engine)  # idempotente

    insp = inspect(engine)
    tables = set(insp.get_table_names())
    assert tables == {'alembic_version_etl', 'etl_runs', 'consistency_reports'}
    for name, table in Base.metadata.tables.items():
        db_cols = {c['name'] for c in insp.get_columns(name)}
        assert db_cols == set(table.columns.keys()), name
        db_idx = {i['name'] for i in insp.get_indexes(name)}
        orm_idx = {i.name for i in table.indexes}
        assert orm_idx <= db_idx, name


def test_sqlite_uses_wal_and_foreign_keys(tmp_path):
    engine = _engine(tmp_path)
    with engine.connect() as conn:
        assert conn.exec_driver_sql('PRAGMA journal_mode').scalar() == 'wal'
        assert conn.exec_driver_sql('PRAGMA foreign_keys').scalar() == 1


def test_datetimes_round_trip_as_aware_utc(tmp_path):
    engine = _engine(tmp_path)
    init_etl_db(engine)
    brt = timezone(timedelta(hours=-3))
    started = datetime(2026, 11, 28, 9, 0, tzinfo=brt)

    with get_etl_session(engine) as session:
        run = EtlRun(started_at=started, routines=['x'], steps={})
        session.add(run)
        session.commit()
        run_id = run.id

    with get_etl_session(engine) as session:
        loaded = session.scalar(select(EtlRun).where(EtlRun.id == run_id))
        assert loaded.started_at.tzinfo is not None
        assert loaded.started_at.utcoffset() == timedelta(0)
        assert loaded.started_at == started
        assert loaded.routines == ['x']
