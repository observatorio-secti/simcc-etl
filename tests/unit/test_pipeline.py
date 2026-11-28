from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from simcc_etl.core.locking import AlreadyRunningError
from simcc_etl.core.types import (
    RoutineCategory,
    RoutineKind,
    ScheduleCadence,
    Stats,
)
from simcc_etl.orchestration import (
    PROFILES,
    REGISTRY,
    RoutineSpec,
    get_profile_routines,
    get_routine_catalog,
    get_routine_spec,
    list_profiles,
    register_all_routines,
    runner,
)


def _fake_handle(scope='write_db'):
    return SimpleNamespace(scope=scope)


def _make_mock_engine_and_session():
    engine = MagicMock()
    lock_conn = MagicMock()
    engine.connect.return_value = lock_conn
    session = MagicMock()
    return engine, lock_conn, session


def _make_spec(
    routine_id: str,
    fn,
    *,
    blocking: bool = True,
    lock_scope: str = 'write_db',
) -> RoutineSpec:
    return RoutineSpec(
        id=routine_id,
        fn=fn,
        title=routine_id,
        description=f'Test {routine_id}',
        kind=RoutineKind.JOB,
        category=RoutineCategory.PROCESSING,
        schedule=ScheduleCadence.DAILY,
        lock_scope=lock_scope,
        blocking=blocking,
    )


def test_profiles_only_reference_registered_routines():
    register_all_routines()
    assert set(list_profiles()) == {'daily', 'monthly', 'semiannual', 'seed'}
    for profile_name in PROFILES:
        for routine_id in get_profile_routines(profile_name):
            assert routine_id in REGISTRY, (
                f'{routine_id!r} from profile {profile_name!r} not in REGISTRY'
            )


def test_sync_oda_and_import_labs_are_non_blocking():
    register_all_routines()
    oda_spec = get_routine_spec('sync_oda_research_groups')
    labs_spec = get_routine_spec('import_labs')
    assert oda_spec is not None
    assert oda_spec.blocking is False
    assert labs_spec is not None
    assert labs_spec.blocking is False


def test_routine_catalog_covers_registered_routines():
    register_all_routines()
    catalog = get_routine_catalog()
    catalog_ids = [item['id'] for item in catalog]
    assert catalog_ids == list(REGISTRY.keys())
    for item in catalog:
        assert item['title']
        assert item['description']
        assert item['kind'] in {'job', 'scraper'}
        assert item['category'] in {c.value for c in RoutineCategory}
        assert item['schedule'] in {s.value for s in ScheduleCadence}


def test_run_pipeline_continues_when_non_blocking_routine_fails(monkeypatch):
    engine, _, session = _make_mock_engine_and_session()
    executed: list[str] = []

    def failing_oda(sess, lattes_ids=None):
        executed.append('sync_oda_research_groups')
        raise RuntimeError('ODA API fora do ar')

    def succeeding_next(sess, lattes_ids=None):
        executed.append('after_oda')
        return Stats(found=5, succeeded=4, failed=1)

    monkeypatch.setitem(
        REGISTRY,
        'sync_oda_research_groups',
        _make_spec('sync_oda_research_groups', failing_oda, blocking=False),
    )
    monkeypatch.setitem(
        REGISTRY,
        'after_oda',
        _make_spec('after_oda', succeeding_next, blocking=True),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(runner, 'try_acquire_lock', side_effect=_fake_handle),
        patch.object(runner, 'release_lock', return_value=True) as rel_mock,
        patch.object(runner, 'get_write_session', return_value=session),
        patch.object(runner, 'get_etl_session', return_value=session),
        patch.object(runner, 'start_consistency_reports', return_value=[]),
        patch.object(runner, 'finish_consistency_reports'),
        patch.object(runner, 'logger') as logger_mock,
    ):
        etl_run = runner.run_pipeline(
            routines=['sync_oda_research_groups', 'after_oda'],
            triggered_by='test',
        )

    assert executed == ['sync_oda_research_groups', 'after_oda']
    assert etl_run.status == 'SUCCEEDED'
    assert etl_run.error_message is None
    assert etl_run.current_routine is None

    oda_step = etl_run.steps['sync_oda_research_groups']
    assert oda_step['status'] == 'FAILED'
    assert oda_step['error'] == 'ODA API fora do ar'
    assert oda_step['non_blocking'] is True

    next_step = etl_run.steps['after_oda']
    assert next_step['status'] == 'SUCCEEDED'
    assert next_step['found'] == 5
    assert next_step['succeeded'] == 4
    assert next_step['failed'] == 1

    assert session.rollback.called
    assert rel_mock.called
    assert session.close.called
    assert session.close.called
    assert not logger_mock.error.called
    assert any(
        'Falha na rotina' in call.args[0]
        for call in logger_mock.warning.call_args_list
    )


def test_run_pipeline_stops_when_blocking_routine_fails(monkeypatch):
    engine, _, session = _make_mock_engine_and_session()
    executed: list[str] = []

    def failing_blocking(sess, lattes_ids=None):
        executed.append('blocking_step')
        raise RuntimeError('erro crítico')

    def should_not_run(sess, lattes_ids=None):
        executed.append('after_blocking')
        return Stats(found=1, succeeded=1, failed=0)

    monkeypatch.setitem(
        REGISTRY,
        'blocking_step',
        _make_spec('blocking_step', failing_blocking, blocking=True),
    )
    monkeypatch.setitem(
        REGISTRY,
        'after_blocking',
        _make_spec('after_blocking', should_not_run, blocking=True),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(runner, 'try_acquire_lock', side_effect=_fake_handle),
        patch.object(runner, 'release_lock', return_value=True) as rel_mock,
        patch.object(runner, 'get_write_session', return_value=session),
        patch.object(runner, 'get_etl_session', return_value=session),
        patch.object(runner, 'start_consistency_reports', return_value=[]),
        patch.object(runner, 'finish_consistency_reports'),
        pytest.raises(RuntimeError, match='erro crítico'),
    ):
        runner.run_pipeline(
            routines=['blocking_step', 'after_blocking'],
            triggered_by='test',
        )

    assert executed == ['blocking_step']
    assert session.rollback.called
    assert rel_mock.called
    assert session.close.called
    assert session.close.called

    added_run = session.add.call_args.args[0]
    assert added_run.status == 'FAILED'
    assert added_run.error_message == 'erro crítico'
    assert added_run.steps['blocking_step']['status'] == 'FAILED'
    assert 'non_blocking' not in added_run.steps['blocking_step']


def test_run_pipeline_passes_force_only_when_supported(monkeypatch):
    engine, _, session = _make_mock_engine_and_session()
    received_force: list[bool] = []
    called_no_force: list[bool] = []

    def routine_with_force(sess, lattes_ids=None, force=False):
        received_force.append(force)
        return Stats(found=1, succeeded=1, failed=0)

    def routine_without_force(sess, lattes_ids=None):
        called_no_force.append(True)
        return Stats(found=1, succeeded=1, failed=0)

    monkeypatch.setitem(
        REGISTRY, 'with_force', _make_spec('with_force', routine_with_force)
    )
    monkeypatch.setitem(
        REGISTRY,
        'without_force',
        _make_spec('without_force', routine_without_force),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(runner, 'try_acquire_lock', side_effect=_fake_handle),
        patch.object(runner, 'release_lock', return_value=True),
        patch.object(runner, 'get_write_session', return_value=session),
        patch.object(runner, 'get_etl_session', return_value=session),
        patch.object(runner, 'start_consistency_reports', return_value=[]),
        patch.object(runner, 'finish_consistency_reports'),
    ):
        etl_run = runner.run_pipeline(
            routines=['with_force', 'without_force'],
            triggered_by='test',
            force=True,
        )

    assert etl_run.status == 'SUCCEEDED'
    assert received_force == [True]
    assert called_no_force == [True]
    assert session.close.called
    assert session.close.called


def test_run_pipeline_scoped_locking(monkeypatch):
    engine, _, session = _make_mock_engine_and_session()

    def ok_fn(sess, lattes_ids=None):
        return Stats(found=1, succeeded=1, failed=0)

    monkeypatch.setitem(
        REGISTRY,
        'scrape_oda',
        replace(
            _make_spec('scrape_oda', ok_fn, lock_scope='scraper:oda'),
            kind=RoutineKind.SCRAPER,
        ),
    )
    monkeypatch.setitem(
        REGISTRY,
        'write_job',
        _make_spec('write_job', ok_fn, lock_scope='write_db'),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(
            runner, 'try_acquire_lock', side_effect=_fake_handle
        ) as acq,
        patch.object(runner, 'release_lock', return_value=True) as rel,
        patch.object(runner, 'get_write_session', return_value=session),
        patch.object(runner, 'get_etl_session', return_value=session),
        patch.object(runner, 'start_consistency_reports', return_value=[]),
        patch.object(runner, 'finish_consistency_reports'),
    ):
        runner.run_pipeline(routines=['scrape_oda'], triggered_by='cron')

    assert [c.kwargs['scope'] for c in acq.call_args_list] == ['scraper:oda']
    assert [c.args[0].scope for c in rel.call_args_list] == ['scraper:oda']

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(
            runner, 'try_acquire_lock', side_effect=_fake_handle
        ) as acq2,
        patch.object(runner, 'release_lock', return_value=True) as rel2,
        patch.object(runner, 'get_write_session', return_value=session),
        patch.object(runner, 'get_etl_session', return_value=session),
        patch.object(runner, 'start_consistency_reports', return_value=[]),
        patch.object(runner, 'finish_consistency_reports'),
    ):
        runner.run_pipeline(
            routines=['scrape_oda', 'write_job'], triggered_by='cli'
        )

    assert [c.kwargs['scope'] for c in acq2.call_args_list] == [
        'write_db',
        'scraper:oda',
    ]
    assert [c.args[0].scope for c in rel2.call_args_list] == [
        'scraper:oda',
        'write_db',
    ]


def test_run_pipeline_raises_already_running_on_lock_failure(monkeypatch):
    engine, _, _ = _make_mock_engine_and_session()
    monkeypatch.setitem(
        REGISTRY,
        'write_job',
        _make_spec('write_job', lambda s, lattes_ids=None: Stats()),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'init_etl_db'),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(runner, 'try_acquire_lock', return_value=None),
        pytest.raises(AlreadyRunningError),
    ):
        runner.run_pipeline(routines=['write_job'])
