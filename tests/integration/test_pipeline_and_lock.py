from unittest.mock import MagicMock

import pytest

from simcc_etl.core.locking import (
    AlreadyRunningError,
    release_lock,
    try_acquire_lock,
)
from simcc_etl.core.types import (
    RoutineCategory,
    RoutineKind,
    ScheduleCadence,
    Stats,
)
from simcc_etl.orchestration import (
    RoutineSpec,
    get_profile_routines,
    get_routine_catalog,
    register_routine,
)


def test_stats_dataclass():
    s = Stats(found=10, succeeded=9, failed=1)
    assert s.found == 10
    assert s.succeeded == 9
    assert s.failed == 1


def test_register_and_get_routines():
    def dummy_fn(session, lattes_ids=None):
        return Stats(found=1, succeeded=1, failed=0)

    register_routine(
        RoutineSpec(
            id='dummy_routine',
            fn=dummy_fn,
            title='Dummy',
            description='Dummy routine',
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.MANUAL,
        )
    )
    ids = {item['id'] for item in get_routine_catalog()}
    assert 'dummy_routine' in ids


def test_default_routines_excludes_hop_seed():
    daily_routines = get_profile_routines('daily')
    assert 'hop_seed' not in daily_routines
    assert 'soap_lattes' in daily_routines
    assert 'hop_index' in daily_routines
    assert 'publish_to_read_db' in daily_routines


def test_try_acquire_lock_mock():
    mock_conn = MagicMock()
    mock_conn.execute.return_value.scalar.return_value = True

    assert try_acquire_lock(mock_conn) is True

    mock_conn.execute.return_value.scalar.return_value = False
    assert try_acquire_lock(mock_conn) is False


def test_release_lock_mock():
    mock_conn = MagicMock()
    mock_conn.execute.return_value.scalar.return_value = True

    assert release_lock(mock_conn) is True


def test_already_running_error():
    with pytest.raises(AlreadyRunningError):
        raise AlreadyRunningError('ETL já em execução')
