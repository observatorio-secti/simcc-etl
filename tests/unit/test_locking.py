from unittest.mock import MagicMock

import pytest

from simcc_etl.core.locking import (
    WRITE_DB_LOCK_ID,
    AlreadyRunningError,
    release_lock,
    resolve_lock_id,
    try_acquire_lock,
)


def test_resolve_lock_id_scopes():
    assert resolve_lock_id('write_db') == WRITE_DB_LOCK_ID
    assert resolve_lock_id('write_db') == 9001001
    assert resolve_lock_id('none') is None

    oda_id = resolve_lock_id('scraper:oda')
    capes_id = resolve_lock_id('scraper:capes')
    assert isinstance(oda_id, int)
    assert isinstance(capes_id, int)
    assert 9100000 <= oda_id <= 9199999
    assert 9100000 <= capes_id <= 9199999
    assert oda_id == resolve_lock_id('scraper:oda')
    assert oda_id != capes_id


@pytest.mark.parametrize('bad_scope', ['', 'scraper:', 'unknown', 'read_db'])
def test_resolve_lock_id_invalid_scope(bad_scope):
    with pytest.raises(ValueError, match='Escopo'):
        resolve_lock_id(bad_scope)


def test_try_acquire_and_release_lock_none_scope():
    conn = MagicMock()
    assert try_acquire_lock(conn, scope='none') is True
    assert release_lock(conn, scope='none') is True
    conn.execute.assert_not_called()


def test_try_acquire_and_release_lock_executes_advisory_sql():
    conn = MagicMock()
    conn.execute.return_value.scalar.return_value = True

    assert try_acquire_lock(conn, scope='scraper:oda') is True
    _, params = conn.execute.call_args[0]
    assert params == {'id': resolve_lock_id('scraper:oda')}

    conn.execute.reset_mock()
    conn.execute.return_value.scalar.return_value = False
    assert try_acquire_lock(conn, scope='write_db') is False

    conn.execute.reset_mock()
    conn.execute.return_value.scalar.return_value = True
    assert release_lock(conn, scope='scraper:oda') is True
    _, rel_params = conn.execute.call_args[0]
    assert rel_params == {'id': resolve_lock_id('scraper:oda')}


def test_already_running_error_is_exception():
    err = AlreadyRunningError('busy')
    assert isinstance(err, Exception)
    assert str(err) == 'busy'
