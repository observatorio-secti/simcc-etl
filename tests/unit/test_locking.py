import subprocess
import sys

import pytest

from simcc_etl.core.locking import (
    AlreadyRunningError,
    release_lock,
    resolve_lock_name,
    try_acquire_lock,
)


def test_resolve_lock_name_scopes():
    assert resolve_lock_name('write_db') == 'write_db'
    assert resolve_lock_name('none') is None
    assert resolve_lock_name('scraper:oda') == 'scraper-oda'
    assert resolve_lock_name('scraper:../x y') == 'scraper-.._x_y'
    assert resolve_lock_name('scraper:oda') != resolve_lock_name(
        'scraper:capes'
    )


@pytest.mark.parametrize('bad_scope', ['', 'scraper:', 'unknown', 'read_db'])
def test_resolve_lock_name_invalid_scope(bad_scope):
    with pytest.raises(ValueError, match='Escopo'):
        resolve_lock_name(bad_scope)


def test_none_scope_does_not_touch_disk(tmp_path):
    handle = try_acquire_lock('none', locks_dir=tmp_path / 'locks')
    assert handle is not None
    release_lock(handle)
    assert not (tmp_path / 'locks').exists()


def test_lock_is_exclusive_and_released(tmp_path):
    first = try_acquire_lock('write_db', locks_dir=tmp_path)
    assert first is not None
    assert try_acquire_lock('write_db', locks_dir=tmp_path) is None

    other = try_acquire_lock('scraper:oda', locks_dir=tmp_path)
    assert other is not None
    release_lock(other)

    release_lock(first)
    again = try_acquire_lock('write_db', locks_dir=tmp_path)
    assert again is not None
    release_lock(again)
    release_lock(again)  # idempotente


def test_lock_is_exclusive_across_processes(tmp_path):
    handle = try_acquire_lock('write_db', locks_dir=tmp_path)
    assert handle is not None
    code = (
        'import sys; from pathlib import Path;'
        'from simcc_etl.core.locking import try_acquire_lock;'
        'h = try_acquire_lock("write_db", locks_dir=Path(sys.argv[1]));'
        'sys.exit(0 if h is None else 1)'
    )
    busy = subprocess.run(
        [sys.executable, '-c', code, str(tmp_path)], check=False
    )
    assert busy.returncode == 0

    release_lock(handle)
    free = subprocess.run(
        [sys.executable, '-c', code, str(tmp_path)], check=False
    )
    assert free.returncode == 1


def test_already_running_error_is_exception():
    err = AlreadyRunningError('busy')
    assert isinstance(err, Exception)
    assert str(err) == 'busy'
