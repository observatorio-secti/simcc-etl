"""Locks de execução do ETL baseados em arquivo (``fcntl.flock``).

Cada escopo vira um arquivo em ``Settings().locks_dir``. O lock é exclusivo,
não bloqueante e liberado pelo kernel quando o processo morre, o que replica
a semântica dos advisory locks de sessão do Postgres usados antes, sem tocar
no banco do SIMCC. API e CLI precisam enxergar o mesmo ``DATA_DIR``.
"""

import fcntl
import os
import re
from dataclasses import dataclass
from pathlib import Path

from simcc_etl.core.settings import Settings

_SCOPE_NAME_RE = re.compile(r'[^A-Za-z0-9_.-]+')


class AlreadyRunningError(Exception):
    """Lançado quando uma tentativa de adquirir o lock concorrente falha."""


@dataclass
class LockHandle:
    scope: str
    path: Path
    fd: int | None


def resolve_lock_name(scope: str) -> str | None:
    """Valida o escopo e devolve o nome do arquivo de lock (ou None)."""
    if scope == 'none':
        return None
    if scope == 'write_db':
        return 'write_db'
    if scope.startswith('scraper:'):
        name = scope.removeprefix('scraper:')
        if not name:
            raise ValueError('Escopo scraper:<name> requer um nome não vazio.')
        return 'scraper-' + _SCOPE_NAME_RE.sub('_', name)
    raise ValueError(f'Escopo de lock desconhecido: {scope!r}')


def try_acquire_lock(
    scope: str = 'write_db', locks_dir: Path | None = None
) -> LockHandle | None:
    """Tenta obter o lock exclusivo do escopo. Retorna None se ocupado."""
    name = resolve_lock_name(scope)
    if name is None:
        return LockHandle(scope=scope, path=Path(), fd=None)

    directory = locks_dir or Settings().locks_dir
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f'{name}.lock'
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except Exception:
        os.close(fd)
        raise
    os.ftruncate(fd, 0)
    os.write(fd, f'{os.getpid()}\n'.encode())
    return LockHandle(scope=scope, path=path, fd=fd)


def release_lock(handle: LockHandle) -> None:
    """Libera um lock obtido por :func:`try_acquire_lock`."""
    if handle.fd is None:
        return
    try:
        fcntl.flock(handle.fd, fcntl.LOCK_UN)
    finally:
        os.close(handle.fd)
        handle.fd = None
