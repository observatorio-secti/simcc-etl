import zlib

from sqlalchemy import text

WRITE_DB_LOCK_ID = 9001001
SCRAPER_LOCK_BASE = 9_100_000
SCRAPER_LOCK_RANGE = 100_000


class AlreadyRunningError(Exception):
    """Lançado quando uma tentativa de adquirir o lock concorrente falha."""


def resolve_lock_id(scope: str) -> int | None:
    """Resolve um escopo para um ID de advisory lock do Postgres."""
    if scope == 'none':
        return None
    if scope == 'write_db':
        return WRITE_DB_LOCK_ID
    if scope.startswith('scraper:'):
        name = scope.removeprefix('scraper:')
        if not name:
            raise ValueError('Escopo scraper:<name> requer um nome não vazio.')
        offset = zlib.crc32(name.encode('utf-8')) % SCRAPER_LOCK_RANGE
        return SCRAPER_LOCK_BASE + offset
    raise ValueError(f'Escopo de lock desconhecido: {scope!r}')


def try_acquire_lock(conn, scope: str = 'write_db') -> bool:
    """Tenta obter um lock consultivo exclusivo no PostgreSQL para o escopo."""
    lock_id = resolve_lock_id(scope)
    if lock_id is None:
        return True
    sql = text('SELECT pg_try_advisory_lock(:id)')
    return bool(conn.execute(sql, {'id': lock_id}).scalar())


def release_lock(conn, scope: str = 'write_db') -> bool:
    """Libera o lock consultivo exclusivo no PostgreSQL para o escopo."""
    lock_id = resolve_lock_id(scope)
    if lock_id is None:
        return True
    sql = text('SELECT pg_advisory_unlock(:id)')
    return bool(conn.execute(sql, {'id': lock_id}).scalar())
