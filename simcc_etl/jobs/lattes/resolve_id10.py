from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients.cnpq_soap import fetch_lattes_10_id
from simcc_etl.core.logging import get_logger
from simcc_etl.core.types import Stats

logger = get_logger('simcc_etl.jobs.lattes.resolve_id10')


def run(
    session: Session,
    researcher_ids: list[str] | None = None,
    lattes_ids: list[str] | None = None,
) -> Stats:
    """Resolve e persiste o ID de 10 dígitos do CNPq para os pesquisadores."""
    logger.info('Starting resolve_cnpq_lattes_id routine')
    where_clauses = ['1=1']
    params: dict[str, object] = {}

    if researcher_ids or lattes_ids:
        if researcher_ids:
            where_clauses.append('id = ANY(:researcher_ids)')
            params['researcher_ids'] = list(researcher_ids)
        if lattes_ids:
            where_clauses.append('lattes_id = ANY(:lattes_ids)')
            params['lattes_ids'] = list(lattes_ids)
    else:
        where_clauses.append('lattes_10_id IS NULL')

    where_sql = ' AND '.join(where_clauses)
    sql = text(f'SELECT id, lattes_id FROM researcher WHERE {where_sql};')
    researchers = session.execute(sql, params).mappings().all()

    found = len(researchers)
    succeeded = 0
    failed = 0

    update_sql = text("""
        UPDATE researcher
        SET lattes_10_id = :lattes_10_id
        WHERE id = :id;
    """)

    for row in researchers:
        r_id = row['id']
        l_id = row['lattes_id']
        try:
            l10 = fetch_lattes_10_id(l_id)
            if l10:
                session.execute(update_sql, {'id': r_id, 'lattes_10_id': l10})
                succeeded += 1
            else:
                failed += 1
        except Exception as e:
            logger.warning(f'Failed resolving lattes_10 for {r_id}: {e}')
            failed += 1

    session.commit()
    logger.info(
        f'Finished resolve_cnpq_lattes_id: {succeeded}/{found} resolved, '
        f'{failed} unresolved'
    )
    return Stats(found=found, succeeded=succeeded, failed=failed)
