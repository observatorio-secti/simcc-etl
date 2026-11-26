from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients.openalex import OpenAlexClient
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats

logger = get_logger('simcc_etl.jobs.sync.openalex')


def _clean_orcid(orcid: str | None) -> str | None:
    if not orcid:
        return None
    cleaned = str(orcid).strip()
    for prefix in ('https://orcid.org/', 'http://orcid.org/', 'orcid.org/'):
        if cleaned.startswith(prefix):
            cleaned = cleaned[len(prefix) :].strip()
    return cleaned if cleaned else None


def _build_abstract(inverted_index: dict[str, list[int]] | None) -> str | None:
    if not inverted_index or not any(inverted_index.values()):
        return None
    length = max(max(v) for v in inverted_index.values())
    tokens = [''] * (length + 1)
    for word, positions in inverted_index.items():
        for pos in positions:
            tokens[pos] = word
    return ' '.join(tokens)


def _safe_get(data: Any, *keys: str) -> Any:
    for k in keys:
        if not isinstance(data, dict):
            return None
        data = data.get(k)
    return data


def _partition_unseen_and_retry(
    rows: list[Any], known_404: set[str]
) -> list[Any]:
    """Ordena registros colocando os que já deram 404 no final da fila."""
    if not known_404:
        return rows
    unseen = [row for row in rows if str(row['id']) not in known_404]
    retry = [row for row in rows if str(row['id']) in known_404]
    logger.info(
        f'Queue partitioned: {len(unseen)} unseen prioritized, '
        f'{len(retry)} prior 404 pushed to end'
    )
    return unseen + retry


def _process_article(
    client: OpenAlexClient,
    row: Any,
    session: Session,
    insert_art_sql: Any,
) -> bool:
    article_id = row['id']
    raw_doi = row['doi']
    doi = str(raw_doi).strip() if raw_doi else ''
    if not doi:
        return False

    payload = client.fetch_work(article_id, doi)
    if payload is None:
        return False

    try:
        abstract = _build_abstract(payload.get('abstract_inverted_index'))
        authorships = payload.get('authorships', [])
        authors = [
            _safe_get(a, 'author', 'display_name')
            for a in authorships
            if _safe_get(a, 'author', 'display_name')
        ]
        inst_name = _safe_get(
            payload, 'primary_location', 'source', 'display_name'
        )
        issn_val = _safe_get(payload, 'primary_location', 'source', 'issn')
        issn_str = str(issn_val) if issn_val is not None else None

        with session.begin_nested():
            session.execute(
                insert_art_sql,
                {
                    'id': uuid4(),
                    'article_id': article_id,
                    'article_institution': inst_name,
                    'issn': issn_str,
                    'abstract': abstract,
                    'authors': '; '.join(authors),
                    'citations_count': payload.get('cited_by_count', 0),
                    'language': payload.get('language'),
                    'landing_page_url': _safe_get(
                        payload, 'primary_location', 'landing_page_url'
                    ),
                    'pdf': _safe_get(payload, 'primary_location', 'pdf_url'),
                },
            )
        return True
    except Exception as e:
        logger.warning(
            f'Failed to insert article {article_id} (DOI: {doi}): {e}'
        )
        return False


def _process_researcher(
    client: OpenAlexClient,
    row: Any,
    session: Session,
    insert_res_sql: Any,
) -> bool:
    r_id = row['id']
    orcid = _clean_orcid(row['orcid'])
    if not orcid:
        return False

    payload = client.fetch_author(r_id, orcid)
    if payload is None:
        return False

    try:
        with session.begin_nested():
            session.execute(
                insert_res_sql,
                {
                    'researcher_id': r_id,
                    'h_index': _safe_get(payload, 'summary_stats', 'h_index'),
                    'works_count': payload.get('works_count'),
                    'cited_by_count': payload.get('cited_by_count'),
                    'i10_index': _safe_get(
                        payload, 'summary_stats', 'i10_index'
                    ),
                    'scopus': _safe_get(payload, 'ids', 'scopus'),
                    'orcid': orcid[:19],
                    'openalex': payload.get('id'),
                },
            )
        return True
    except Exception as e:
        logger.warning(
            f'Failed to insert researcher {r_id} (ORCID: {orcid}): {e}'
        )
        return False


def run(
    session: Session,
    *,
    researcher_ids: list[str] | None = None,
    lattes_ids: list[str] | None = None,
    batch_size: int | None = None,
    storage_dir: Path | None = None,
) -> Stats:
    """Consulta OpenAlex por novos artigos (DOI) e pesquisadores (ORCID)."""
    logger.info('Starting openalex sync job')
    cfg = Settings()
    effective_batch_size = batch_size or cfg.OPENALEX_BATCH_COMMIT_SIZE

    art_where = [
        'bp.doi IS NOT NULL',
        "TRIM(bp.doi) != ''",
        'oa.article_id IS NULL',
    ]
    art_params: dict[str, Any] = {}
    if researcher_ids:
        art_where.append('bp.researcher_id = ANY(:researcher_ids)')
        art_params['researcher_ids'] = list(researcher_ids)
    if lattes_ids:
        art_where.append('r.lattes_id = ANY(:lattes_ids)')
        art_params['lattes_ids'] = list(lattes_ids)

    art_join = (
        'JOIN researcher r ON r.id = bp.researcher_id' if lattes_ids else ''
    )
    art_sql_str = f"""
        SELECT bp.id, bp.doi
        FROM bibliographic_production bp
        {art_join}
        LEFT JOIN openalex_article oa ON oa.article_id = bp.id
        WHERE {' AND '.join(art_where)};
    """
    art_rows = list(
        session.execute(text(art_sql_str), art_params).mappings().all()
    )

    res_where = [
        'r.orcid IS NOT NULL',
        "TRIM(r.orcid) != ''",
        'oar.researcher_id IS NULL',
    ]
    res_params: dict[str, Any] = {}
    if researcher_ids:
        res_where.append('r.id = ANY(:researcher_ids)')
        res_params['researcher_ids'] = list(researcher_ids)
    if lattes_ids:
        res_where.append('r.lattes_id = ANY(:lattes_ids)')
        res_params['lattes_ids'] = list(lattes_ids)

    res_sql_str = f"""
        SELECT r.id, r.orcid
        FROM researcher r
        LEFT JOIN openalex_researcher oar ON oar.researcher_id = r.id
        WHERE {' AND '.join(res_where)};
    """
    res_rows = list(
        session.execute(text(res_sql_str), res_params).mappings().all()
    )

    insert_art_sql = text("""
        INSERT INTO openalex_article (
            id, article_id, article_institution, issn,
            abstract, authors, citations_count, language,
            landing_page_url, pdf
        ) VALUES (
            :id, :article_id, :article_institution, :issn,
            :abstract, :authors, :citations_count, :language,
            :landing_page_url, :pdf
        )
        ON CONFLICT (article_id) DO NOTHING;
    """)

    insert_res_sql = text("""
        INSERT INTO openalex_researcher (
            researcher_id, h_index, works_count,
            cited_by_count, i10_index, scopus, orcid, openalex
        ) VALUES (
            :researcher_id, :h_index, :works_count,
            :cited_by_count, :i10_index, :scopus,
            :orcid, :openalex
        )
        ON CONFLICT (researcher_id) DO NOTHING;
    """)

    succeeded = 0
    failed = 0
    uncommitted_count = 0

    with OpenAlexClient(settings=cfg, storage_dir=storage_dir) as client:
        art_rows = _partition_unseen_and_retry(
            art_rows, client.known_not_found_ids('article')
        )
        res_rows = _partition_unseen_and_retry(
            res_rows, client.known_not_found_ids('researcher')
        )
        total_found = len(art_rows) + len(res_rows)

        for row in art_rows:
            if _process_article(client, row, session, insert_art_sql):
                succeeded += 1
                uncommitted_count += 1
                if uncommitted_count >= effective_batch_size:
                    session.commit()
                    uncommitted_count = 0
            else:
                failed += 1

        for row in res_rows:
            if _process_researcher(client, row, session, insert_res_sql):
                succeeded += 1
                uncommitted_count += 1
                if uncommitted_count >= effective_batch_size:
                    session.commit()
                    uncommitted_count = 0
            else:
                failed += 1

    if uncommitted_count > 0:
        session.commit()

    logger.info(
        f'Finished openalex sync: {succeeded}/{total_found} '
        f'succeeded, {failed} failed'
    )
    return Stats(found=total_found, succeeded=succeeded, failed=failed)
