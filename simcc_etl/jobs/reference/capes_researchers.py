from typing import Any

import polars as pl
from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import (
    clean_code,
    normalize_name_match,
    normalize_text,
)
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import resolve_raw_file

logger = get_logger('simcc_etl.jobs.reference.capes_researchers')


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Vincula pesquisadores aos programas de pós-graduação."""
    settings = settings or Settings()
    csv_file = resolve_raw_file(
        settings, 'capes_researchers', 'program_researchers.csv'
    )
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    df = pl.read_csv(csv_file)
    df = df.rename({col: normalize_text(col) for col in df.columns})

    res_rows = (
        session.execute(text('SELECT id::TEXT, name FROM public.researcher'))
        .mappings()
        .all()
    )
    res_map = {normalize_name_match(r['name']): str(r['id']) for r in res_rows}

    prog_rows = (
        session.execute(
            text(
                'SELECT graduate_program_id::TEXT AS id, code '
                'FROM public.graduate_program'
            )
        )
        .mappings()
        .all()
    )
    prog_map = {clean_code(p['code']): str(p['id']) for p in prog_rows}

    records_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    failed = 0

    for row in df.to_dicts():
        name_match = normalize_name_match(row.get('nome'))
        pg_code = clean_code(row.get('id do programa'))
        categoria = (
            'PERMANENTE'
            if 'PERMANENTE' in str(row.get('categoria', '')).upper()
            else 'COLABORADOR'
        )

        r_id = res_map.get(name_match)
        pg_id = prog_map.get(pg_code)

        if not r_id or not pg_id:
            failed += 1
            continue

        key = (pg_id, r_id)
        existing = records_by_key.get(key)
        if existing and existing['type_'] == 'PERMANENTE':
            continue
        records_by_key[key] = {
            'graduate_program_id': pg_id,
            'researcher_id': r_id,
            'type_': categoria,
        }

    records_to_insert = list(records_by_key.values())
    succeeded = len(records_to_insert)

    if records_to_insert:
        # Vale para o schema antigo (com year) e para o novo (PK no par):
        # com UNIQUE (programa, pesquisador, year), uma linha sem year nunca
        # conflita, então ON CONFLICT DO NOTHING duplicaria o vínculo.
        insert_sql = text("""
            INSERT INTO public.graduate_program_researcher
                (graduate_program_id, researcher_id, type_)
            SELECT
                CAST(:graduate_program_id AS uuid),
                CAST(:researcher_id AS uuid),
                :type_
            WHERE NOT EXISTS (
                SELECT 1 FROM public.graduate_program_researcher gpr
                WHERE gpr.graduate_program_id
                      = CAST(:graduate_program_id AS uuid)
                  AND gpr.researcher_id = CAST(:researcher_id AS uuid)
            );
        """)
        update_sql = text("""
            UPDATE public.graduate_program_researcher
            SET type_ = :type_
            WHERE graduate_program_id = CAST(:graduate_program_id AS uuid)
              AND researcher_id = CAST(:researcher_id AS uuid);
        """)
        session.execute(insert_sql, records_to_insert)
        session.execute(update_sql, records_to_insert)
        session.commit()

    return Stats(found=len(df), succeeded=succeeded, failed=failed)
