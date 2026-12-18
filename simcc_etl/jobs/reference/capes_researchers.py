from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import polars as pl
from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import (
    clean_code,
    clean_lattes_id,
    normalize_name_match,
    normalize_text,
)
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import resolve_raw_file_with_metadata

logger = get_logger('simcc_etl.jobs.reference.capes_researchers')

UPSERT_MEMBER_SQL = text("""
    INSERT INTO public.graduate_program_member (
        graduate_program_id,
        researcher_id,
        name,
        normalized_name,
        category,
        ies_acronym,
        lattes_id
    ) VALUES (
        CAST(:graduate_program_id AS uuid),
        CAST(:researcher_id AS uuid),
        :name,
        :normalized_name,
        :category,
        :ies_acronym,
        :lattes_id
    )
    ON CONFLICT (graduate_program_id, normalized_name) DO UPDATE SET
        researcher_id = EXCLUDED.researcher_id,
        name = EXCLUDED.name,
        category = EXCLUDED.category,
        ies_acronym = COALESCE(
            EXCLUDED.ies_acronym,
            public.graduate_program_member.ies_acronym
        ),
        lattes_id = COALESCE(
            EXCLUDED.lattes_id,
            public.graduate_program_member.lattes_id
        );
""")

INSERT_GPR_SQL = text("""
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

UPDATE_GPR_SQL = text("""
    UPDATE public.graduate_program_researcher
    SET type_ = :type_
    WHERE graduate_program_id = CAST(:graduate_program_id AS uuid)
      AND researcher_id = CAST(:researcher_id AS uuid);
""")


@dataclass(frozen=True, slots=True)
class _ResearcherLookup:
    by_lattes: dict[str, str]
    by_name: dict[str, list[str]]
    inst_by_researcher: dict[str, set[str]]
    prog_inst_map: dict[str, set[str]]


def _resolve_researcher_id(
    name_match: str,
    lattes_id: str | None,
    pg_id: str,
    lookup: _ResearcherLookup,
) -> tuple[str | None, str]:
    """Retorna ``(researcher_id, status)`` com desambiguação de homônimos."""
    if lattes_id and lattes_id in lookup.by_lattes:
        return lookup.by_lattes[lattes_id], 'linked'

    candidates = lookup.by_name.get(name_match, [])
    if not candidates:
        return None, 'unlinked_not_found'
    if len(candidates) == 1:
        return candidates[0], 'linked'

    pg_insts = lookup.prog_inst_map.get(pg_id, set())
    if pg_insts:
        matched = [
            cid
            for cid in candidates
            if lookup.inst_by_researcher.get(cid, set()) & pg_insts
        ]
        if len(matched) == 1:
            return matched[0], 'linked'
    return None, 'unlinked_ambiguous_homonym'


def _load_researcher_indexes(
    session: Session,
) -> tuple[dict[str, str], dict[str, list[str]], dict[str, set[str]]]:
    res_rows = (
        session.execute(
            text('SELECT id::TEXT, name, lattes_id FROM public.researcher')
        )
        .mappings()
        .all()
    )
    res_by_lattes: dict[str, str] = {}
    res_by_name: dict[str, list[str]] = defaultdict(list)
    for r in res_rows:
        rid = str(r['id'])
        norm = normalize_name_match(r['name'])
        if norm:
            res_by_name[norm].append(rid)
        lid = clean_lattes_id(r.get('lattes_id'))
        if lid:
            res_by_lattes[lid] = rid

    ri_rows = (
        session.execute(
            text(
                'SELECT researcher_id::TEXT, institution_id::TEXT '
                'FROM public.researcher_institution'
            )
        )
        .mappings()
        .all()
    )
    inst_by_researcher: dict[str, set[str]] = defaultdict(set)
    for row in ri_rows:
        inst_by_researcher[str(row['researcher_id'])].add(
            str(row['institution_id'])
        )
    return res_by_lattes, res_by_name, inst_by_researcher


def _load_program_indexes(
    session: Session,
) -> tuple[dict[str, str], dict[str, set[str]]]:
    prog_rows = (
        session.execute(
            text(
                'SELECT graduate_program_id::TEXT AS id, code, '
                'institution_id::TEXT AS institution_id '
                'FROM public.graduate_program'
            )
        )
        .mappings()
        .all()
    )
    prog_map: dict[str, str] = {}
    prog_inst_map: dict[str, set[str]] = defaultdict(set)
    for p in prog_rows:
        pid = str(p['id'])
        prog_map[clean_code(p['code'])] = pid
        if p.get('institution_id'):
            prog_inst_map[pid].add(str(p['institution_id']))

    gpi_rows = (
        session.execute(
            text(
                'SELECT graduate_program_id::TEXT AS pid, '
                'institution_id::TEXT AS inst_id '
                'FROM public.graduate_program_institution '
                'WHERE institution_id IS NOT NULL'
            )
        )
        .mappings()
        .all()
    )
    for row in gpi_rows:
        prog_inst_map[str(row['pid'])].add(str(row['inst_id']))
    return prog_map, prog_inst_map


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Vincula docentes (indexados ou apenas CAPES) aos programas."""
    settings = settings or Settings()
    csv_file, collected_at = resolve_raw_file_with_metadata(
        settings, 'capes_researchers', 'program_researchers.csv'
    )
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    df = pl.read_csv(csv_file)
    df = df.rename({col: normalize_text(col) for col in df.columns})

    res_by_lattes, res_by_name, inst_by_researcher = (
        _load_researcher_indexes(session)
    )
    prog_map, prog_inst_map = _load_program_indexes(session)
    lookup = _ResearcherLookup(
        by_lattes=res_by_lattes,
        by_name=res_by_name,
        inst_by_researcher=inst_by_researcher,
        prog_inst_map=prog_inst_map,
    )

    members_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    linked_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    failed = 0
    counts_by_status: dict[str, int] = defaultdict(int)

    for row in df.to_dicts():
        raw_name = (row.get('nome') or '').strip()
        name_match = normalize_name_match(raw_name)
        pg_code = clean_code(row.get('id do programa'))
        pg_id = prog_map.get(pg_code)
        if not pg_id or not name_match:
            failed += 1
            continue

        categoria = (
            'PERMANENTE'
            if 'PERMANENTE' in str(row.get('categoria', '')).upper()
            else 'COLABORADOR'
        )
        row_lattes = clean_lattes_id(row.get('lattes_id'))
        raw_ies = row.get('ies') or row.get('sigla ies') or ''
        row_ies = raw_ies.strip() or None

        r_id, status = _resolve_researcher_id(
            name_match, row_lattes, pg_id, lookup
        )
        counts_by_status[status] += 1

        member_key = (pg_id, name_match)
        existing_member = members_by_key.get(member_key)
        if not (
            existing_member and existing_member['category'] == 'PERMANENTE'
        ):
            members_by_key[member_key] = {
                'graduate_program_id': pg_id,
                'researcher_id': r_id,
                'name': raw_name,
                'normalized_name': name_match,
                'category': categoria,
                'ies_acronym': row_ies,
                'lattes_id': row_lattes,
            }

        if r_id:
            link_key = (pg_id, r_id)
            existing_link = linked_by_key.get(link_key)
            if not (
                existing_link and existing_link['type_'] == 'PERMANENTE'
            ):
                linked_by_key[link_key] = {
                    'graduate_program_id': pg_id,
                    'researcher_id': r_id,
                    'type_': categoria,
                }

    members_to_upsert = list(members_by_key.values())
    records_to_insert = list(linked_by_key.values())

    if members_to_upsert:
        names_by_pg: dict[str, list[str]] = defaultdict(list)
        for member in members_to_upsert:
            names_by_pg[member['graduate_program_id']].append(
                member['normalized_name']
            )
        for pg_id, norm_names in names_by_pg.items():
            session.execute(
                text(
                    'DELETE FROM public.graduate_program_member '
                    'WHERE graduate_program_id = CAST(:pg_id AS uuid) '
                    'AND NOT (normalized_name = ANY(:names))'
                ),
                {'pg_id': pg_id, 'names': norm_names},
            )
        session.execute(UPSERT_MEMBER_SQL, members_to_upsert)
    if records_to_insert:
        session.execute(INSERT_GPR_SQL, records_to_insert)
        session.execute(UPDATE_GPR_SQL, records_to_insert)
    if members_to_upsert or records_to_insert:
        session.commit()

    logger.info(
        'Docentes CAPES processados',
        total_members=len(members_to_upsert),
        linked=len(records_to_insert),
        unlinked_not_found=counts_by_status['unlinked_not_found'],
        unlinked_ambiguous_homonym=counts_by_status[
            'unlinked_ambiguous_homonym'
        ],
    )

    return Stats(
        found=len(df),
        succeeded=len(members_to_upsert),
        failed=failed,
        reference_at=collected_at,
    )
