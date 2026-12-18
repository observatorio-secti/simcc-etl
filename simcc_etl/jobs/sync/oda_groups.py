import asyncio
import json
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from simcc_etl.clients.oda import OdaClient
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import (
    parse_manifest_collected_at,
    read_latest_snapshot,
)

logger = get_logger('simcc_etl.jobs.sync.oda_groups')

_SITUATION_PRIORITY = {
    'CERTIFICADO': 3,
    'AGUARDANDO_CERTIFICACAO': 2,
    'EM_PREENCHIMENTO': 1,
}


def _build_record(
    group: dict[str, Any], leaders: list[dict[str, str]]
) -> dict[str, Any]:
    institutions = group.get('instituicoes') or []
    inst = next(
        (i for i in institutions if i.get('tipoRelacao') == 'SEDE'), None
    ) or (institutions[0] if institutions else {})
    raw_id = group.get('id')
    oda_id = str(raw_id).strip() if raw_id else ''
    dgp_id = group.get('dgpId') or f'ODA_{oda_id}'
    return {
        'oda_id': oda_id,
        'dgp_id': dgp_id,
        'name': group.get('nome'),
        'area': group.get('areaPredominante'),
        'year': group.get('anoFormacao'),
        'situation': group.get('situacao'),
        'institution_acronym': inst.get('sigla'),
        'institution_name': inst.get('nome'),
        'leaders': leaders,
    }


def _get_researcher_lattes_map(session: Session) -> dict[str, str]:
    """Retorna dicionário mapeando lattes_id para id do pesquisador."""
    rows = (
        session.execute(
            text(
                'SELECT id::TEXT, lattes_id '
                'FROM public.researcher '
                'WHERE lattes_id IS NOT NULL;'
            )
        )
        .mappings()
        .all()
    )
    return {r['lattes_id'].strip(): r['id'] for r in rows if r['lattes_id']}


def _deduplicate_records(
    records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Remove duplicatas por (name, institution_acronym) mantendo a melhor."""
    deduped: dict[tuple[str, str], dict[str, Any]] = {}
    passthrough: list[dict[str, Any]] = []

    def _rank(rec: dict[str, Any]) -> tuple[int, int]:
        prio = _SITUATION_PRIORITY.get(rec.get('situation') or '', 0)
        year = rec.get('year') or 0
        return (prio, year)

    for rec in records:
        name = rec.get('name')
        inst = rec.get('institution_acronym')
        if not name or not inst:
            passthrough.append(rec)
            continue
        key = (name, inst)
        existing = deduped.get(key)
        if existing is None or _rank(rec) > _rank(existing):
            deduped[key] = rec

    return list(deduped.values()) + passthrough


def _save_groups_to_database(
    session: Session, records: list[dict[str, Any]]
) -> tuple[int, int]:
    """Salva os grupos e seus líderes nas tabelas de grupos de pesquisa."""
    researcher_map = _get_researcher_lattes_map(session)
    unique_records = _deduplicate_records(records)

    upsert_group_sql = text("""
        INSERT INTO public.research_group (
            id, name, institution, first_leader, first_leader_id,
            second_leader, second_leader_id, area, group_identifier,
            year, institution_name
        ) VALUES (
            COALESCE(CAST(:id AS uuid), gen_random_uuid()),
            :name, :institution, :first_leader, :first_leader_id,
            :second_leader, :second_leader_id, :area, :group_identifier,
            :year, :institution_name
        )
        ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name,
            institution = EXCLUDED.institution,
            first_leader = EXCLUDED.first_leader,
            first_leader_id = EXCLUDED.first_leader_id,
            second_leader = EXCLUDED.second_leader,
            second_leader_id = EXCLUDED.second_leader_id,
            area = EXCLUDED.area,
            group_identifier = EXCLUDED.group_identifier,
            year = EXCLUDED.year,
            institution_name = EXCLUDED.institution_name
        RETURNING id, group_identifier;
    """)

    update_by_name_inst_sql = text("""
        UPDATE public.research_group SET
            name = :name,
            institution = :institution,
            first_leader = :first_leader,
            first_leader_id = :first_leader_id,
            second_leader = :second_leader,
            second_leader_id = :second_leader_id,
            area = :area,
            group_identifier = :group_identifier,
            year = :year,
            institution_name = :institution_name
        WHERE id = (
            SELECT id FROM public.research_group
            WHERE group_identifier = :group_identifier
               OR (name = :name AND institution = :institution)
            LIMIT 1
        )
        RETURNING id, group_identifier;
    """)

    insert_relation_sql = text("""
        INSERT INTO public.research_group_researcher (
            research_group_id, researcher_id
        )
        VALUES (:research_group_id, :researcher_id)
        ON CONFLICT (research_group_id, researcher_id) DO NOTHING;
    """)

    succeeded = 0
    failed = 0

    for rec in unique_records:
        try:
            leaders = (rec.get('leaders') or [])[:2]
            leaders += [{'name': None, 'lattes_id': None}] * (2 - len(leaders))
            first, second = leaders

            first_lattes = (first.get('lattes_id') or '').strip()
            second_lattes = (second.get('lattes_id') or '').strip()

            first_id = (
                researcher_map.get(first_lattes) if first_lattes else None
            )
            second_id = (
                researcher_map.get(second_lattes) if second_lattes else None
            )

            params = {
                'id': rec.get('oda_id') or None,
                'name': rec.get('name'),
                'institution': rec.get('institution_acronym'),
                'first_leader': first.get('name'),
                'first_leader_id': first_id,
                'second_leader': second.get('name'),
                'second_leader_id': second_id,
                'area': rec.get('area'),
                'group_identifier': rec.get('dgp_id'),
                'year': rec.get('year'),
                'institution_name': rec.get('institution_name'),
            }

            with session.begin_nested():
                try:
                    with session.begin_nested():
                        res = (
                            session.execute(upsert_group_sql, params)
                            .mappings()
                            .first()
                        )
                except IntegrityError:
                    res = (
                        session.execute(update_by_name_inst_sql, params)
                        .mappings()
                        .first()
                    )

                if res and res.get('id'):
                    group_id = res['id']
                    relations = []
                    if first_id:
                        relations.append({
                            'research_group_id': group_id,
                            'researcher_id': first_id,
                        })
                    if second_id and second_id != first_id:
                        relations.append({
                            'research_group_id': group_id,
                            'researcher_id': second_id,
                        })
                    if relations:
                        session.execute(insert_relation_sql, relations)

            succeeded += 1
        except Exception as e:
            logger.error(f'Erro ao salvar grupo {rec.get("name")}: {e}')
            failed += 1

    session.commit()
    return succeeded, failed


def _load_records_with_metadata(
    settings: Settings,
) -> tuple[list[dict[str, Any]], datetime | None]:
    snapshot = read_latest_snapshot(settings.raw_dir, 'oda')
    if snapshot is not None:
        snapshot_dir, manifest = snapshot
        groups_file = snapshot_dir / 'groups.json'
        if groups_file.is_file():
            raw_items = json.loads(groups_file.read_text(encoding='utf-8'))
            records = [
                _build_record(item['group'], item.get('leaders') or [])
                if 'group' in item
                else item
                for item in raw_items
            ]
            return records, parse_manifest_collected_at(manifest)

    if not settings.ODA_API_URL:
        logger.warning('ODA_API_URL not configured. Skipping routine.')
        return [], None

    paired = asyncio.run(
        OdaClient(settings=settings).fetch_groups_and_leaders()
    )
    return [_build_record(group, leaders) for group, leaders in paired], None


def _load_records(settings: Settings) -> list[dict[str, Any]]:
    return _load_records_with_metadata(settings)[0]


def run(
    session: Session,
    *,
    researcher_ids: list[str] | None = None,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Sincroniza grupos de pesquisa da ODA (snapshot ou API) no write_db."""
    logger.info('Starting oda_groups sync job')
    cfg = settings or Settings()

    records, collected_at = _load_records_with_metadata(cfg)
    found = len(records)
    if found == 0:
        logger.info('Nenhum grupo ODA para sincronizar.')
        return Stats(found=0, succeeded=0, failed=0)

    succeeded, failed = _save_groups_to_database(session, records)
    logger.info(
        'Sincronização ODA concluída',
        found=found,
        succeeded=succeeded,
        failed=failed,
    )
    return Stats(
        found=found,
        succeeded=succeeded,
        failed=failed,
        reference_at=collected_at,
    )
