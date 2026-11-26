import ast
import json
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import normalize_text
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import read_latest_snapshot

logger = get_logger('simcc_etl.jobs.reference.capes_programs')

LOCATION_PARTS = 2


def _resolve_capes_csv(settings: Settings, filename: str) -> Path:
    snapshot = read_latest_snapshot(settings.raw_dir, 'capes')
    if snapshot is not None:
        candidate = snapshot[0] / filename
        if candidate.exists():
            return candidate
    return settings.seed_dir / filename


def get_institutions_mapping(session: Session) -> dict[str, str]:
    sql = text(
        'SELECT id::TEXT, name, acronym FROM public.institution '
        'WHERE name IS NOT NULL '
        "AND acronym IS NOT NULL AND TRIM(acronym) <> ''"
    )
    result = session.execute(sql).mappings().all()
    mapping: dict[str, str] = {}
    for row in result:
        inst_id = str(row['id'])
        norm_name = normalize_text(row['name'])
        norm_acronym = normalize_text(row['acronym'])
        mapping[norm_name] = inst_id
        if norm_acronym:
            stripped = re.sub(
                rf'\(\s*{re.escape(norm_acronym)}\s*\)',
                '',
                norm_name,
            )
            name_without_acronym = re.sub(r'\s+', ' ', stripped).strip()
            if name_without_acronym and name_without_acronym != norm_name:
                mapping.setdefault(name_without_acronym, inst_id)
    return mapping


def _parse_courses_list(cursos_raw: Any) -> list[dict[str, Any]]:
    if isinstance(cursos_raw, list):
        return cursos_raw
    raw_str = str(cursos_raw).strip()
    if not raw_str:
        return []
    for parser in (ast.literal_eval, json.loads):
        try:
            parsed = parser(raw_str)
            if isinstance(parsed, list):
                return parsed
        except Exception:
            continue
    logger.warning(f'Não foi possível interpretar cursos: {raw_str[:120]}')
    return []


def _parse_courses(cursos_raw: Any) -> tuple[bool, str, str]:
    visible = False
    types = []
    modality = ''

    if cursos_raw is not None:
        for course in _parse_courses_list(cursos_raw):
            if not isinstance(course, dict):
                continue
            c_norm = {normalize_text(k): v for k, v in course.items()}
            if normalize_text(c_norm.get('situacao')) == 'em funcionamento':
                visible = True
            n_val = normalize_text(c_norm.get('nota', ''))
            l_val = normalize_text(c_norm.get('nivel', ''))
            modality = f'{n_val}|{l_val}'
            types.append(str(c_norm.get('nivel', '') or ''))

    prog_modality = (
        'PROFISSIONAL' if 'profissional' in modality else 'ACADÊMICO'
    )
    return visible, prog_modality, '/'.join(types)


def _parse_start_date(raw_start: str | None) -> date | None:
    if not raw_start:
        return None
    try:
        return datetime.strptime(raw_start, '%d/%m/%Y').date()
    except Exception:
        return None


def process_program_row(
    pg: dict, institutions_map: dict[str, str]
) -> tuple[dict | None, str | None]:
    if pg.get('situacao') != 'EM FUNCIONAMENTO':
        return None, "Ignorado: Situação não é 'EM FUNCIONAMENTO'"

    municipio_raw = str(pg.get('ies_municipio', ''))
    cs = municipio_raw.split(' - ')
    city, state = cs if len(cs) == LOCATION_PARTS else ('', '')

    ies_nome = str(pg.get('ies_nome', ''))
    institution_id = institutions_map.get(normalize_text(ies_nome))
    if not institution_id:
        return None, f'Erro: Instituição não encontrada no banco ({ies_nome})'

    visible, prog_modality, prog_type = _parse_courses(pg.get('cursos'))
    phone = ''.join(c for c in str(pg.get('ies_telefones', '')) if c.isdigit())

    return {
        'code': pg.get('codigo'),
        'name': pg.get('nome'),
        'name_en': pg.get('nome ingles'),
        'basic_area': pg.get('area basica'),
        'cooperation_project': pg.get('projetos_coop'),
        'area': pg.get('area de avaliacao'),
        'modality': prog_modality,
        'type': prog_type,
        'institution_id': institution_id,
        'state': state,
        'city': city,
        'visible': visible,
        'site': pg.get('ies_url'),
        'coordinator': pg.get('coordenador'),
        'email': pg.get('ies_email'),
        'start': _parse_start_date(pg.get('ies_inicio')),
        'phone': phone,
        'periodicity': '',
    }, None


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Importa programas de pós-graduação a partir de programs.csv."""
    settings = settings or Settings()
    csv_file = _resolve_capes_csv(settings, 'programs.csv')
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    df = pl.read_csv(csv_file)
    df = df.rename({col: normalize_text(col) for col in df.columns})

    institutions_map = get_institutions_mapping(session)
    valid_programs = []
    failed_count = 0

    for row in df.to_dicts():
        data, _ = process_program_row(row, institutions_map)
        if data:
            valid_programs.append(data)
        else:
            failed_count += 1

    if valid_programs:
        session.execute(
            text(
                'CREATE UNIQUE INDEX IF NOT EXISTS uq_graduate_program_code '
                'ON public.graduate_program (code);'
            )
        )
        query = text("""
            INSERT INTO public.graduate_program (
                code, name, name_en, basic_area, cooperation_project, area,
                modality, type, institution_id, state, city, visible, site,
                coordinator, email, "start", phone, periodicity
            ) VALUES (
                :code, :name, :name_en, :basic_area, :cooperation_project,
                :area, :modality, :type, :institution_id, :state, :city,
                :visible, :site, :coordinator, :email, :start, :phone,
                :periodicity
            ) ON CONFLICT (code) DO UPDATE SET
                name = COALESCE(public.graduate_program.name,
                                EXCLUDED.name),
                name_en = COALESCE(public.graduate_program.name_en,
                                   EXCLUDED.name_en),
                basic_area = COALESCE(public.graduate_program.basic_area,
                                      EXCLUDED.basic_area),
                cooperation_project = COALESCE(
                    public.graduate_program.cooperation_project,
                    EXCLUDED.cooperation_project
                ),
                area = COALESCE(public.graduate_program.area,
                                EXCLUDED.area),
                modality = COALESCE(public.graduate_program.modality,
                                    EXCLUDED.modality),
                type = COALESCE(public.graduate_program.type,
                                EXCLUDED.type),
                institution_id = COALESCE(
                    public.graduate_program.institution_id,
                    EXCLUDED.institution_id
                ),
                state = COALESCE(public.graduate_program.state,
                                 EXCLUDED.state),
                city = COALESCE(public.graduate_program.city,
                                EXCLUDED.city),
                visible = EXCLUDED.visible,
                site = COALESCE(public.graduate_program.site,
                                EXCLUDED.site),
                coordinator = COALESCE(public.graduate_program.coordinator,
                                       EXCLUDED.coordinator),
                email = COALESCE(public.graduate_program.email,
                                 EXCLUDED.email),
                "start" = COALESCE(public.graduate_program."start",
                                   EXCLUDED."start"),
                phone = COALESCE(public.graduate_program.phone,
                                 EXCLUDED.phone),
                periodicity = COALESCE(public.graduate_program.periodicity,
                                       EXCLUDED.periodicity);
        """)
        session.execute(query, valid_programs)
        session.commit()

    return Stats(
        found=len(df),
        succeeded=len(valid_programs),
        failed=failed_count,
    )
