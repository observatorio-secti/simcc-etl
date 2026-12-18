import json
import re
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients.sucupira import parse_programs_csv
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_code, normalize_text
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import (
    resolve_raw_file,
    resolve_raw_file_with_metadata,
)

logger = get_logger('simcc_etl.jobs.reference.capes_programs')

SOURCE = 'capes_programs'
FILENAME = 'programs.csv'
INSTITUTIONS_SOURCE = 'capes_program_institutions'
INSTITUTIONS_FILENAME = 'program_institutions.json'


def get_institutions_mapping(session: Session) -> dict[str, str]:
    """Mapeia nomes e siglas normalizados das parceiras para o id."""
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


def get_acronyms_mapping(session: Session) -> dict[str, str]:
    """Mapeia a sigla normalizada de cada parceira para o id."""
    sql = text(
        'SELECT id::TEXT, acronym FROM public.institution '
        "WHERE acronym IS NOT NULL AND TRIM(acronym) <> ''"
    )
    rows = session.execute(sql).mappings().all()
    return {normalize_text(r['acronym']): str(r['id']) for r in rows}


def _value(row: dict[str, Any], column: str) -> str | None:
    value = (row.get(column) or '').strip()
    return value or None


def _modality(raw: str | None) -> str:
    return (
        'PROFISSIONAL'
        if 'PROFISSIONAL' in (raw or '').upper()
        else ('ACADÊMICO')
    )


def process_program_row(
    pg: dict[str, Any],
    acronyms_map: dict[str, str],
    institutions_map: dict[str, str],
) -> tuple[dict | None, str | None]:
    """Converte uma linha do CSV do Sucupira no registro do programa.

    A instituição é casada pela sigla e, na falta dela, pelo nome.
    Colunas que o CSV não traz ficam ``None`` e não sobrescrevem o banco.
    """
    if pg.get('Situação Programa') != 'EM FUNCIONAMENTO':
        return None, "Ignorado: Situação não é 'EM FUNCIONAMENTO'"

    institution_id = acronyms_map.get(
        normalize_text(pg.get('Sigla IES'))
    ) or institutions_map.get(normalize_text(pg.get('Nome IES')))
    if not institution_id:
        return None, (
            f'Ignorado: instituição não parceira ({pg.get("Sigla IES")})'
        )

    return {
        'code': _value(pg, 'Código Programa'),
        'name': _value(pg, 'Nome do programa'),
        'area': _value(pg, 'Área de Avaliação'),
        'modality': _modality(pg.get('Nome Modalidade')),
        'type': _value(pg, 'Grau acadêmico Atual do PPG'),
        'institution_id': institution_id,
        'state': _value(pg, 'UF do Programa'),
        'city': _value(pg, 'Município do Programa'),
        'visible': True,
        'site': _value(pg, 'URL do programa'),
        'email': _value(pg, 'E-mail do programa'),
    }, None


def _match_institution_id(
    acronym: str | None,
    name: str | None,
    acronyms_map: dict[str, str],
    institutions_map: dict[str, str],
) -> str | None:
    return acronyms_map.get(normalize_text(acronym)) or institutions_map.get(
        normalize_text(name)
    )


def _is_associative_flag(pg: dict[str, Any]) -> bool:
    raw = pg.get('Programa em Forma Associativa') or ''
    return raw.strip().lower() == 'sim'


def build_program_and_institutions(
    pg: dict[str, Any],
    acronyms_map: dict[str, str],
    institutions_map: dict[str, str],
    scraped_institutions: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], str | None]:
    """Monta os dados do programa e sua rede de instituições."""
    if pg.get('Situação Programa') != 'EM FUNCIONAMENTO':
        return None, [], "Ignorado: Situação não é 'EM FUNCIONAMENTO'"

    hq_acronym = _value(pg, 'Sigla IES')
    hq_name = _value(pg, 'Nome IES')
    hq_code = _value(pg, 'Código da IES')
    hq_id = _match_institution_id(
        hq_acronym, hq_name, acronyms_map, institutions_map
    )

    raw_insts = list(scraped_institutions or [])
    if not raw_insts and hq_name:
        raw_insts = [
            {
                'ies_code': hq_code,
                'name': hq_name,
                'acronym': hq_acronym,
                'is_headquarters': True,
                'email': _value(pg, 'E-mail do programa'),
                'phone': None,
                'site': _value(pg, 'URL do programa'),
            }
        ]

    inst_records: list[dict[str, Any]] = []
    has_partner = hq_id is not None
    has_hq = False
    for inst in raw_insts:
        name = (inst.get('name') or '').strip()
        if not name:
            continue
        acronym = (inst.get('acronym') or '').strip() or None
        matched_id = _match_institution_id(
            acronym, name, acronyms_map, institutions_map
        )
        if matched_id is not None:
            has_partner = True
        is_hq = bool(inst.get('is_headquarters'))
        if is_hq:
            has_hq = True
            if hq_id is None and matched_id is not None:
                hq_id = matched_id
        inst_records.append({
            'institution_id': matched_id,
            'ies_code': (inst.get('ies_code') or '').strip() or None,
            'name': name,
            'acronym': acronym,
            'is_headquarters': is_hq,
            'email': (inst.get('email') or '').strip() or None,
            'phone': (inst.get('phone') or '').strip() or None,
            'site': (inst.get('site') or '').strip() or None,
        })

    if not has_hq and hq_name:
        inst_records.insert(
            0,
            {
                'institution_id': hq_id,
                'ies_code': hq_code,
                'name': hq_name,
                'acronym': hq_acronym,
                'is_headquarters': True,
                'email': _value(pg, 'E-mail do programa'),
                'phone': None,
                'site': _value(pg, 'URL do programa'),
            },
        )

    if not has_partner:
        return (
            None,
            [],
            f'Ignorado: instituição não parceira ({pg.get("Sigla IES")})',
        )

    is_assoc = _is_associative_flag(pg) or len(inst_records) > 1
    program_data = {
        'code': _value(pg, 'Código Programa'),
        'name': _value(pg, 'Nome do programa'),
        'area': _value(pg, 'Área de Avaliação'),
        'modality': _modality(pg.get('Nome Modalidade')),
        'type': _value(pg, 'Grau acadêmico Atual do PPG'),
        'institution_id': hq_id,
        'is_associative': is_assoc,
        'state': _value(pg, 'UF do Programa'),
        'city': _value(pg, 'Município do Programa'),
        'visible': True,
        'site': _value(pg, 'URL do programa'),
        'email': _value(pg, 'E-mail do programa'),
    }
    return program_data, inst_records, None


def read_programs(path: Path) -> list[dict[str, Any]]:
    """Lê as linhas do CSV de programas do Sucupira."""
    _, rows = parse_programs_csv(path.read_bytes())
    return rows


def read_scraped_institutions(path: Path) -> dict[str, list[dict[str, Any]]]:
    """Lê o snapshot JSON de instituições associadas, se existir."""
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except Exception:
        return {}
    return {
        clean_code(code): entry.get('institutions') or []
        for code, entry in payload.items()
        if isinstance(entry, dict)
    }


_UPDATABLE_COLUMNS = (
    'name',
    'area',
    'modality',
    'type',
    'institution_id',
    'state',
    'city',
    'site',
    'email',
)
UPSERT_SQL = text(
    """
    INSERT INTO public.graduate_program (
        code, name, area, modality, type, institution_id, is_associative,
        state, city, visible, site, email
    ) VALUES (
        :code, :name, :area, :modality, :type, :institution_id,
        :is_associative, :state, :city, :visible, :site, :email
    ) ON CONFLICT (code) DO UPDATE SET
    """
    + ',\n'.join(
        f'{col} = COALESCE(EXCLUDED.{col}, public.graduate_program.{col})'
        for col in _UPDATABLE_COLUMNS
    )
    + ',\nis_associative = EXCLUDED.is_associative'
    + ',\nvisible = EXCLUDED.visible;'
)

UPSERT_GP_INSTITUTION_SQL = text("""
    INSERT INTO public.graduate_program_institution (
        graduate_program_id,
        institution_id,
        ies_code,
        name,
        acronym,
        is_headquarters,
        email,
        phone,
        site
    ) VALUES (
        CAST(:graduate_program_id AS uuid),
        CAST(:institution_id AS uuid),
        :ies_code,
        :name,
        :acronym,
        :is_headquarters,
        :email,
        :phone,
        :site
    )
    ON CONFLICT (graduate_program_id, name) DO UPDATE SET
        institution_id = EXCLUDED.institution_id,
        ies_code = COALESCE(
            EXCLUDED.ies_code,
            public.graduate_program_institution.ies_code
        ),
        acronym = COALESCE(
            EXCLUDED.acronym,
            public.graduate_program_institution.acronym
        ),
        is_headquarters = EXCLUDED.is_headquarters,
        email = COALESCE(
            EXCLUDED.email,
            public.graduate_program_institution.email
        ),
        phone = COALESCE(
            EXCLUDED.phone,
            public.graduate_program_institution.phone
        ),
        site = COALESCE(
            EXCLUDED.site,
            public.graduate_program_institution.site
        );
""")


def _sync_program_institutions(
    session: Session,
    inst_by_code: dict[str, list[dict[str, Any]]],
) -> None:
    if not inst_by_code:
        return
    prog_rows = (
        session.execute(
            text(
                'SELECT graduate_program_id::TEXT AS id, code '
                'FROM public.graduate_program '
                'WHERE code = ANY(:codes)'
            ),
            {'codes': list(inst_by_code.keys())},
        )
        .mappings()
        .all()
    )
    code_to_id = {clean_code(r['code']): str(r['id']) for r in prog_rows}

    records: list[dict[str, Any]] = []
    for code, items in inst_by_code.items():
        pg_id = code_to_id.get(clean_code(code))
        if not pg_id:
            continue
        names = [item['name'] for item in items]
        if names:
            session.execute(
                text(
                    'DELETE FROM public.graduate_program_institution '
                    'WHERE graduate_program_id = CAST(:pg_id AS uuid) '
                    'AND NOT (name = ANY(:names))'
                ),
                {'pg_id': pg_id, 'names': names},
            )
        for item in items:
            records.append({'graduate_program_id': pg_id, **item})

    if records:
        session.execute(UPSERT_GP_INSTITUTION_SQL, records)


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Importa e atualiza programas de pós-graduação das parceiras.

    Valores vindos do Sucupira substituem os do banco; colunas que o CSV não
    traz (coordenador, telefone...) são preservadas.
    """
    settings = settings or Settings()
    csv_file, collected_at = resolve_raw_file_with_metadata(
        settings, SOURCE, FILENAME
    )
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    rows = read_programs(csv_file)
    scraped_file = resolve_raw_file(
        settings, INSTITUTIONS_SOURCE, INSTITUTIONS_FILENAME
    )
    scraped_map = read_scraped_institutions(scraped_file)
    acronyms_map = get_acronyms_mapping(session)
    institutions_map = get_institutions_mapping(session)

    valid_programs: list[dict[str, Any]] = []
    inst_by_code: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        code = clean_code(row.get('Código Programa'))
        data, insts, _ = build_program_and_institutions(
            row, acronyms_map, institutions_map, scraped_map.get(code)
        )
        if data and data['code'] and data['name'] and data['area']:
            valid_programs.append(data)
            if insts:
                inst_by_code[clean_code(data['code'])] = insts

    if valid_programs:
        session.execute(
            text(
                'CREATE UNIQUE INDEX IF NOT EXISTS uq_graduate_program_code '
                'ON public.graduate_program (code);'
            )
        )
        session.execute(UPSERT_SQL, valid_programs)
        _sync_program_institutions(session, inst_by_code)
        session.commit()

    return Stats(
        found=len(rows),
        succeeded=len(valid_programs),
        failed=len(rows) - len(valid_programs),
        reference_at=collected_at,
    )
