import re
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients.sucupira import parse_programs_csv
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import normalize_text
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import resolve_raw_file

logger = get_logger('simcc_etl.jobs.reference.capes_programs')

SOURCE = 'capes_programs'
FILENAME = 'programs.csv'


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


def read_programs(path: Path) -> list[dict[str, Any]]:
    """Lê as linhas do CSV de programas do Sucupira."""
    _, rows = parse_programs_csv(path.read_bytes())
    return rows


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
        code, name, area, modality, type, institution_id, state, city,
        visible, site, email
    ) VALUES (
        :code, :name, :area, :modality, :type, :institution_id, :state,
        :city, :visible, :site, :email
    ) ON CONFLICT (code) DO UPDATE SET
    """
    + ',\n'.join(
        f'{col} = COALESCE(EXCLUDED.{col}, public.graduate_program.{col})'
        for col in _UPDATABLE_COLUMNS
    )
    + ',\nvisible = EXCLUDED.visible;'
)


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
    csv_file = resolve_raw_file(settings, SOURCE, FILENAME)
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    rows = read_programs(csv_file)
    acronyms_map = get_acronyms_mapping(session)
    institutions_map = get_institutions_mapping(session)

    valid_programs = []
    for row in rows:
        data, _ = process_program_row(row, acronyms_map, institutions_map)
        if data and data['code'] and data['name'] and data['area']:
            valid_programs.append(data)

    if valid_programs:
        session.execute(
            text(
                'CREATE UNIQUE INDEX IF NOT EXISTS uq_graduate_program_code '
                'ON public.graduate_program (code);'
            )
        )
        session.execute(UPSERT_SQL, valid_programs)
        session.commit()

    return Stats(
        found=len(rows),
        succeeded=len(valid_programs),
        failed=len(rows) - len(valid_programs),
    )
