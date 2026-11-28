"""Scrapers da CAPES: programas, docentes e linhas de pesquisa.

Cada coleta grava seu próprio snapshot bruto em ``storage/raw/<fonte>/``:

- ``capes_programs``: CSV de todos os programas (novo Sucupira);
- ``capes_researchers``: docentes dos programas das instituições parceiras;
- ``capes_research_lines``: linhas de pesquisa dos programas das parceiras.

As duas últimas usam o snapshot mais recente de ``capes_programs`` para
saber quais IES e programas consultar no Sucupira legado.
"""

import csv
import io
from dataclasses import dataclass, field

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients import sucupira, sucupira_legado
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import normalize_text
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import RawSnapshotWriter, resolve_raw_file

logger = get_logger('simcc_etl.scrapers.capes')

# Ano da coleta CAPES consultado no Sucupira legado (docentes e linhas).
CAPES_COLLECTION_YEAR = 2025

# Siglas (coluna "Sigla IES" do Sucupira) sempre coletadas, mesmo que a
# instituição não exista no banco em uso (ex.: só cadastrada em produção).
# O import continua filtrando pelas instituições do banco.
EXTRA_PARTNER_ACRONYMS = ('SENAI CIMATEC',)

PROGRAMS_SOURCE = 'capes_programs'
RESEARCHERS_SOURCE = 'capes_researchers'
RESEARCH_LINES_SOURCE = 'capes_research_lines'

PROGRAMS_FILE = 'programs.csv'
RESEARCHERS_FILE = 'program_researchers.csv'
RESEARCH_LINES_FILE = 'program_research_lines.csv'

RESEARCHERS_HEADER = ('nome', 'id do programa', 'categoria')
# Colunas da consulta de linhas do Sucupira -> colunas do CSV gravado.
RESEARCH_LINES_COLUMNS = {
    'Código do Programa': 'Código do Programa',
    'Programa': 'Programa',
    'Nome': 'Nome',
    'Área de Concentração': 'Área de Concentração',
    'Data de Ínicio': 'Data de Início',
    'Data de Fim': 'Data de Fim',
}


@dataclass
class PartnerIes:
    """IES parceira com os programas em funcionamento no Sucupira."""

    ies_id: str
    name: str
    program_codes: list[str] = field(default_factory=list)


def _to_csv(header: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue()


def _partner_acronyms(session: Session) -> set[str]:
    rows = session.execute(
        text(
            'SELECT acronym FROM public.institution '
            "WHERE acronym IS NOT NULL AND TRIM(acronym) <> ''"
        )
    ).scalars()
    return {
        normalize_text(acronym) for acronym in (*rows, *EXTRA_PARTNER_ACRONYMS)
    }


def partner_targets(
    programs: list[dict], acronyms: set[str]
) -> list[PartnerIes]:
    """Agrupa por IES os programas em funcionamento das parceiras."""
    by_ies: dict[str, PartnerIes] = {}
    for row in programs:
        if normalize_text(row.get('Sigla IES')) not in acronyms:
            continue
        if row.get('Situação Programa') != 'EM FUNCIONAMENTO':
            continue
        ies_id = (row.get('Código da IES') or '').strip()
        code = (row.get('Código Programa') or '').strip()
        if not ies_id or not code:
            continue
        ies = by_ies.setdefault(
            ies_id, PartnerIes(ies_id=ies_id, name=row.get('Nome IES', ''))
        )
        ies.program_codes.append(code)
    return sorted(by_ies.values(), key=lambda ies: ies.name)


def _load_partner_targets(session: Session, cfg: Settings) -> list[PartnerIes]:
    programs_csv = resolve_raw_file(cfg, PROGRAMS_SOURCE, PROGRAMS_FILE)
    if not programs_csv.exists():
        logger.warning(
            'CSV de programas não encontrado; rode scrape_capes_programs.',
            path=str(programs_csv),
        )
        return []
    _, programs = sucupira.parse_programs_csv(programs_csv.read_bytes())
    return partner_targets(programs, _partner_acronyms(session))


def run_programs(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Baixa o CSV de todos os programas de pós-graduação do Sucupira."""
    cfg = settings or Settings()
    content = sucupira.download_programs_csv()
    export_date, rows = sucupira.parse_programs_csv(content)
    if not rows:
        logger.warning('CSV de programas veio vazio; snapshot não gravado.')
        return Stats(found=0, succeeded=0, failed=0)

    RawSnapshotWriter(cfg.raw_dir, PROGRAMS_SOURCE).write(
        {PROGRAMS_FILE: content},
        record_count=len(rows),
        metadata={
            'source_url': sucupira.PROGRAMS_CSV_URL,
            'export_date': export_date,
        },
    )
    logger.info('Snapshot de programas CAPES gravado', record_count=len(rows))
    return Stats(found=len(rows), succeeded=len(rows), failed=0)


def run_researchers(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Coleta os docentes dos programas das instituições parceiras."""
    cfg = settings or Settings()
    targets = _load_partner_targets(session, cfg)
    year = CAPES_COLLECTION_YEAR

    rows: list[tuple[str, ...]] = []
    found = sum(len(ies.program_codes) for ies in targets)
    failed = 0
    collected = 0
    for ies in targets:
        try:
            by_program = sucupira_legado.fetch_docentes(
                ies.ies_id, ies.name, ies.program_codes, year
            )
        except Exception as exc:
            logger.error(
                'Falha ao coletar docentes da IES',
                ies_id=ies.ies_id,
                ies=ies.name,
                error=str(exc),
            )
            failed += len(ies.program_codes)
            continue
        failed += len(ies.program_codes) - len(by_program)
        collected += len(by_program)
        for code, docentes in by_program.items():
            rows.extend(
                (d.get('Docente', ''), code, d.get('Categoria', ''))
                for d in docentes
            )

    if not rows:
        logger.warning('Nenhum docente coletado; snapshot não gravado.')
        return Stats(found=found, succeeded=0, failed=failed)

    RawSnapshotWriter(cfg.raw_dir, RESEARCHERS_SOURCE).write(
        {RESEARCHERS_FILE: _to_csv(RESEARCHERS_HEADER, rows)},
        record_count=len(rows),
        metadata={
            'source_url': (
                f'{sucupira_legado.BASE_URL}{sucupira_legado.CONSULTAS_PATH}'
                f'/{sucupira_legado.DOCENTES_PAGE}'
            ),
            'collection_year': year,
        },
    )
    logger.info(
        'Snapshot de docentes CAPES gravado',
        programs=collected,
        record_count=len(rows),
    )
    return Stats(found=found, succeeded=collected, failed=failed)


def run_research_lines(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Coleta as linhas de pesquisa dos programas das parceiras."""
    cfg = settings or Settings()
    targets = _load_partner_targets(session, cfg)
    year = CAPES_COLLECTION_YEAR

    rows: list[tuple[str, ...]] = []
    failed = 0
    for ies in targets:
        try:
            lines = sucupira_legado.fetch_research_lines(
                ies.ies_id, ies.name, year
            )
        except Exception as exc:
            logger.error(
                'Falha ao coletar linhas de pesquisa da IES',
                ies_id=ies.ies_id,
                ies=ies.name,
                error=str(exc),
            )
            failed += 1
            continue
        rows.extend(
            tuple(line.get(col, '') for col in RESEARCH_LINES_COLUMNS)
            for line in lines
        )

    if not rows:
        logger.warning('Nenhuma linha coletada; snapshot não gravado.')
        return Stats(found=len(targets), succeeded=0, failed=failed)

    header = tuple(RESEARCH_LINES_COLUMNS.values())
    RawSnapshotWriter(cfg.raw_dir, RESEARCH_LINES_SOURCE).write(
        {RESEARCH_LINES_FILE: _to_csv(header, rows)},
        record_count=len(rows),
        metadata={
            'source_url': (
                f'{sucupira_legado.BASE_URL}{sucupira_legado.CONSULTAS_PATH}'
                f'/{sucupira_legado.RESEARCH_LINES_PAGE}'
            ),
            'collection_year': year,
        },
    )
    logger.info('Snapshot de linhas CAPES gravado', record_count=len(rows))
    return Stats(
        found=len(targets), succeeded=len(targets) - failed, failed=failed
    )
