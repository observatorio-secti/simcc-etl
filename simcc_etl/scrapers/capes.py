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
import json
import time
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients import sucupira, sucupira_legado
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_code, normalize_text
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
PROGRAM_INSTITUTIONS_SOURCE = 'capes_program_institutions'
RESEARCHERS_SOURCE = 'capes_researchers'
RESEARCH_LINES_SOURCE = 'capes_research_lines'

PROGRAMS_FILE = 'programs.csv'
PROGRAM_INSTITUTIONS_FILE = 'program_institutions.json'
RESEARCHERS_FILE = 'program_researchers.csv'
RESEARCH_LINES_FILE = 'program_research_lines.csv'

ASSOCIATIVE_DETAIL_DELAY_S = 0.2

RESEARCHERS_HEADER = ('nome', 'id do programa', 'categoria', 'sigla ies')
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
    acronym: str = ''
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


def _load_associative_institutions(
    cfg: Settings,
) -> dict[str, list[dict[str, Any]]]:
    inst_file = resolve_raw_file(
        cfg, PROGRAM_INSTITUTIONS_SOURCE, PROGRAM_INSTITUTIONS_FILE
    )
    if not inst_file.exists():
        return {}
    try:
        payload = json.loads(inst_file.read_text(encoding='utf-8'))
    except Exception:
        return {}
    return {
        clean_code(code): entry.get('institutions') or []
        for code, entry in payload.items()
        if isinstance(entry, dict)
    }


def partner_targets(
    programs: list[dict],
    acronyms: set[str],
    associative_institutions: dict[str, list[dict[str, Any]]] | None = None,
) -> list[PartnerIes]:
    """Agrupa por IES os programas em funcionamento das parceiras.

    Em programas em rede, o Sucupira legado lista apenas os docentes de cada
    IES individualmente; por isso o código do programa é incluído em todas as
    suas instituições associadas que possuam ``ies_code``.
    """
    by_ies: dict[str, PartnerIes] = {}
    assoc_map = associative_institutions or {}
    for row in programs:
        if row.get('Situação Programa') != 'EM FUNCIONAMENTO':
            continue
        code = (row.get('Código Programa') or '').strip()
        ies_id = (row.get('Código da IES') or '').strip()
        if not ies_id or not code:
            continue

        insts = assoc_map.get(clean_code(code), [])
        is_partner = normalize_text(row.get('Sigla IES')) in acronyms or any(
            normalize_text(inst.get('acronym')) in acronyms for inst in insts
        )
        if not is_partner:
            continue

        if insts:
            for inst in insts:
                assoc_ies_id = (inst.get('ies_code') or '').strip()
                assoc_name = (inst.get('name') or '').strip()
                if not assoc_ies_id or not assoc_name:
                    continue
                ies = by_ies.setdefault(
                    assoc_ies_id,
                    PartnerIes(
                        ies_id=assoc_ies_id,
                        name=assoc_name,
                        acronym=(inst.get('acronym') or '').strip(),
                    ),
                )
                if code not in ies.program_codes:
                    ies.program_codes.append(code)
        else:
            ies = by_ies.setdefault(
                ies_id,
                PartnerIes(
                    ies_id=ies_id,
                    name=row.get('Nome IES', ''),
                    acronym=(row.get('Sigla IES') or '').strip(),
                ),
            )
            if code not in ies.program_codes:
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
    assoc_map = _load_associative_institutions(cfg)
    return partner_targets(programs, _partner_acronyms(session), assoc_map)


def run_program_institutions(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Coleta instituições associadas dos programas em forma associativa."""
    cfg = settings or Settings()
    programs_csv = resolve_raw_file(cfg, PROGRAMS_SOURCE, PROGRAMS_FILE)
    if not programs_csv.exists():
        logger.warning(
            'CSV de programas não encontrado; rode scrape_capes_programs.',
            path=str(programs_csv),
        )
        return Stats(found=0, succeeded=0, failed=0)

    _, rows = sucupira.parse_programs_csv(programs_csv.read_bytes())
    associative_codes = [
        (r.get('Código Programa') or '').strip()
        for r in rows
        if r.get('Situação Programa') == 'EM FUNCIONAMENTO'
        and (r.get('Programa em Forma Associativa') or '').strip().lower()
        == 'sim'
        and (r.get('Código Programa') or '').strip()
    ]
    if not associative_codes:
        return Stats(found=0, succeeded=0, failed=0)

    results: dict[str, dict[str, Any]] = {}
    failed = 0
    client = sucupira.create_session_client()
    try:
        for code in associative_codes:
            try:
                prog_id = sucupira.find_program_id(code, client=client)
                if prog_id is None:
                    failed += 1
                    continue
                detail = sucupira.fetch_program_detail(prog_id, client=client)
                institutions = sucupira.extract_program_institutions(detail)
                results[clean_code(code)] = {
                    'code': code,
                    'id_programa': prog_id,
                    'institutions': institutions,
                }
            except Exception as exc:
                logger.warning(
                    'Falha ao coletar instituições associadas do programa',
                    code=code,
                    error=str(exc),
                )
                failed += 1
            if ASSOCIATIVE_DETAIL_DELAY_S:
                time.sleep(ASSOCIATIVE_DETAIL_DELAY_S)
    finally:
        client.close()

    if results:
        RawSnapshotWriter(
            cfg.raw_dir, PROGRAM_INSTITUTIONS_SOURCE
        ).write(
            {
                PROGRAM_INSTITUTIONS_FILE: json.dumps(
                    results, ensure_ascii=False, indent=2
                )
            },
            record_count=len(results),
            metadata={'source_url': sucupira.ONLINE_PPG_URL},
        )
    return Stats(
        found=len(associative_codes),
        succeeded=len(results),
        failed=failed,
    )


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
                (
                    d.get('Docente', ''),
                    code,
                    d.get('Categoria', ''),
                    ies.acronym,
                )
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
