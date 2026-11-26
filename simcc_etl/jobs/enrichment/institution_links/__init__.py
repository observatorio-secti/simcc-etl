from pathlib import Path

from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_lattes_id
from simcc_etl.core.types import Stats
from simcc_etl.jobs.enrichment.institution_links.cep import (
    CepLookup,
    load_identity_territories,
)
from simcc_etl.jobs.enrichment.institution_links.csv_loader import (
    DEFAULT_RESEARCHERS_DIR,
    INSTITUTION_PARSERS,
    InstitutionParser,
    _collect_csv_files,
    register_institution_parser,
)
from simcc_etl.jobs.enrichment.institution_links.stages import (
    EnrichmentContext,
    _load_city_ids,
    _load_institutions,
    _stage_address_enrichment,
    _stage_institution_headquarters,
    _stage_official_csvs,
    _stage_rpe_workload,
)

logger = get_logger('simcc_etl.jobs.enrichment.institution_links')

DATA_DIR = Path(__file__).resolve().parents[3] / 'data'
DEFAULT_CEP_RANGES_PATH = DATA_DIR / 'cep_ranges.csv'
DEFAULT_TERRITORIES_PATH = DATA_DIR / 'identity_territories.csv'

__all__ = [
    'DATA_DIR',
    'DEFAULT_CEP_RANGES_PATH',
    'DEFAULT_RESEARCHERS_DIR',
    'DEFAULT_TERRITORIES_PATH',
    'INSTITUTION_PARSERS',
    'CepLookup',
    'EnrichmentContext',
    'InstitutionParser',
    'load_identity_territories',
    'register_institution_parser',
    'run',
]


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
    researchers_dir: Path = DEFAULT_RESEARCHERS_DIR,
) -> Stats:
    """Enriquece researcher_institution em camadas."""
    if settings is None:
        settings = Settings()

    cep_lookup = CepLookup(DEFAULT_CEP_RANGES_PATH)
    territories = load_identity_territories(DEFAULT_TERRITORIES_PATH)
    csv_files = _collect_csv_files(
        researchers_dir,
        extra_dir=settings.seed_researchers_dir,
    )
    institution_by_acronym, institution_by_name = _load_institutions(session)
    city_ids = _load_city_ids(session)

    allowed_lattes = (
        {clean_lattes_id(lid) for lid in lattes_ids if clean_lattes_id(lid)}
        if lattes_ids
        else None
    )

    ctx = EnrichmentContext(
        cep_lookup=cep_lookup,
        territories=territories,
        city_ids=city_ids,
        institution_by_acronym=institution_by_acronym,
        institution_by_name=institution_by_name,
        allowed_lattes=allowed_lattes,
    )

    csv_found, csv_succeeded, csv_failed = _stage_official_csvs(
        session, ctx, csv_files
    )
    addr_found, addr_succeeded, addr_failed = _stage_address_enrichment(
        session, ctx
    )
    hq_updated = _stage_institution_headquarters(session, ctx)
    rpe_found, rpe_succeeded, rpe_failed = _stage_rpe_workload(session, ctx)
    session.commit()

    total_found = csv_found + addr_found + rpe_found
    total_succeeded = (
        csv_succeeded + addr_succeeded + hq_updated + rpe_succeeded
    )
    total_failed = csv_failed + addr_failed + rpe_failed

    logger.info(
        f'Enriquecimento de researcher_institution concluído: '
        f'{csv_succeeded} via CSV, {addr_succeeded} via researcher_address, '
        f'{hq_updated} via sede, {rpe_succeeded} workload via rpe '
        f'({total_failed} inválidos/ignorados)'
    )
    return Stats(
        found=total_found, succeeded=total_succeeded, failed=total_failed
    )
