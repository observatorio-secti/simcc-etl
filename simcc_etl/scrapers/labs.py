import json

from sqlalchemy.orm import Session

from simcc_etl.clients.labs import LabsClient
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import RawSnapshotWriter

logger = get_logger('simcc_etl.scrapers.labs')


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Coleta laboratórios da API externa/fallback e grava snapshot bruto."""
    cfg = settings or Settings()
    labs = LabsClient(settings=cfg).load_labs()
    if not labs:
        logger.info('Nenhum laboratório retornado pelo scraper labs.')
        return Stats(found=0, succeeded=0, failed=0)

    found = len(labs)
    writer = RawSnapshotWriter(cfg.raw_dir, 'labs')
    writer.write(
        {'labs.json': json.dumps(labs, ensure_ascii=False, indent=2)},
        record_count=found,
    )
    logger.info('Snapshot labs gravado com sucesso', record_count=found)
    return Stats(found=found, succeeded=found, failed=0)
