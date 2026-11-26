import asyncio
import json

from sqlalchemy.orm import Session

from simcc_etl.clients.oda import OdaClient
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import RawSnapshotWriter

logger = get_logger('simcc_etl.scrapers.oda')


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Coleta grupos e líderes da API ODA e grava snapshot bruto."""
    cfg = settings or Settings()
    if not cfg.ODA_API_URL:
        logger.warning('ODA_API_URL não configurada; pulando scraper ODA.')
        return Stats(found=0, succeeded=0, failed=0)

    client = OdaClient(settings=cfg)
    paired = asyncio.run(client.fetch_groups_and_leaders())
    found = len(paired)
    if found == 0:
        logger.info('Nenhum grupo retornado pela API ODA.')
        return Stats(found=0, succeeded=0, failed=0)

    payload = [
        {'group': group, 'leaders': leaders} for group, leaders in paired
    ]
    writer = RawSnapshotWriter(cfg.raw_dir, 'oda')
    writer.write(
        {'groups.json': json.dumps(payload, ensure_ascii=False, indent=2)},
        record_count=found,
    )
    logger.info('Snapshot ODA gravado com sucesso', record_count=found)
    return Stats(found=found, succeeded=found, failed=0)
