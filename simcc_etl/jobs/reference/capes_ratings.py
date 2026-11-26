from pathlib import Path

import polars as pl
from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_code, normalize_text
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import read_latest_snapshot

logger = get_logger('simcc_etl.jobs.reference.capes_ratings')


def _resolve_capes_csv(settings: Settings, filename: str) -> Path:
    snapshot = read_latest_snapshot(settings.raw_dir, 'capes')
    if snapshot is not None:
        candidate = snapshot[0] / filename
        if candidate.exists():
            return candidate
    return settings.seed_dir / filename


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Atualiza notas CAPES dos programas de pós-graduação."""
    settings = settings or Settings()
    csv_file = _resolve_capes_csv(settings, 'rating_programs.csv')
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    df = pl.read_csv(csv_file)
    df = df.rename({col: normalize_text(col) for col in df.columns})

    valid_ratings = []
    for row in df.to_dicts():
        code = clean_code(row.get('code'))
        rating = str(row.get('rating', '')).strip() or 'Não informado'
        if code:
            valid_ratings.append({'code': code, 'rating': rating})

    if valid_ratings:
        query = text("""
            UPDATE public.graduate_program
            SET rating = :rating
            WHERE code = :code;
        """)
        session.execute(query, valid_ratings)
        session.commit()

    return Stats(
        found=len(df),
        succeeded=len(valid_ratings),
        failed=len(df) - len(valid_ratings),
    )
