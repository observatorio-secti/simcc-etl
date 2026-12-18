from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_code
from simcc_etl.core.types import Stats
from simcc_etl.jobs.reference.capes_programs import (
    FILENAME,
    SOURCE,
    read_programs,
)
from simcc_etl.scrapers.base import resolve_raw_file_with_metadata

logger = get_logger('simcc_etl.jobs.reference.capes_ratings')


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Atualiza as notas CAPES a partir da coluna "Nota do Programa"."""
    settings = settings or Settings()
    csv_file, collected_at = resolve_raw_file_with_metadata(
        settings, SOURCE, FILENAME
    )
    if not csv_file.exists():
        logger.warning(f'Arquivo {csv_file} não encontrado. Pulando.')
        return Stats(found=0, succeeded=0, failed=0)

    rows = read_programs(csv_file)
    valid_ratings = []
    for row in rows:
        code = clean_code(row.get('Código Programa'))
        rating = (row.get('Nota do Programa') or '').strip() or 'Não informado'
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
        found=len(rows),
        succeeded=len(valid_ratings),
        failed=len(rows) - len(valid_ratings),
        reference_at=collected_at,
    )
