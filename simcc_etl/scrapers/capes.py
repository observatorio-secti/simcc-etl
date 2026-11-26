import csv
from pathlib import Path

from sqlalchemy.orm import Session

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.scrapers.base import RawSnapshotWriter

logger = get_logger('simcc_etl.scrapers.capes')

CAPES_CSV_FILES = (
    'programs.csv',
    'rating_programs.csv',
    'program_researchers.csv',
    'program_research_lines.csv',
)


def _count_csv_rows(csv_path: Path) -> int:
    with csv_path.open(
        'r', encoding='utf-8', errors='replace', newline=''
    ) as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            raise ValueError(f'Arquivo CSV CAPES sem cabeçalho: {csv_path}')
        return sum(1 for _ in reader)


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    source_dir: Path | None = None,
    settings: Settings | None = None,
) -> Stats:
    """Valida e promove CSVs da CAPES para snapshot bruto em raw/capes/."""
    cfg = settings or Settings()
    origin_dir = source_dir or cfg.seed_dir

    valid_files: dict[str, Path] = {}
    total_rows = 0
    found = 0
    failed = 0

    for filename in CAPES_CSV_FILES:
        candidate = origin_dir / filename
        if not candidate.is_file():
            continue
        found += 1
        try:
            row_count = _count_csv_rows(candidate)
            valid_files[filename] = candidate
            total_rows += row_count
        except Exception as exc:
            logger.error(
                'Falha ao validar CSV da CAPES',
                file=str(candidate),
                error=str(exc),
            )
            failed += 1

    if not valid_files:
        logger.warning(
            'Nenhum arquivo CSV válido da CAPES encontrado.',
            origin_dir=str(origin_dir),
        )
        return Stats(found=found, succeeded=0, failed=failed)

    writer = RawSnapshotWriter(cfg.raw_dir, 'capes')
    writer.write(valid_files, record_count=total_rows)
    succeeded = len(valid_files)
    logger.info(
        'Snapshot CAPES gravado com sucesso',
        files=list(valid_files.keys()),
        record_count=total_rows,
    )
    return Stats(found=found, succeeded=succeeded, failed=failed)
