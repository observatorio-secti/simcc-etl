import csv
from collections.abc import Callable
from pathlib import Path
from typing import Any

from simcc_etl.core.text import normalize_text

DATA_DIR = Path(__file__).resolve().parents[3] / 'data'
DEFAULT_RESEARCHERS_DIR = DATA_DIR / 'researchers'

COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    'lattes_id': ('lattes_id', 'id_lattes', 'idlattes', 'lattes'),
    'workload': (
        'ch semanal',
        'carga horaria',
        'carga_horaria',
        'jornada trabalho',
        'work_regime',
        'workload',
        'regime',
    ),
    'cep': ('cep', 'zip_code', 'zipcode', 'codigo_postal'),
    'city': ('city', 'cidade', 'municipio', 'campus_city'),
    'identity_territory': (
        'identity_territory',
        'territorio_identidade',
        'territorio de identidade',
        'territorio',
    ),
}

InstitutionParser = Callable[[dict[str, Any]], dict[str, Any]]
INSTITUTION_PARSERS: dict[str, InstitutionParser] = {}


def register_institution_parser(
    acronym: str, parser: InstitutionParser
) -> None:
    """Registra um parser customizado para uma instituição (por sigla)."""
    INSTITUTION_PARSERS[acronym.strip().upper()] = parser


def _detect_delimiter(sample_line: str) -> str:
    return ';' if sample_line.count(';') > sample_line.count(',') else ','


def _read_csv_rows(csv_path: Path) -> list[dict[str, str]]:
    last_error: UnicodeDecodeError | None = None
    for encoding in ('utf-8-sig', 'utf-8', 'latin-1'):
        try:
            with csv_path.open(encoding=encoding, newline='') as f:
                first_line = f.readline()
                if not first_line:
                    return []
                delimiter = _detect_delimiter(first_line)
                f.seek(0)
                return list(csv.DictReader(f, delimiter=delimiter))
        except UnicodeDecodeError as exc:
            last_error = exc
    raise RuntimeError(
        f'Não foi possível decodificar {csv_path}: {last_error}'
    )


def _canonicalize_row(raw_row: dict[str, Any], acronym: str) -> dict[str, Any]:
    normalized = {normalize_text(k): v for k, v in raw_row.items() if k}
    canonical: dict[str, Any] = {}
    for field, aliases in COLUMN_ALIASES.items():
        for alias in aliases:
            if alias in normalized:
                canonical[field] = normalized[alias]
                break

    parser = INSTITUTION_PARSERS.get(acronym)
    if parser is not None:
        canonical = parser(canonical)
    return canonical


def _collect_csv_files(
    researchers_dir: Path, extra_dir: Path | None = None
) -> list[Path]:
    csv_by_name: dict[str, Path] = {}
    if researchers_dir.exists():
        for path in sorted(researchers_dir.glob('*.csv')):
            csv_by_name[path.name] = path
    if extra_dir and extra_dir.exists():
        for path in sorted(extra_dir.glob('*.csv')):
            csv_by_name[path.name] = path

    if not csv_by_name:
        raise FileNotFoundError(
            f'Nenhum CSV de pesquisadores encontrado em {researchers_dir}'
        )
    return [csv_by_name[name] for name in sorted(csv_by_name)]
