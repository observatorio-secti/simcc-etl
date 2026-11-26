import csv
from bisect import bisect_right
from pathlib import Path
from typing import Any

from simcc_etl.core.text import clean_cep, normalize_name_match

DATA_DIR = Path(__file__).resolve().parents[3] / 'data'
DEFAULT_CEP_RANGES_PATH = DATA_DIR / 'cep_ranges.csv'
DEFAULT_TERRITORIES_PATH = DATA_DIR / 'identity_territories.csv'

CITY_ALIASES: dict[str, str] = {
    'SANTOAMARODAPURIFICACAO': 'SANTOAMARO',
}


def _normalize_city_key(city_name: str | None) -> str:
    key = normalize_name_match(city_name)
    return CITY_ALIASES.get(key, key)


class CepLookup:
    """Índice em memória para resolver CEP em município via busca binária."""

    def __init__(self, path: Path = DEFAULT_CEP_RANGES_PATH) -> None:
        if not path.exists():
            raise FileNotFoundError(
                f'Arquivo obrigatório de faixas de CEP não encontrado: {path}'
            )

        ranges: list[tuple[int, int, str, str]] = []
        with path.open(encoding='utf-8-sig', newline='') as f:
            for row in csv.DictReader(f):
                city = (row.get('city') or '').strip()
                uf = (row.get('uf') or '').strip()
                cep_start = (row.get('cep_start') or '').strip()
                cep_end = (row.get('cep_end') or '').strip()
                if city and cep_start.isdigit() and cep_end.isdigit():
                    ranges.append((int(cep_start), int(cep_end), uf, city))

        ranges.sort(key=lambda item: (item[0], item[1]))
        self._ranges = ranges
        self._starts = [item[0] for item in ranges]

    def resolve(self, cep: Any) -> str | None:
        """Retorna o nome do município para o CEP informado, ou None."""
        cleaned = clean_cep(cep)
        if not cleaned or not self._ranges:
            return None

        cep_int = int(cleaned)
        idx = bisect_right(self._starts, cep_int) - 1
        while idx >= 0:
            start, end, _, city = self._ranges[idx]
            if start <= cep_int <= end:
                return city
            idx -= 1
        return None


def load_identity_territories(
    path: Path = DEFAULT_TERRITORIES_PATH,
) -> dict[str, str]:
    """Carrega mapa município normalizado -> território de identidade."""
    if not path.exists():
        raise FileNotFoundError(
            f'Arquivo obrigatório de territórios não encontrado: {path}'
        )

    mapping: dict[str, str] = {}
    with path.open(encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            city = normalize_name_match(row.get('city'))
            territory = (row.get('territory') or '').strip()
            if city and territory:
                mapping[city] = territory
    return mapping


def _resolve_location(
    canonical: dict[str, Any],
    cep_lookup: CepLookup,
    territories: dict[str, str],
    city_ids: dict[str, str],
) -> tuple[str | None, str | None]:
    raw_city = (canonical.get('city') or '').strip() or None
    cep_city = cep_lookup.resolve(canonical.get('cep'))

    city_key = _normalize_city_key(raw_city or cep_city)
    if (
        cep_city
        and city_key
        and city_key not in city_ids
        and city_key not in territories
    ):
        city_key = _normalize_city_key(cep_city)

    city_id = city_ids.get(city_key) if city_key else None
    raw_territory = (canonical.get('identity_territory') or '').strip() or None
    territory = raw_territory or (
        territories.get(city_key) if city_key else None
    )
    return city_id, territory
