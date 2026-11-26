import json
from datetime import datetime, timezone
from pathlib import Path
from types import TracebackType
from typing import Any, Literal

import httpx

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings

logger = get_logger('simcc_etl.clients.openalex')

WORK_URL = 'https://api.openalex.org/works/https://doi.org/'
AUTHOR_URL = 'https://api.openalex.org/authors/orcid:'
DEFAULT_MAIL = 'suporte@simcc.org'
OPENALEX_TIMEOUT = 15.0


def get_or_fetch_payload(
    client: httpx.Client,
    url: str,
    cache_file: Path,
    not_found_file: Path | None = None,
) -> dict[str, Any] | None:
    """Lê cache local ou consulta OpenAlex, registrando 404s."""
    if cache_file.is_file():
        try:
            with open(cache_file, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f'Failed to read local cache {cache_file}: {e}')

    try:
        resp = client.get(url)
        if resp.status_code == 200:
            payload = resp.json()
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump(payload, f)
            if not_found_file and not_found_file.is_file():
                try:
                    not_found_file.unlink()
                except OSError:
                    pass
            return payload
        if resp.status_code == 404 and not_found_file:
            try:
                not_found_file.parent.mkdir(parents=True, exist_ok=True)
                with open(not_found_file, 'w', encoding='utf-8') as f:
                    json.dump(
                        {
                            'status_code': 404,
                            'attempted_at': (
                                datetime.now(timezone.utc).isoformat()
                            ),
                        },
                        f,
                    )
            except Exception as e:
                logger.warning(
                    f'Failed to write not_found cache {not_found_file}: {e}'
                )
    except Exception as e:
        logger.warning(f'Failed OpenAlex fetch for {url}: {e}')

    return None


class OpenAlexClient:
    """Cliente HTTP para OpenAlex com cache local e rastreamento de 404."""

    def __init__(
        self,
        settings: Settings | None = None,
        storage_dir: Path | None = None,
        http: httpx.Client | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.base_storage = storage_dir or (
            self.settings.STORAGE_DIR / 'openalex'
        )
        self.article_dir = self.base_storage / 'article'
        self.researcher_dir = self.base_storage / 'researcher'
        self.article_not_found_dir = (
            self.base_storage / 'not_found' / 'article'
        )
        self.researcher_not_found_dir = (
            self.base_storage / 'not_found' / 'researcher'
        )
        for directory in (
            self.article_dir,
            self.researcher_dir,
            self.article_not_found_dir,
            self.researcher_not_found_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)

        headers = {'User-Agent': 'simcc-etl/1.0'}
        if self.settings.OPENALEX_API_KEY:
            headers['api-key'] = self.settings.OPENALEX_API_KEY

        self._owns_http = http is None
        self.http = http or httpx.Client(
            headers=headers, timeout=OPENALEX_TIMEOUT
        )

    def __enter__(self) -> 'OpenAlexClient':
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._owns_http:
            self.close()

    def close(self) -> None:
        self.http.close()

    def known_not_found_ids(
        self, kind: Literal['article', 'researcher']
    ) -> set[str]:
        not_found_path = (
            self.article_not_found_dir
            if kind == 'article'
            else self.researcher_not_found_dir
        )
        if not not_found_path.is_dir():
            return set()
        return {
            f.stem
            for f in not_found_path.iterdir()
            if f.is_file() and f.suffix == '.json'
        }

    def fetch_work(self, article_id: Any, doi: str) -> dict[str, Any] | None:
        cache_file = self.article_dir / f'{article_id}.json'
        not_found_file = self.article_not_found_dir / f'{article_id}.json'
        url = f'{WORK_URL}{doi}?mailto={DEFAULT_MAIL}'
        return get_or_fetch_payload(self.http, url, cache_file, not_found_file)

    def fetch_author(
        self, researcher_id: Any, orcid: str
    ) -> dict[str, Any] | None:
        cache_file = self.researcher_dir / f'{researcher_id}.json'
        not_found_file = (
            self.researcher_not_found_dir / f'{researcher_id}.json'
        )
        url = f'{AUTHOR_URL}{orcid}?mailto={DEFAULT_MAIL}'
        return get_or_fetch_payload(self.http, url, cache_file, not_found_file)
