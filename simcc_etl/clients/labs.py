import json
from pathlib import Path
from typing import Any

import httpx

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings

logger = get_logger('simcc_etl.clients.labs')

TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=10.0)


def fetch_labs(
    url: str, client: httpx.Client | None = None
) -> list[dict[str, Any]]:
    """Busca a lista de laboratórios em JSON na API externa."""
    if client is not None:
        resp = client.get(url)
        resp.raise_for_status()
        data = resp.json()
    else:
        with httpx.Client(timeout=TIMEOUT) as c:
            resp = c.get(url)
            resp.raise_for_status()
            data = resp.json()

    if not isinstance(data, list):
        raise ValueError(
            'Resposta inválida da API de laboratórios: esperado lista JSON.'
        )
    return data


def load_labs_from_file(seed_path: Path) -> list[dict[str, Any]]:
    """Lê a lista de laboratórios de um arquivo JSON local."""
    data = json.loads(seed_path.read_text(encoding='utf-8'))
    if not isinstance(data, list):
        raise ValueError(
            f'Arquivo inválido em {seed_path}: esperado lista JSON.'
        )
    return data


class LabsClient:
    """Cliente HTTP para coleta de laboratórios com fallback local."""

    def __init__(
        self,
        settings: Settings | None = None,
        http: httpx.Client | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self._http = http

    def load_labs(self) -> list[dict[str, Any]] | None:
        """Busca laboratórios na API e faz fallback para seed/labs.json."""
        seed_path = self.settings.seed_dir / 'labs.json'

        if self.settings.LABS_API_URL:
            try:
                return fetch_labs(self.settings.LABS_API_URL, self._http)
            except httpx.HTTPError as exc:
                if not seed_path.exists():
                    raise
                logger.warning(
                    'Falha ao consultar LABS_API_URL; usando fallback local.',
                    error=str(exc),
                    seed_path=str(seed_path),
                )
                return load_labs_from_file(seed_path)

        if seed_path.exists():
            logger.info(
                'LABS_API_URL não configurada; carregando arquivo local.',
                seed_path=str(seed_path),
            )
            return load_labs_from_file(seed_path)

        logger.warning(
            'LABS_API_URL não configurada e arquivo local ausente. '
            'Pulando rotina.',
            seed_path=str(seed_path),
        )
        return None
