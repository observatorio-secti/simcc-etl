import io
from dataclasses import dataclass
from pathlib import Path

import httpx
import polars as pl

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_lattes_id

logger = get_logger('simcc_etl.clients.admin_api')

TIMEOUT = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)


@dataclass(frozen=True, slots=True)
class ResearcherTarget:
    """Alvo de coleta retornado pelo simcc-admin."""

    lattes_id: str
    refresh_interval_days: int = 1


class AdminApiClient:
    """Cliente HTTP para exportação Parquet do simcc-admin."""

    def __init__(
        self,
        settings: Settings | None = None,
        http: httpx.Client | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self._http = http
        self._headers = {'X-Service-Token': self.settings.ADMIN_SERVICE_TOKEN}

    def _get_bytes(self, url: str) -> bytes:
        if self._http is not None:
            resp = self._http.get(url, headers=self._headers)
            resp.raise_for_status()
            return resp.content

        transport = httpx.HTTPTransport(retries=3)
        with httpx.Client(transport=transport, timeout=TIMEOUT) as client:
            resp = client.get(url, headers=self._headers)
            resp.raise_for_status()
            return resp.content

    def fetch_researchers(self) -> list[ResearcherTarget]:
        """Obtém pesquisadores ativos e intervalos de atualização."""
        base_url = self.settings.ADMIN_API_URL.rstrip('/')
        url = f'{base_url}/academic/researchers/export/parquet'

        try:
            content = self._get_bytes(url)
        except Exception as e:
            logger.error(
                f'Falha ao consultar pesquisadores no simcc-admin: {e}'
            )
            raise RuntimeError(
                f'Erro ao obter pesquisadores do simcc-admin: {e}'
            ) from e

        df = pl.read_parquet(io.BytesIO(content))
        if 'lattes_id' not in df.columns:
            raise ValueError(
                "Coluna 'lattes_id' ausente no Parquet "
                'retornado pelo simcc-admin.'
            )

        has_refresh = 'refresh_interval_days' in df.columns
        targets: dict[str, int] = {}
        for row in df.iter_rows(named=True):
            lid = clean_lattes_id(row.get('lattes_id'))
            if not lid:
                continue
            raw_interval = row.get('refresh_interval_days')
            interval = (
                int(raw_interval)
                if has_refresh and raw_interval is not None
                else 1
            )
            interval = max(interval, 1)

            if lid in targets:
                targets[lid] = min(targets[lid], interval)
            else:
                targets[lid] = interval

        if not targets:
            logger.error(
                'Nenhum pesquisador com Lattes ID válido retornado '
                'pelo simcc-admin.'
            )
            raise RuntimeError(
                'A lista de pesquisadores retornada pelo simcc-admin '
                'está vazia.'
            )

        return [
            ResearcherTarget(lattes_id=lid, refresh_interval_days=interval)
            for lid, interval in targets.items()
        ]

    def fetch_metadata_parquets(
        self, dest_dir: Path | None = None
    ) -> dict[str, Path]:
        """Baixa os 4 arquivos Parquet de metadados do simcc-admin."""
        target_dir = dest_dir or self.settings.metadata_dir
        target_dir.mkdir(parents=True, exist_ok=True)

        base = f'{self.settings.ADMIN_API_URL.rstrip("/")}/academic'
        endpoints = {
            'institutions': f'{base}/institutions/export/parquet',
            'collections': f'{base}/collections/export/parquet',
            'researcher_institutions': (
                f'{base}/researchers/institutions/export/parquet'
            ),
            'researcher_collections': (
                f'{base}/researchers/collections/export/parquet'
            ),
        }

        saved_paths: dict[str, Path] = {}
        try:
            for name, url in endpoints.items():
                logger.info(
                    f'Baixando metadados de {name} do simcc-admin: {url}'
                )
                content = self._get_bytes(url)
                dest_file = target_dir / f'{name}.parquet'
                dest_file.write_bytes(content)
                saved_paths[name] = dest_file
        except Exception as e:
            logger.error(f'Falha ao obter metadados do simcc-admin: {e}')
            raise RuntimeError(
                f'Erro ao obter metadados do simcc-admin: {e}'
            ) from e

        return saved_paths
