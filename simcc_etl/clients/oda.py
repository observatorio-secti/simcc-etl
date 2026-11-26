import asyncio
from typing import Any

import httpx

from simcc_etl.core.settings import Settings

PAGE_SIZE = 500
CONCURRENCY = 10
TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=10.0)


async def fetch_groups(
    client: httpx.AsyncClient, page_size: int = PAGE_SIZE
) -> list[dict[str, Any]]:
    """Busca todos os grupos de pesquisa paginados na API ODA."""
    groups: list[dict[str, Any]] = []
    page = 1
    while True:
        resp = await client.get(
            '/grupos-pesquisa/simcc', params={'page': page, 'size': page_size}
        )
        resp.raise_for_status()
        data = resp.json()
        groups.extend(data.get('data', []))
        total_pages = data.get('meta', {}).get('totalPages', 1)
        if page >= total_pages:
            break
        page += 1
    return groups


async def fetch_leaders(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    group_id: str,
) -> list[dict[str, str]]:
    """Busca os líderes de um grupo de pesquisa na API ODA."""
    async with semaphore:
        resp = await client.get(
            f'/grupos-pesquisa/{group_id}/pesquisadores',
            params={'eLider': 'true', 'size': 30},
        )
        resp.raise_for_status()
        data = resp.json()
    return [
        {'name': m.get('nome', ''), 'lattes_id': m.get('lattesId', '')}
        for m in data.get('data', [])
    ]


class OdaClient:
    """Cliente assíncrono para a API Open DGP (ODA)."""

    def __init__(
        self,
        settings: Settings | None = None,
        concurrency: int = CONCURRENCY,
        page_size: int = PAGE_SIZE,
    ) -> None:
        self.settings = settings or Settings()
        self.concurrency = concurrency
        self.page_size = page_size

    async def fetch_groups_and_leaders(
        self,
    ) -> list[tuple[dict[str, Any], list[dict[str, str]]]]:
        """Busca grupos e seus líderes em paralelo."""
        async with httpx.AsyncClient(
            base_url=self.settings.ODA_API_URL, timeout=TIMEOUT
        ) as client:
            groups = await fetch_groups(client, page_size=self.page_size)
            if not groups:
                return []

            semaphore = asyncio.Semaphore(self.concurrency)
            tasks = [fetch_leaders(client, semaphore, g['id']) for g in groups]
            results = await asyncio.gather(*tasks, return_exceptions=True)

        paired: list[tuple[dict[str, Any], list[dict[str, str]]]] = []
        for group, res in zip(groups, results, strict=False):
            leaders = [] if isinstance(res, Exception) else res
            paired.append((group, leaders))
        return paired
