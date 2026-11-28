"""Cliente do novo Sucupira (sucupira.capes.gov.br)."""

import csv
import io
import re
import time

import httpx

from simcc_etl.core.logging import get_logger

logger = get_logger('simcc_etl.clients.sucupira')

BASE_URL = 'https://sucupira.capes.gov.br'
PROGRAMS_PAGE = '/programas'
# Endpoint usado pelo botão "Download -> CSV" da página de programas.
# Ignora paginação: devolve todos os programas de uma vez.
PROGRAMS_CSV_URL = f'{BASE_URL}/api/data/download/online/ppg'

TIMEOUT = httpx.Timeout(connect=15.0, read=300.0, write=15.0, pool=15.0)
MAX_ATTEMPTS = 3
RETRY_BACKOFF_S = 10.0
USER_AGENT = 'Mozilla/5.0 (compatible; simcc-etl)'


def _is_retryable(exc: Exception) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code >= 500  # noqa: PLR2004
    return isinstance(exc, httpx.TransportError)


def download_programs_csv(
    client: httpx.Client | None = None,
    *,
    backoff_s: float = RETRY_BACKOFF_S,
) -> bytes:
    """Baixa o CSV com todos os programas de pós-graduação.

    O servidor é lento e às vezes responde 504; tenta novamente algumas
    vezes antes de desistir.
    """
    owns_client = client is None
    http = client or httpx.Client(
        base_url=BASE_URL,
        timeout=TIMEOUT,
        headers={'User-Agent': USER_AGENT},
        follow_redirects=True,
    )
    try:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                # A página inicial define os cookies de sessão exigidos
                # pela API.
                http.get(f'{BASE_URL}{PROGRAMS_PAGE}')
                resp = http.get(PROGRAMS_CSV_URL, params={'format': 'csv'})
                resp.raise_for_status()
                return resp.content
            except httpx.HTTPError as exc:
                if attempt == MAX_ATTEMPTS or not _is_retryable(exc):
                    raise
                logger.warning(
                    'Falha ao baixar CSV de programas; tentando novamente.',
                    attempt=attempt,
                    error=str(exc),
                )
                time.sleep(backoff_s * attempt)
    finally:
        if owns_client:
            http.close()
    raise RuntimeError('unreachable')  # pragma: no cover


_EXPORT_DATE_RE = re.compile(r'Data da Exporta\w*o:\s*(\d{2}/\d{2}/\d{4})')


def parse_programs_csv(content: bytes | str) -> tuple[str | None, list[dict]]:
    """Lê o CSV de programas exportado pelo Sucupira.

    A primeira linha é um comentário (``# Data da Exportação: dd/mm/aaaa``)
    seguido do cabeçalho. Retorna a data de exportação e as linhas.
    """
    text = (
        content.decode('utf-8-sig')
        if isinstance(content, bytes)
        else content.lstrip('\ufeff')
    )
    export_date = None
    if text.startswith('#'):
        first_line, _, text = text.partition('\n')
        match = _EXPORT_DATE_RE.search(first_line)
        export_date = match.group(1) if match else None
    rows = list(csv.DictReader(io.StringIO(text)))
    return export_date, rows
