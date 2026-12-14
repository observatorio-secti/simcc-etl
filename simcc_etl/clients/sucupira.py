"""Cliente do novo Sucupira (sucupira.capes.gov.br)."""

import csv
import io
import re
import time
from typing import Any

import httpx

from simcc_etl.core.logging import get_logger
from simcc_etl.core.text import clean_code

logger = get_logger('simcc_etl.clients.sucupira')

BASE_URL = 'https://sucupira.capes.gov.br'
PROGRAMS_PAGE = '/programas'
# Endpoint usado pelo botão "Download -> CSV" da página de programas.
# Ignora paginação: devolve todos os programas de uma vez.
PROGRAMS_CSV_URL = f'{BASE_URL}/api/data/download/online/ppg'
ONLINE_PPG_URL = f'{BASE_URL}/api/data/online/ppg'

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


def create_session_client() -> httpx.Client:
    """Cria um cliente HTTP com os cookies de sessão do Sucupira."""
    client = httpx.Client(
        base_url=BASE_URL,
        timeout=TIMEOUT,
        headers={'User-Agent': USER_AGENT},
        follow_redirects=True,
    )
    client.get(f'{BASE_URL}{PROGRAMS_PAGE}')
    return client


def _get_json_with_retry(
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    backoff_s: float = RETRY_BACKOFF_S,
) -> dict[str, Any]:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = client.get(url, params=params)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPError as exc:
            if attempt == MAX_ATTEMPTS or not _is_retryable(exc):
                raise
            logger.warning(
                'Falha ao consultar API do Sucupira; tentando novamente.',
                url=url,
                attempt=attempt,
                error=str(exc),
            )
            time.sleep(backoff_s * attempt)
    raise RuntimeError('unreachable')  # pragma: no cover


def find_program_id(
    code: str,
    client: httpx.Client | None = None,
    *,
    backoff_s: float = RETRY_BACKOFF_S,
) -> int | None:
    """Resolve o ``idPrograma`` numérico a partir do código CAPES."""
    target = clean_code(code)
    if not target:
        return None
    owns_client = client is None
    http = client or create_session_client()
    try:
        payload = _get_json_with_retry(
            http,
            ONLINE_PPG_URL,
            params={'page': 0, 'size': 10, 'search': code.strip()},
            backoff_s=backoff_s,
        )
        for item in payload.get('content') or []:
            if clean_code(item.get('codigo')) == target:
                raw_id = item.get('idPrograma') or item.get('id')
                return int(raw_id) if raw_id is not None else None
        return None
    finally:
        if owns_client:
            http.close()


def fetch_program_detail(
    program_id: int,
    client: httpx.Client | None = None,
    *,
    backoff_s: float = RETRY_BACKOFF_S,
) -> dict[str, Any]:
    """Busca o detalhamento completo de um programa no novo Sucupira."""
    owns_client = client is None
    http = client or create_session_client()
    try:
        return _get_json_with_retry(
            http, f'{ONLINE_PPG_URL}/{program_id}', backoff_s=backoff_s
        )
    finally:
        if owns_client:
            http.close()


def _format_phone(ddd: Any, number: Any) -> str | None:
    ddd_str = str(ddd or '').strip()
    num_str = str(number or '').strip()
    if not num_str:
        return None
    return f'({ddd_str}) {num_str}' if ddd_str else num_str


def extract_program_institutions(
    detail: dict[str, Any],
) -> list[dict[str, Any]]:
    """Extrai a lista de instituições associadas (sede + parceiras)."""
    online = detail.get('online') or detail.get('observatorio') or {}
    raw_list = online.get('instituicoes') or []
    institutions: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for inst in raw_list:
        name = (inst.get('nomeIes') or '').strip()
        if not name:
            continue
        key = name.upper()
        if key in seen_names:
            continue
        seen_names.add(key)
        ies_id = inst.get('idIes')
        institutions.append({
            'ies_code': str(ies_id) if ies_id is not None else None,
            'name': name,
            'acronym': (inst.get('siglaIes') or '').strip() or None,
            'is_headquarters': bool(inst.get('principal') == 1),
            'email': (inst.get('contatoEmail') or '').strip() or None,
            'phone': _format_phone(inst.get('telDdd'), inst.get('telNumero')),
            'site': (inst.get('contatoUrl') or '').strip() or None,
        })
    return institutions
