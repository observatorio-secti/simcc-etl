import json
import re
import ssl
from datetime import datetime
from http import HTTPStatus
from urllib.parse import parse_qs, urlparse

import httpx
from zeep import Client
from zeep.transports import Transport

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings

logger = get_logger('simcc_etl.clients.cnpq_soap')

TIMEOUT = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)
CNPQ_WSDL_URL = 'http://servicosweb.cnpq.br/srvcurriculo/WSCurriculo?wsdl'
LATTES_10_PATTERN = re.compile(r'^[A-Za-z0-9]{10}$')
LATTES_10_LEN = 10

_REMOTE_DATE_FORMATS = (
    '%d/%m/%Y %H:%M:%S',
    '%d%m%Y%H%M%S',
    '%d/%m/%Y %H:%M',
    '%Y-%m-%d %H:%M:%S',
    '%Y-%m-%dT%H:%M:%S',
)
_JSON_DATE_KEYS = (
    'data_atualizacao',
    'dataAtualizacao',
    'last_update',
    'data',
    'date',
)


def _create_legacy_ssl_context() -> ssl.SSLContext:
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.set_ciphers('DEFAULT@SECLEVEL=1')
    return context


def _parse_remote_lattes_date(raw: object) -> datetime | None:
    """Converte resposta de getDataAtualizacaoCV em datetime naive."""
    if isinstance(raw, datetime):
        return raw.replace(tzinfo=None)
    if not isinstance(raw, str):
        return None

    text = raw.strip()
    if not text:
        return None

    if text.startswith('{') or text.startswith('"'):
        try:
            decoded = json.loads(text)
        except json.JSONDecodeError:
            decoded = None
        if isinstance(decoded, dict):
            for key in _JSON_DATE_KEYS:
                if key in decoded:
                    return _parse_remote_lattes_date(decoded[key])
            return None
        if isinstance(decoded, str):
            text = decoded.strip()

    text = text.strip('\'"').strip()
    if not text:
        return None

    for fmt in _REMOTE_DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue

    try:
        return datetime.fromisoformat(text).replace(tzinfo=None)
    except ValueError:
        return None


def fetch_lattes_last_update(
    lattes_id: str,
    settings: Settings,
    client: httpx.Client | None = None,
) -> datetime | None:
    """Consulta a data de última atualização do CV no CNPq/proxy."""
    try:
        if settings.ALTERNATIVE_CNPQ_SERVICE:
            url = (
                f'{settings.CNPQ_PROXY_URL}/getDataAtualizacaoCV'
                f'?lattes_id={lattes_id}'
            )
            if client is not None:
                resp = client.get(url)
                resp.raise_for_status()
                raw_date: object = resp.text
            else:
                with httpx.Client(verify=False, timeout=TIMEOUT) as c:
                    resp = c.get(url)
                    resp.raise_for_status()
                    raw_date = resp.text
        else:
            client_soap = Client(
                CNPQ_WSDL_URL,
                transport=Transport(timeout=30, operation_timeout=30),
            )
            raw_date = client_soap.service.getDataAtualizacaoCV(lattes_id)
    except Exception as e:
        logger.warning(
            f'Falha ao consultar data de atualização do Lattes {lattes_id}: '
            f'{e}',
            lattes_id=lattes_id,
            error=str(e),
        )
        return None

    parsed = _parse_remote_lattes_date(raw_date)
    if parsed is None:
        logger.warning(
            f'Data de atualização inválida para Lattes {lattes_id}',
            lattes_id=lattes_id,
            raw_date=str(raw_date)[:100],
        )
    return parsed


def download_lattes_zip(
    lattes_id: str,
    settings: Settings,
    client: httpx.Client | None = None,
) -> bytes | None:
    """Baixa o currículo compactado (ZIP) do CNPq/proxy."""
    if settings.ALTERNATIVE_CNPQ_SERVICE:
        url = (
            f'{settings.CNPQ_PROXY_URL}/getCurriculoCompactado'
            f'?lattes_id={lattes_id}'
        )
        if client is not None:
            resp = client.get(url)
            resp.raise_for_status()
            return resp.content

        with httpx.Client(verify=False, timeout=TIMEOUT) as c:
            resp = c.get(url)
            resp.raise_for_status()
            return resp.content

    client_soap = Client(
        CNPQ_WSDL_URL,
        transport=Transport(timeout=30, operation_timeout=30),
    )
    return client_soap.service.getCurriculoCompactado(lattes_id)


def fetch_lattes_10_id(
    lattes_id: str,
    client: httpx.Client | None = None,
) -> str | None:
    """Tenta obter o identificador Lattes de 10 chars via redirect."""
    if not lattes_id:
        return None

    url = f'https://buscatextual.cnpq.br/buscatextual/cv?id={lattes_id}'
    headers = {
        'User-Agent': (
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
            '(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36'
        )
    }

    try:
        if client is not None:
            resp = client.get(url, headers=headers, timeout=15.0)
        else:
            ssl_ctx = _create_legacy_ssl_context()
            with httpx.Client(
                follow_redirects=False, headers=headers, verify=ssl_ctx
            ) as c:
                resp = c.get(url, timeout=15.0)

        if resp.status_code == HTTPStatus.FOUND:
            location = resp.headers.get('Location', '')
            if not location or 'erro.jsp' in location.lower():
                return None

            parsed = urlparse(location)
            query_params = parse_qs(parsed.query)
            candidate = query_params.get('id', [None])[0]
            if candidate and LATTES_10_PATTERN.match(candidate):
                return candidate

            if len(location) >= LATTES_10_LEN:
                last_10 = location[-LATTES_10_LEN:]
                if LATTES_10_PATTERN.match(last_10):
                    return last_10
    except Exception as e:
        logger.warning(f'Error requesting lattes_10 for {lattes_id}: {e}')
        return None

    return None


class CnpqSoapClient:
    """Cliente de acesso aos serviços SOAP/proxy do CNPq Lattes."""

    def __init__(
        self,
        settings: Settings | None = None,
        http: httpx.Client | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.http = http

    def fetch_last_update(self, lattes_id: str) -> datetime | None:
        return fetch_lattes_last_update(
            lattes_id, self.settings, client=self.http
        )

    def download_zip(self, lattes_id: str) -> bytes | None:
        return download_lattes_zip(lattes_id, self.settings, client=self.http)

    def fetch_lattes_10_id(self, lattes_id: str) -> str | None:
        return fetch_lattes_10_id(lattes_id, client=self.http)
