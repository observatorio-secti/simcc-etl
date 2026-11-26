import base64
import gzip
import xml.etree.ElementTree as ET
from types import TracebackType

import httpx

from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings

logger = get_logger('simcc_etl.clients.hop_server')

CONNECT_TIMEOUT = 10.0


class HopServerError(RuntimeError):
    """Falha de comunicação com o Hop Server ou de execução de workflow."""


def _is_fatal_log_line(line: str) -> bool:
    # Ignora 'ERROR: DUP', emitido pelo transform Unique rows sem ser falha.
    if 'ERROR: DUP' in line:
        return False
    return (
        ' - ERROR' in line
        or line.startswith('ERROR')
        or 'Workflow execution failed' in line
        or 'result=[false]' in line
    )


def _decode_log(raw: str | None) -> str:
    """Decodifica o `logging_string` do Hop (CDATA com base64 + gzip)."""
    if not raw:
        return ''
    payload = raw.strip()
    if payload.startswith('<![CDATA[') and payload.endswith(']]>'):
        payload = payload[len('<![CDATA[') : -len(']]>')]
    if not payload:
        return ''
    try:
        return gzip.decompress(base64.b64decode(payload)).decode(
            'utf-8', errors='replace'
        )
    except (ValueError, OSError):
        return payload


class HopServerClient:
    """Cliente mínimo da API REST do Hop Server."""

    def __init__(
        self, settings: Settings, http: httpx.Client | None = None
    ) -> None:
        self.base_url = settings.HOP_SERVER_URL.rstrip('/') + '/hop'
        self._owns_http = http is None
        self.http = http or httpx.Client(
            auth=(settings.HOP_SERVER_USER, settings.HOP_SERVER_PASSWORD),
            timeout=httpx.Timeout(
                CONNECT_TIMEOUT, read=settings.HOP_SERVER_TIMEOUT
            ),
        )

    def __enter__(self) -> 'HopServerClient':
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

    def _get(self, path: str, params: dict | None = None) -> httpx.Response:
        url = f'{self.base_url}/{path}/'
        try:
            response = self.http.get(url, params=params)
        except httpx.TimeoutException as exc:
            raise HopServerError(
                f'Tempo esgotado aguardando o Hop Server em {url}. O '
                'workflow pode continuar rodando no servidor; aumente '
                'HOP_SERVER_TIMEOUT se a execução for legitimamente longa.'
            ) from exc
        except httpx.TransportError as exc:
            raise HopServerError(
                f'Hop Server inacessível em {self.base_url}. Suba o serviço '
                '`hop` (docker compose up -d hop) e confira HOP_SERVER_URL '
                '(http://localhost:8080 fora de container; http://hop:8080 '
                f'na rede simcc-network). Detalhe: {exc}'
            ) from exc
        if response.status_code == httpx.codes.UNAUTHORIZED:
            raise HopServerError(
                'Hop Server recusou as credenciais (HTTP 401). '
                'HOP_SERVER_USER/HOP_SERVER_PASSWORD do ETL devem ser iguais '
                'a HOP_SERVER_USER/HOP_SERVER_PASS do serviço `hop`.'
            )
        return response

    def list_workflows(self) -> list[dict]:
        response = self._get('status', {'xml': 'Y'})
        response.raise_for_status()
        root = ET.fromstring(response.content)
        return [
            {
                'name': item.findtext('workflowname', ''),
                'id': item.findtext('id', ''),
                'status': item.findtext('status_desc', ''),
            }
            for item in root.iter('workflow-status')
        ]

    def exec_workflow(self, workflow: str, variables: dict[str, str]) -> str:
        """Executa o workflow (bloqueante) e devolve a mensagem do servidor."""
        params = {'workflow': workflow, 'level': 'Basic', **variables}
        response = self._get('execWorkflow', params)
        try:
            root = ET.fromstring(response.content)
            result = root.findtext('result', '')
            message = root.findtext('message', '') or ''
        except ET.ParseError:
            result, message = '', response.text
        if response.status_code != httpx.codes.OK or result != 'OK':
            raise HopServerError(
                f'Hop Server não executou {workflow} '
                f'(HTTP {response.status_code}): {message.strip()[:2000]}'
            )
        return message

    def workflow_status(self, name: str, workflow_id: str) -> dict:
        response = self._get(
            'workflowStatus', {'name': name, 'id': workflow_id, 'xml': 'Y'}
        )
        response.raise_for_status()
        root = ET.fromstring(response.content)
        return {
            'status': root.findtext('status_desc', ''),
            'error': root.findtext('error_desc', '') or '',
            'log': _decode_log(root.findtext('logging_string')),
        }

    def remove_workflow(self, name: str, workflow_id: str) -> None:
        try:
            self._get('removeWorkflow', {'name': name, 'id': workflow_id})
        except HopServerError as exc:
            logger.warning(
                'Falha ao remover execução do Hop Server',
                workflow=name,
                id=workflow_id,
                error=str(exc),
            )
