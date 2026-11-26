import concurrent.futures
import io
import os
import shutil
import time
import xml.etree.ElementTree as etree
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Literal

import httpx
from sqlalchemy.orm import Session

from simcc_etl.clients.admin_api import AdminApiClient
from simcc_etl.clients.cnpq_soap import (
    TIMEOUT,
    download_lattes_zip,
    fetch_lattes_last_update,
)
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.text import clean_lattes_id
from simcc_etl.core.types import Stats

logger = get_logger('simcc_etl.jobs.lattes.collect_xml')


def _get_target_lattes_ids(
    session: Session | None,
    lattes_ids: list[str] | None,
    settings: Settings | None = None,
) -> dict[str, int]:
    if lattes_ids:
        cleaned = [
            clean_lattes_id(lid) for lid in lattes_ids if clean_lattes_id(lid)
        ]
        return {lid: 1 for lid in dict.fromkeys(cleaned)}

    client = AdminApiClient(settings or Settings())
    targets = client.fetch_researchers()
    return {t.lattes_id: t.refresh_interval_days for t in targets}


def get_local_xml_last_update(xml_path: Path) -> datetime | None:
    """Extrai DATA-ATUALIZACAO e HORA-ATUALIZACAO da raiz do XML."""
    try:
        for _, elem in etree.iterparse(xml_path, events=('start',)):
            if elem.tag != 'CURRICULO-VITAE':
                return None
            date_str = (elem.attrib.get('DATA-ATUALIZACAO') or '').strip()
            time_str = (elem.attrib.get('HORA-ATUALIZACAO') or '').strip()
            if not date_str or not time_str:
                return None
            return datetime.strptime(f'{date_str}{time_str}', '%d%m%Y%H%M%S')
    except Exception:
        return None
    return None


def process_lattes_content(
    lattes_id: str,
    zip_bytes: bytes,
    xml_current_dir: Path,
    xml_run_dir: Path,
) -> bool:
    """Extrai e valida o arquivo XML do zip retornado pelo CNPq."""
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
            xml_names = [n for n in z.namelist() if n.lower().endswith('.xml')]
            if not xml_names:
                return False

            for name in xml_names:
                xml_data = z.read(name)
                try:
                    root = etree.fromstring(xml_data)
                    ident = root.attrib.get('NUMERO-IDENTIFICADOR')
                    if not ident:
                        continue
                except Exception:
                    continue

                target_file_current = xml_current_dir / f'{lattes_id}.xml'
                target_file_run = xml_run_dir / f'{lattes_id}.xml'

                target_file_current.write_bytes(xml_data)
                target_file_run.write_bytes(xml_data)
                return True
    except Exception as e:
        logger.error(f'Erro ao extrair zip do pesquisador {lattes_id}: {e}')

    return False


def _sync_single_researcher(
    lattes_id: str,
    local_updated_at: datetime | None,
    settings: Settings,
    http_client: httpx.Client,
) -> Literal['unchanged', 'downloaded', 'failed']:
    """Verifica atualização remota e baixa o currículo apenas se necessário."""
    xml_curr = settings.xml_current_path
    xml_run = settings.xml_run_path
    cached_file = xml_curr / f'{lattes_id}.xml'

    if local_updated_at is not None:
        remote_updated_at = fetch_lattes_last_update(
            lattes_id, settings, client=http_client
        )
        if (
            remote_updated_at is not None
            and remote_updated_at <= local_updated_at
        ):
            # Atualiza mtime para reiniciar o ciclo de TTL (ex.: 30 dias).
            os.utime(cached_file, None)
            shutil.copy2(cached_file, xml_run / f'{lattes_id}.xml')
            return 'unchanged'

    try:
        zip_bytes = download_lattes_zip(
            lattes_id, settings, client=http_client
        )
        if not zip_bytes:
            logger.warning(
                f'Retorno vazio para pesquisador {lattes_id}',
                lattes_id=lattes_id,
            )
            return 'failed'
        ok = process_lattes_content(lattes_id, zip_bytes, xml_curr, xml_run)
        return 'downloaded' if ok else 'failed'
    except Exception as e:
        logger.error(
            f'Falha ao baixar Lattes {lattes_id}: {e}',
            lattes_id=lattes_id,
            error=str(e),
        )
        return 'failed'


def run(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    settings: Settings | None = None,
    force: bool = False,
) -> Stats:
    """Baixa currículos Lattes em XML para os pesquisadores selecionados."""
    if settings is None:
        settings = Settings()
    xml_curr = settings.xml_current_path
    xml_run = settings.xml_run_path

    xml_curr.mkdir(parents=True, exist_ok=True)
    if xml_run.exists():
        shutil.rmtree(xml_run)
    xml_run.mkdir(parents=True, exist_ok=True)

    targets = _get_target_lattes_ids(session, lattes_ids, settings=settings)
    if not targets:
        logger.info('Nenhum pesquisador encontrado para download via SOAP.')
        return Stats(found=0, succeeded=0, failed=0)

    ttl_cached = 0
    unchanged_remote = 0
    downloaded = 0
    failed = 0
    pending: list[tuple[str, datetime | None]] = []
    now = time.time()

    for lattes_id, refresh_interval_days in targets.items():
        cached_file = xml_curr / f'{lattes_id}.xml'
        has_cached = cached_file.is_file() and cached_file.stat().st_size > 0
        if not force and has_cached:
            age_days = (now - cached_file.stat().st_mtime) / 86400.0
            if age_days < refresh_interval_days:
                shutil.copy2(cached_file, xml_run / f'{lattes_id}.xml')
                ttl_cached += 1
                continue

        local_updated_at = (
            get_local_xml_last_update(cached_file)
            if (not force and has_cached and settings.CHECK_LATTES_LAST_UPDATE)
            else None
        )
        pending.append((lattes_id, local_updated_at))

    if not pending:
        logger.info(f'Todos os {len(targets)} pesquisadores no cache (TTL).')
        return Stats(found=len(targets), succeeded=ttl_cached, failed=failed)

    logger.info(
        f'{ttl_cached} em cache (TTL). Processando {len(pending)} '
        f'pesquisadores com {settings.SOAP_MAX_WORKERS} workers...'
    )

    transport = httpx.HTTPTransport(
        retries=3,
        limits=httpx.Limits(
            max_keepalive_connections=settings.SOAP_MAX_WORKERS,
            max_connections=settings.SOAP_MAX_WORKERS * 2,
        ),
    )

    with httpx.Client(
        transport=transport, timeout=TIMEOUT, verify=False
    ) as http_client:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=settings.SOAP_MAX_WORKERS
        ) as executor:
            future_to_id = {
                executor.submit(
                    _sync_single_researcher,
                    lid,
                    local_updated_at,
                    settings,
                    http_client,
                ): lid
                for lid, local_updated_at in pending
            }
            for future in concurrent.futures.as_completed(future_to_id):
                outcome = future.result()
                if outcome == 'unchanged':
                    unchanged_remote += 1
                elif outcome == 'downloaded':
                    downloaded += 1
                else:
                    failed += 1

    succeeded = ttl_cached + unchanged_remote + downloaded
    logger.info(
        'Coleta Lattes finalizada',
        found=len(targets),
        ttl_cached=ttl_cached,
        unchanged_remote=unchanged_remote,
        downloaded=downloaded,
        failed=failed,
    )
    return Stats(found=len(targets), succeeded=succeeded, failed=failed)
