import os
import shutil
from pathlib import Path, PurePosixPath

from sqlalchemy import text
from sqlalchemy.orm import Session

from simcc_etl.clients.hop_server import (
    HopServerClient,
    HopServerError,
    _is_fatal_log_line,
)
from simcc_etl.core.logging import get_logger
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats

logger = get_logger('simcc_etl.jobs.lattes.extract_hop')


def _run_hop_workflow(
    workflow_path: str,
    client: HopServerClient | None = None,
) -> Stats:
    settings = Settings()
    own_client = client is None
    client = client or HopServerClient(settings)
    workflow_name = PurePosixPath(workflow_path).stem
    variables = {
        'DATABASE_URL': settings.HOP_WRITE_JDBC_URL,
        'ADMIN_DATABASE_URL': settings.HOP_ADMIN_JDBC_URL,
    }

    try:
        # Também valida conectividade/credenciais antes da execução longa.
        known_ids = {wf['id'] for wf in client.list_workflows()}

        logger.info(
            f'Executando workflow no Hop Server: {workflow_path}',
            workflow=workflow_path,
            hop_server=client.base_url,
        )
        client.exec_workflow(f'${{PROJECT_HOME}}/{workflow_path}', variables)

        # execWorkflow não devolve o id: identifica a execução recém-criada.
        # O advisory lock do ETL garante uma execução por vez.
        new_runs = [
            wf
            for wf in client.list_workflows()
            if wf['id'] not in known_ids and wf['name'] == workflow_name
        ]
        if not new_runs:
            raise HopServerError(
                f'Execução de {workflow_path} não encontrada em /hop/status '
                'após execWorkflow; não é possível confirmar o resultado.'
            )
        run_info = new_runs[-1]

        try:
            status = client.workflow_status(run_info['name'], run_info['id'])
        finally:
            client.remove_workflow(run_info['name'], run_info['id'])
    finally:
        if own_client:
            client.close()

    has_fatal_error = False
    for raw_line in status['log'].splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if _is_fatal_log_line(line):
            has_fatal_error = True
            logger.error('hop.log', message=line)
        else:
            logger.info('hop.log', message=line)

    # Sucesso é exatamente 'Finished'; falhas aparecem como
    # 'Finished (with errors)' ou 'Stopped (with errors)'.
    status_desc = status['status']
    if status_desc != 'Finished' or has_fatal_error:
        raise HopServerError(
            f'Workflow do Apache Hop ({workflow_path}) falhou '
            f'(status={status_desc!r}, fatal_error={has_fatal_error}'
            f'{", erro=" + status["error"] if status["error"] else ""})'
        )

    return Stats(found=1, succeeded=1, failed=0)


def _xml_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return [
        entry
        for entry in directory.iterdir()
        if entry.is_file() and entry.name.endswith('.xml')
    ]


def _stage_hop_input(source: Path, target: Path) -> int:
    """Espelha os XMLs de `source` em `target` (pasta lida pelo Hop).

    Usa hardlinks (instantâneo, sem duplicar disco) e cai para cópia quando
    origem e destino estão em sistemas de arquivos diferentes. Esvazia apenas
    o CONTEÚDO de `target`: recriar a pasta deixaria órfão o bind mount do
    serviço `hop`.
    """
    if not source.is_dir():
        raise RuntimeError(
            f'Pasta de XMLs do Lattes não encontrada: {source}. '
            'Execute a coleta (soap_lattes) antes do hop_index ou '
            'verifique STORAGE_DIR.'
        )
    files = _xml_files(source)
    if not files:
        raise RuntimeError(
            f'Pasta de XMLs do Lattes está vazia: {source}. '
            'Execute a coleta (soap_lattes) antes do hop_index.'
        )

    target.mkdir(parents=True, exist_ok=True)
    try:
        target.chmod(0o777)
    except OSError:
        pass

    for entry in target.iterdir():
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry)
        else:
            entry.unlink()

    for xml_file in files:
        destination = target / xml_file.name
        try:
            os.link(xml_file, destination)
        except OSError:
            shutil.copy2(xml_file, destination)
        try:
            destination.chmod(0o666)
        except OSError:
            pass

    logger.info(
        'XMLs preparados para o Hop Server',
        source=str(source),
        target=str(target),
        files=len(files),
    )
    return len(files)


def is_database_seeded(session: Session) -> bool:
    """Verifica se o banco já possui os dados carregados pelo Seed."""
    try:
        sql = text('SELECT EXISTS (SELECT 1 FROM country LIMIT 1)')
        return bool(session.execute(sql).scalar())
    except Exception as e:
        logger.warning(
            f'Falha ao verificar seed no banco: {e}. Prosseguindo com Seed.'
        )
        return False


def run_seed(
    session: Session,
    *,
    lattes_ids: list[str] | None = None,
    force: bool = False,
) -> Stats:
    """Executa o workflow Seeding.hwf do Hop de forma idempotente."""
    if not force and is_database_seeded(session):
        logger.info(
            'Banco de dados já contém registros de semente '
            '(países/estados/JCR/Qualis). Pulando execução de Seeding.hwf.'
        )
        return Stats(found=0, succeeded=0, failed=0)

    return _run_hop_workflow('workflows/Seeding.hwf')


def run_index(
    session: Session, *, lattes_ids: list[str] | None = None
) -> Stats:
    """Executa o workflow principal de extração de XMLs (Index.hwf)."""
    settings = Settings()
    # Com filtro de IDs e run_current populada, processa só ela; senão,
    # processa o acervo completo (current).
    source = settings.xml_run_path
    if not lattes_ids or not _xml_files(source):
        source = settings.xml_current_path

    _stage_hop_input(source, settings.xml_hop_input_path)
    return _run_hop_workflow('workflows/Index.hwf')
