import inspect
import time
from datetime import datetime, timezone
from uuid import UUID, uuid4

from sqlalchemy.orm import Session

from simcc_etl.core.database import (
    EtlRun,
    get_etl_engine,
    get_etl_session,
    get_write_engine,
    get_write_session,
    init_etl_db,
)
from simcc_etl.core.locking import (
    AlreadyRunningError,
    LockHandle,
    release_lock,
    resolve_lock_name,
    try_acquire_lock,
)
from simcc_etl.core.logging import (
    get_logger,
    routine_name_ctx,
    run_id_ctx,
)
from simcc_etl.orchestration.consistency import (
    RoutineExecutionMeta,
    RoutineOutcome,
    finish_consistency_reports,
    start_consistency_reports,
)
from simcc_etl.orchestration.profiles import get_profile_routines
from simcc_etl.orchestration.registry import get_routine_spec

logger = get_logger('simcc_etl.orchestration.runner')


def _resolve_lock_scopes(target_routines: list[str]) -> list[str]:
    scopes: set[str] = set()
    for name in target_routines:
        spec = get_routine_spec(name)
        scopes.add(spec.lock_scope if spec else 'write_db')

    non_none = {s for s in scopes if s != 'none'}
    if not non_none:
        return []
    if len(scopes) == 1:
        return [next(iter(scopes))]

    scraper_locks = sorted(s for s in non_none if s.startswith('scraper:'))
    return ['write_db', *scraper_locks]


def _acquire_locks(
    lock_scopes: list[str], run_id_str: str
) -> list[LockHandle]:
    acquired: list[LockHandle] = []
    for scope in lock_scopes:
        resolve_lock_name(scope)
        handle = try_acquire_lock(scope=scope)
        if handle is None:
            for prev in reversed(acquired):
                release_lock(prev)
            logger.warning(
                'Falha ao adquirir lock: outro ETL já está em execução.',
                run_id=run_id_str,
                lock_scope=scope,
            )
            raise AlreadyRunningError('Outro ETL já está em execução.')
        acquired.append(handle)
    return acquired


def _release_locks(handles: list[LockHandle]) -> None:
    for handle in reversed(handles):
        release_lock(handle)


def run_pipeline(  # noqa: PLR0913, PLR0917
    routines: list[str] | None = None,
    lattes_ids: list[str] | None = None,
    triggered_by: str = 'system',
    run_id: UUID | None = None,
    force: bool = False,
    profile: str | None = None,
) -> EtlRun:
    """Executa a sequência de rotinas com lock de execução e histórico.

    O histórico (etl_runs, consistency_reports) vai para o banco próprio do
    ETL; as rotinas recebem uma sessão de dados do write_db.
    """
    if routines is not None and profile is not None:
        raise ValueError('Informe routines ou profile, não ambos.')

    if routines is not None:
        target_routines = list(routines)
    elif profile is not None:
        target_routines = get_profile_routines(profile)
    else:
        target_routines = get_profile_routines('daily')

    etl_engine = get_etl_engine()
    init_etl_db(etl_engine)
    data_engine = get_write_engine()

    effective_run_id = run_id or uuid4()
    run_id_str = str(effective_run_id)
    run_id_ctx.set(run_id_str)

    lock_scopes = _resolve_lock_scopes(target_routines)
    lock_handles = _acquire_locks(lock_scopes, run_id_str)

    session: Session = get_etl_session(etl_engine)
    data_session: Session = get_write_session(data_engine)
    etl_run = EtlRun(
        id=effective_run_id,
        status='RUNNING',
        triggered_by=triggered_by,
        routines=target_routines,
        lattes_ids=lattes_ids,
        steps={},
    )
    session.add(etl_run)
    session.commit()

    logger.info(
        'Iniciando pipeline de ETL',
        run_id=run_id_str,
        routines=target_routines,
        total_routines=len(target_routines),
        lattes_ids_count=len(lattes_ids) if lattes_ids else 0,
    )

    overall_error: Exception | None = None

    try:
        for idx, routine_name in enumerate(target_routines, start=1):
            routine_name_ctx.set(routine_name)
            etl_run.current_routine = routine_name
            session.commit()

            spec = get_routine_spec(routine_name)
            if not spec:
                err_msg = f'Rotina {routine_name} não encontrada no catálogo.'
                logger.error(err_msg, routine=routine_name)
                etl_run.steps = {
                    **(etl_run.steps or {}),
                    routine_name: {
                        'status': 'FAILED',
                        'error': err_msg,
                    },
                }
                session.commit()
                overall_error = ValueError(err_msg)
                break

            logger.info(
                f'[{idx}/{len(target_routines)}] Rotina: {routine_name}',
                routine=routine_name,
            )
            step_start = time.perf_counter()
            consistency_meta = RoutineExecutionMeta(
                routine_name=routine_name,
                etl_run_id=effective_run_id,
                origin=triggered_by,
                lattes_ids=lattes_ids,
            )
            consistency_ids = start_consistency_reports(
                etl_engine, data_engine, consistency_meta
            )

            try:
                routine_kwargs: dict[str, object] = {
                    'lattes_ids': lattes_ids,
                }
                if force and 'force' in inspect.signature(spec.fn).parameters:
                    routine_kwargs['force'] = True
                stats = spec.fn(data_session, **routine_kwargs)
                duration_ms = int((time.perf_counter() - step_start) * 1000)

                etl_run.steps = {
                    **(etl_run.steps or {}),
                    routine_name: {
                        'status': 'SUCCEEDED',
                        'duration_ms': duration_ms,
                        'found': stats.found,
                        'succeeded': stats.succeeded,
                        'failed': stats.failed,
                    },
                }
                session.commit()
            except Exception as e:
                duration_ms = int((time.perf_counter() - step_start) * 1000)
                is_non_blocking = not spec.blocking
                data_session.rollback()
                step_payload: dict[str, object] = {
                    'status': 'FAILED',
                    'duration_ms': duration_ms,
                    'error': str(e),
                }
                if is_non_blocking:
                    step_payload['non_blocking'] = True
                etl_run.steps = {
                    **(etl_run.steps or {}),
                    routine_name: step_payload,
                }
                session.commit()
                finish_consistency_reports(
                    etl_engine,
                    data_engine,
                    consistency_ids,
                    consistency_meta,
                    RoutineOutcome(duration_ms=duration_ms, error=str(e)),
                )

                if is_non_blocking:
                    logger.warning(
                        f'Falha na rotina não bloqueante {routine_name}: '
                        f'{str(e)}. Continuando pipeline.',
                        routine=routine_name,
                        duration_ms=duration_ms,
                        error=str(e),
                        non_blocking=True,
                    )
                    continue

                logger.error(
                    f'Falha na rotina {routine_name}: {str(e)}',
                    routine=routine_name,
                    duration_ms=duration_ms,
                    error=str(e),
                )
                overall_error = e
                break
            else:
                finish_consistency_reports(
                    etl_engine,
                    data_engine,
                    consistency_ids,
                    consistency_meta,
                    RoutineOutcome(stats=stats, duration_ms=duration_ms),
                )
                logger.info(
                    f'Rotina {routine_name} concluída com sucesso',
                    routine=routine_name,
                    duration_ms=duration_ms,
                    found=stats.found,
                    succeeded=stats.succeeded,
                    failed=stats.failed,
                )

        if overall_error:
            etl_run.status = 'FAILED'
            etl_run.error_message = str(overall_error)
        else:
            etl_run.status = 'SUCCEEDED'

        etl_run.current_routine = None
        etl_run.ended_at = datetime.now(timezone.utc)
        session.commit()

    finally:
        session.close()
        data_session.close()
        _release_locks(lock_handles)

    logger.info(
        f'Pipeline finalizado com status: {etl_run.status}',
        run_id=run_id_str,
        status=etl_run.status,
    )

    if overall_error:
        raise overall_error

    return etl_run
