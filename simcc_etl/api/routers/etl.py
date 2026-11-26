import json
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Query,
    status,
)
from pydantic import BaseModel, Field
from sqlalchemy import func, select

from simcc_etl.api.deps import DbSession, verify_api_key
from simcc_etl.core.database import EtlRun, get_write_session
from simcc_etl.core.locking import AlreadyRunningError
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import RoutineCategory, RoutineKind, ScheduleCadence
from simcc_etl.orchestration import (
    get_profile_routines,
    get_routine_catalog,
    list_profiles,
    run_pipeline,
)

router = APIRouter(tags=['ETL'])


class RunTriggerRequest(BaseModel):
    profile: str | None = None
    routines: list[str] | None = None
    lattes_ids: list[str] | None = None
    triggered_by: str = 'admin'
    force: bool = False


class RunTriggerResponse(BaseModel):
    run_id: UUID
    status: str


class RunDetailResponse(BaseModel):
    id: UUID
    status: str
    started_at: datetime
    ended_at: datetime | None
    triggered_by: str
    current_routine: str | None
    routines: list[str]
    lattes_ids: list[str] | None
    steps: dict[str, Any]
    error_message: str | None


class RoutineInfo(BaseModel):
    id: str
    title: str
    description: str
    category: RoutineCategory
    kind: RoutineKind
    schedule: ScheduleCadence


class RunPagination(BaseModel):
    page: int
    per_page: int
    total_items: int
    total_pages: int
    has_next: bool
    has_prev: bool

    @classmethod
    def create(
        cls, page: int, per_page: int, total_items: int
    ) -> 'RunPagination':
        total_pages = (
            (total_items + per_page - 1) // per_page if per_page > 0 else 0
        )
        return cls(
            page=page,
            per_page=per_page,
            total_items=total_items,
            total_pages=total_pages,
            has_next=page < total_pages,
            has_prev=page > 1,
        )


class RunListResponse(BaseModel):
    data: list[RunDetailResponse]
    pagination: RunPagination


class RunLogsResponse(BaseModel):
    """Resposta paginada incremental de logs de uma execução."""

    lines: list[dict[str, Any]] = Field(
        description='Eventos JSONL a partir de `offset` (máximo `limit`).'
    )
    next_offset: int = Field(
        description='Próximo índice de linha a usar no polling incremental.'
    )
    total: int = Field(
        description='Total de linhas presentes no arquivo de log até agora.'
    )
    status: str = Field(
        description=(
            'Status atual da execução no banco (ex.: RUNNING, SUCCEEDED).'
        )
    )


@router.get(
    '/routines',
    response_model=list[RoutineInfo],
    dependencies=[Depends(verify_api_key)],
)
def list_routines() -> list[RoutineInfo]:
    """Retorna o catálogo de rotinas canônicas."""
    return [RoutineInfo(**item) for item in get_routine_catalog()]


@router.get(
    '/profiles',
    response_model=dict[str, list[str]],
    dependencies=[Depends(verify_api_key)],
)
def get_profiles() -> dict[str, list[str]]:
    """Retorna os perfis de execução configurados e suas rotinas."""
    return {
        profile: get_profile_routines(profile) for profile in list_profiles()
    }


@router.post(
    '/runs',
    status_code=status.HTTP_202_ACCEPTED,
    response_model=RunTriggerResponse,
    dependencies=[Depends(verify_api_key)],
)
def trigger_run(
    payload: RunTriggerRequest,
    background_tasks: BackgroundTasks,
) -> RunTriggerResponse:
    """Dispara uma execução de ETL em segundo plano."""
    run_id = uuid4()

    def _execute():
        try:
            run_pipeline(
                profile=payload.profile,
                routines=payload.routines,
                lattes_ids=payload.lattes_ids,
                triggered_by=payload.triggered_by,
                run_id=run_id,
                force=payload.force,
            )
        except AlreadyRunningError:
            pass
        except Exception:
            pass

    background_tasks.add_task(_execute)
    return RunTriggerResponse(run_id=run_id, status='ACCEPTED')


@router.get(
    '/runs',
    response_model=RunListResponse,
    dependencies=[Depends(verify_api_key)],
)
def list_runs(
    session: DbSession,
    page: Annotated[int, Query(ge=1)] = 1,
    per_page: Annotated[int, Query(ge=1, le=100)] = 20,
    run_status: Annotated[str | None, Query(alias='status')] = None,
) -> RunListResponse:
    """Lista o histórico paginado de execuções."""
    stmt = select(EtlRun)
    count_stmt = select(func.count()).select_from(EtlRun)

    if run_status:
        normalized_status = run_status.strip().upper()
        stmt = stmt.where(EtlRun.status == normalized_status)
        count_stmt = count_stmt.where(EtlRun.status == normalized_status)

    total_items = session.scalar(count_stmt) or 0
    offset = (page - 1) * per_page
    stmt = (
        stmt.order_by(EtlRun.started_at.desc()).offset(offset).limit(per_page)
    )
    runs = session.scalars(stmt).all()

    return RunListResponse(
        data=[
            RunDetailResponse(
                id=r.id,
                status=r.status,
                started_at=r.started_at,
                ended_at=r.ended_at,
                triggered_by=r.triggered_by,
                current_routine=r.current_routine,
                routines=r.routines or [],
                lattes_ids=r.lattes_ids,
                steps=r.steps or {},
                error_message=r.error_message,
            )
            for r in runs
        ],
        pagination=RunPagination.create(
            page=page,
            per_page=per_page,
            total_items=total_items,
        ),
    )


@router.get(
    '/runs/{run_id}',
    response_model=RunDetailResponse,
    dependencies=[Depends(verify_api_key)],
)
def get_run(run_id: UUID, session: DbSession) -> RunDetailResponse:
    """Retorna os detalhes e o progresso de uma tentativa."""
    r = session.scalar(select(EtlRun).where(EtlRun.id == run_id))
    if not r:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail='Run not found',
        )
    return RunDetailResponse(
        id=r.id,
        status=r.status,
        started_at=r.started_at,
        ended_at=r.ended_at,
        triggered_by=r.triggered_by,
        current_routine=r.current_routine,
        routines=r.routines or [],
        lattes_ids=r.lattes_ids,
        steps=r.steps or {},
        error_message=r.error_message,
    )


@router.get(
    '/runs/{run_id}/logs',
    response_model=RunLogsResponse,
    dependencies=[Depends(verify_api_key)],
)
def get_run_logs(
    run_id: UUID,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
) -> RunLogsResponse:
    """Retorna fatia incremental dos logs JSONL e o total de linhas."""
    run_status = 'UNKNOWN'
    try:
        session = get_write_session()
        try:
            r = session.scalar(select(EtlRun).where(EtlRun.id == run_id))
            if r:
                run_status = r.status
        finally:
            session.close()
    except Exception:
        pass

    log_path = Path(Settings().LOG_DIR) / 'runs' / f'{run_id}.jsonl'
    if not log_path.exists():
        return RunLogsResponse(
            lines=[], next_offset=offset, total=0, status=run_status
        )

    lines: list[dict[str, Any]] = []
    total = 0
    end = offset + limit
    with log_path.open('r', encoding='utf-8') as f:
        for idx, raw_line in enumerate(f):
            total = idx + 1
            if idx < offset or idx >= end:
                continue
            s = raw_line.strip()
            if s:
                try:
                    lines.append(json.loads(s))
                except json.JSONDecodeError:
                    pass

    return RunLogsResponse(
        lines=lines,
        next_offset=offset + len(lines),
        total=total,
        status=run_status,
    )
