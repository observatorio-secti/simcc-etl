import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import redis
from sqlalchemy import select
from sqlalchemy.orm import Session

from simcc_etl.core.database import ConsistencyReport
from simcc_etl.core.logging import get_logger
from simcc_etl.orchestration.consistency import (
    COVERAGE_FULL,
    STATUS_COMPLETED,
    STATUS_PARTIAL,
    ensure_utc,
)

logger = get_logger('simcc_etl.orchestration.freshness')

FRESHNESS_REDIS_KEY = 'simcc:v2:freshness'


@dataclass(frozen=True, slots=True)
class FreshnessSourceSpec:
    """Declarative specification for a data freshness source."""

    id: str
    label: str
    cadence: str
    collect_types: tuple[str, ...]
    import_types: tuple[str, ...]
    accept_partial: bool = False


FRESHNESS_SOURCES: tuple[FreshnessSourceSpec, ...] = (
    FreshnessSourceSpec(
        id='lattes',
        label='Plataforma Lattes (CNPq)',
        cadence='daily',
        collect_types=('soap_lattes',),
        import_types=('hop_index',),
        accept_partial=False,
    ),
    FreshnessSourceSpec(
        id='capes',
        label='Plataforma Sucupira (CAPES)',
        cadence='semiannual',
        collect_types=('capes_scraping',),
        import_types=(
            'capes_programs',
            'capes_ratings',
            'capes_researchers',
            'capes_research_lines',
        ),
        accept_partial=False,
    ),
    FreshnessSourceSpec(
        id='openalex',
        label='OpenAlex',
        cadence='monthly',
        collect_types=('openalex',),
        import_types=('openalex',),
        accept_partial=True,
    ),
    FreshnessSourceSpec(
        id='qualis',
        label='Qualis Periódicos (CAPES)',
        cadence='semiannual',
        collect_types=('qualis',),
        import_types=('qualis',),
        accept_partial=False,
    ),
    FreshnessSourceSpec(
        id='foment',
        label='Bolsistas CNPq',
        cadence='semiannual',
        collect_types=('foment_scholars',),
        import_types=('foment_scholars',),
        accept_partial=False,
    ),
    FreshnessSourceSpec(
        id='oda',
        label='Grupos de Pesquisa (ODA)',
        cadence='monthly',
        collect_types=('scrape_oda_groups',),
        import_types=('oda_research_groups',),
        accept_partial=False,
    ),
    FreshnessSourceSpec(
        id='labs',
        label='Laboratórios de Pesquisa',
        cadence='monthly',
        collect_types=('scrape_labs',),
        import_types=('import_labs',),
        accept_partial=False,
    ),
)


def _format_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return ensure_utc(dt).strftime('%Y-%m-%dT%H:%M:%SZ')


def _is_eligible_import(
    report: ConsistencyReport,
    src: FreshnessSourceSpec,
    effective_published_at: datetime | None,
) -> bool:
    if report.type not in src.import_types or report.ended_at is None:
        return False
    ended = ensure_utc(report.ended_at)
    if effective_published_at is not None and ended > effective_published_at:
        return False
    if report.status == STATUS_COMPLETED and report.coverage == COVERAGE_FULL:
        return True
    if src.accept_partial and report.status == STATUS_PARTIAL:
        stats = (report.result or {}).get('stats') or {}
        return (stats.get('succeeded') or 0) > 0
    return False


def _latest_collect_time(
    rows: list[ConsistencyReport],
    collect_types: tuple[str, ...],
    import_ended: datetime,
) -> datetime | None:
    candidates = [
        r
        for r in rows
        if r.type in collect_types
        and r.status == STATUS_COMPLETED
        and r.ended_at is not None
        and ensure_utc(r.ended_at) <= import_ended
    ]
    latest = max(
        candidates,
        key=lambda r: ensure_utc(r.ended_at),  # type: ignore[arg-type]
        default=None,
    )
    if latest is None:
        return None
    return ensure_utc(latest.reference_at or latest.ended_at)  # type: ignore[arg-type]


def build_freshness_payload(
    etl_session: Session, *, published_at: datetime | None = None
) -> dict[str, Any]:
    """Compute per-source data freshness payload from consistency reports."""
    relevant_types = {'publish_to_read_db'}
    for src in FRESHNESS_SOURCES:
        relevant_types.update(src.collect_types)
        relevant_types.update(src.import_types)

    rows = list(
        etl_session.scalars(
            select(ConsistencyReport).where(
                ConsistencyReport.type.in_(relevant_types)
            )
        ).all()
    )

    publish_times = sorted(
        ensure_utc(r.ended_at)
        for r in rows
        if r.type == 'publish_to_read_db'
        and r.status == STATUS_COMPLETED
        and r.ended_at is not None
    )
    if published_at is not None:
        publish_times.append(ensure_utc(published_at))
        publish_times.sort()

    effective_published_at = publish_times[-1] if publish_times else None
    sources_payload: dict[str, dict[str, Any]] = {}

    for src in FRESHNESS_SOURCES:
        eligible = [
            r
            for r in rows
            if _is_eligible_import(r, src, effective_published_at)
        ]
        last_import = max(
            eligible,
            key=lambda r: ensure_utc(r.ended_at),  # type: ignore[arg-type]
            default=None,
        )
        if last_import is None:
            collected_at = None
            updated_at = None
        else:
            import_ended = ensure_utc(last_import.ended_at)  # type: ignore[arg-type]
            updated_at = next(
                (t for t in publish_times if t >= import_ended), None
            )
            if src.id == 'lattes':
                collected_at = _latest_collect_time(
                    rows, src.collect_types, import_ended
                ) or ensure_utc(last_import.reference_at or import_ended)
            elif last_import.reference_at is not None:
                collected_at = ensure_utc(last_import.reference_at)
            else:
                collected_at = (
                    _latest_collect_time(
                        rows, src.collect_types, import_ended
                    )
                    or import_ended
                )

        sources_payload[src.id] = {
            'label': src.label,
            'cadence': src.cadence,
            'collected_at': _format_utc(collected_at),
            'updated_at': _format_utc(updated_at),
        }

    return {
        'schema_version': 1,
        'published_at': _format_utc(effective_published_at),
        'sources': sources_payload,
    }


def publish_freshness_to_redis(
    redis_url: str, payload: dict[str, Any]
) -> bool:
    """Persist the data freshness payload to Redis (best-effort)."""
    try:
        r = redis.Redis.from_url(redis_url, socket_timeout=2.0)
        with r:
            r.set(FRESHNESS_REDIS_KEY, json.dumps(payload))
            logger.info(
                f'Published data freshness payload to {FRESHNESS_REDIS_KEY}'
            )
            return True
    except Exception as exc:
        logger.warning(f'Could not publish data freshness to Redis: {exc}')
        return False
