from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from simcc_etl.core.database import (
    Base,
    ConsistencyReport,
    EtlRun,
    init_etl_db,
)
from simcc_etl.core.types import (
    RoutineCategory,
    RoutineKind,
    ScheduleCadence,
    Stats,
)
from simcc_etl.orchestration import runner
from simcc_etl.orchestration.consistency import (
    COVERAGE_FULL,
    COVERAGE_PARTIAL,
    STATUS_COMPLETED,
    STATUS_FAILED,
    STATUS_PARTIAL,
    build_type_summaries,
    capture_snapshot,
    compute_deltas,
    consistency_types_for_routine,
    resolve_completion,
)
from simcc_etl.orchestration.registry import (
    REGISTRY,
    RoutineSpec,
    register_all_routines,
)


def _make_memory_engine():
    engine = create_engine('sqlite:///:memory:', future=True)
    init_etl_db(engine)
    return engine


def test_consistency_types_for_routine_granularity():
    register_all_routines()
    assert consistency_types_for_routine('calculate_production_index') == (
        'indprod_researchers',
        'indprod_graduate_programs',
    )
    assert consistency_types_for_routine(
        'calculate_graduate_program_indprod'
    ) == ('indprod_graduate_programs',)
    assert consistency_types_for_routine('enrich_from_openalex') == (
        'openalex',
    )


def test_capture_snapshot_reads_count_probes_from_routine_spec(monkeypatch):
    engine = _make_memory_engine()
    sm = sessionmaker(engine, expire_on_commit=False)

    monkeypatch.setitem(
        REGISTRY,
        'probe_test',
        RoutineSpec(
            id='probe_test',
            fn=lambda session, **kw: Stats(),
            title='Probe Test',
            description='Probe Test',
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.MANUAL,
            consistency_types=('probe_type',),
            count_probes=(('items', 'SELECT 42'),),
        ),
    )

    with sm() as session:
        snap = capture_snapshot(session, 'probe_type')

    assert snap == {'items': 42}


def test_compute_deltas():
    before = {'enriched': 10, 'pending': 5, 'flag': True}
    after = {'enriched': 14, 'pending': 1, 'flag': False}
    assert compute_deltas(before, after) == {
        'delta_enriched': 4,
        'delta_pending': -4,
    }


def test_resolve_completion_openalex_rules():
    assert resolve_completion(
        'openalex',
        Stats(found=2, succeeded=2, failed=0),
        lattes_ids=['123'],
        after_snapshot={
            'unseen_pending_articles': 0,
            'unseen_pending_researchers': 0,
        },
    ) == (STATUS_PARTIAL, COVERAGE_PARTIAL)

    assert resolve_completion(
        'openalex',
        Stats(found=10, succeeded=8, failed=2),
        after_snapshot={
            'unseen_pending_articles': 0,
            'unseen_pending_researchers': 0,
        },
    ) == (STATUS_COMPLETED, COVERAGE_FULL)

    assert resolve_completion(
        'openalex',
        Stats(found=10, succeeded=5, failed=5),
        after_snapshot={
            'unseen_pending_articles': 3,
            'unseen_pending_researchers': 0,
        },
    ) == (STATUS_PARTIAL, COVERAGE_PARTIAL)


def test_build_type_summaries_does_not_mask_recent_failure():
    engine = _make_memory_engine()
    sm = sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(timezone.utc)

    with sm() as session:
        session.add_all([
            ConsistencyReport(
                id='old-ok',
                type='openalex',
                origin='cli',
                status=STATUS_COMPLETED,
                coverage=COVERAGE_FULL,
                started_at=now - timedelta(days=2),
                ended_at=now - timedelta(days=2),
                before={},
            ),
            ConsistencyReport(
                id='recent-fail-1',
                type='openalex',
                origin='cli',
                status=STATUS_FAILED,
                coverage='NA',
                started_at=now - timedelta(hours=3),
                ended_at=now - timedelta(hours=3),
                before={},
                error='rate limit',
            ),
            ConsistencyReport(
                id='recent-fail-2',
                type='openalex',
                origin='api',
                status=STATUS_FAILED,
                coverage='NA',
                started_at=now - timedelta(hours=1),
                ended_at=now - timedelta(hours=1),
                before={},
                error='timeout',
            ),
        ])
        session.commit()

        summaries = build_type_summaries(session, filter_type='openalex')

    assert len(summaries) == 1
    item = summaries[0]
    assert item['health'] == 'CRITICAL'
    assert item['consecutive_failures'] == 2
    assert item['attempts_last_7d'] == 3
    assert item['last_attempt'].id == 'recent-fail-2'
    assert item['last_complete_success'].id == 'old-ok'


def test_run_pipeline_records_granular_and_partial_reports(monkeypatch):
    register_all_routines()
    engine = _make_memory_engine()
    sm = sessionmaker(engine, expire_on_commit=False)

    def ok_routine(session, lattes_ids=None):
        return Stats(found=5, succeeded=5, failed=0)

    def failing_routine(session, lattes_ids=None):
        raise RuntimeError('boom')

    indprod_spec = REGISTRY['calculate_production_index']
    sanitize_spec = REGISTRY['sanitize_lattes_data']

    monkeypatch.setitem(
        REGISTRY,
        'calculate_production_index',
        RoutineSpec(
            id=indprod_spec.id,
            fn=ok_routine,
            title=indprod_spec.title,
            description=indprod_spec.description,
            kind=indprod_spec.kind,
            category=indprod_spec.category,
            schedule=indprod_spec.schedule,
            consistency_types=indprod_spec.consistency_types,
            count_probes=indprod_spec.count_probes,
        ),
    )
    monkeypatch.setitem(
        REGISTRY,
        'sanitize_lattes_data',
        RoutineSpec(
            id=sanitize_spec.id,
            fn=failing_routine,
            title=sanitize_spec.title,
            description=sanitize_spec.description,
            kind=sanitize_spec.kind,
            category=sanitize_spec.category,
            schedule=sanitize_spec.schedule,
            consistency_types=sanitize_spec.consistency_types,
            count_probes=sanitize_spec.count_probes,
        ),
    )

    with (
        patch.object(runner, 'get_write_engine', return_value=engine),
        patch.object(runner, 'get_etl_engine', return_value=engine),
        patch.object(
            runner,
            'get_write_session',
            side_effect=lambda eng=None: sm(),
        ),
        patch.object(
            runner,
            'get_etl_session',
            side_effect=lambda eng=None: sm(),
        ),
        patch.object(runner, 'try_acquire_lock', return_value=True),
        patch.object(runner, 'release_lock', return_value=True),
    ):
        etl_run = runner.run_pipeline(
            routines=['calculate_production_index'],
            triggered_by='cli',
        )
        runner.run_pipeline(
            routines=['calculate_production_index'],
            lattes_ids=['0001'],
            triggered_by='api',
        )
        with pytest.raises(RuntimeError, match='boom'):
            runner.run_pipeline(
                routines=['sanitize_lattes_data'],
                triggered_by='cli',
            )

    with sm() as session:
        reports = session.scalars(
            select(ConsistencyReport).order_by(ConsistencyReport.started_at)
        ).all()

    assert len(reports) == 5
    full_run_reports = [r for r in reports if r.etl_run_id == etl_run.id]
    assert {r.type for r in full_run_reports} == {
        'indprod_researchers',
        'indprod_graduate_programs',
    }
    assert all(r.status == STATUS_COMPLETED for r in full_run_reports)
    assert all(r.coverage == COVERAGE_FULL for r in full_run_reports)

    partial_reports = [r for r in reports if r.origin == 'api']
    assert len(partial_reports) == 2
    assert all(r.status == STATUS_PARTIAL for r in partial_reports)
    assert all(r.coverage == COVERAGE_PARTIAL for r in partial_reports)

    failed_reports = [r for r in reports if r.type == 'sanitize_lattes']
    assert len(failed_reports) == 1
    assert failed_reports[0].status == STATUS_FAILED
    assert failed_reports[0].error == 'boom'

    assert EtlRun.__tablename__ in Base.metadata.tables
