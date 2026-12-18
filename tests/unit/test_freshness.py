import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from simcc_etl.core.database import ConsistencyReport, init_etl_db
from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.orchestration.consistency import (
    COVERAGE_FULL,
    COVERAGE_PARTIAL,
    STATUS_COMPLETED,
    STATUS_PARTIAL,
    RoutineExecutionMeta,
    RoutineOutcome,
    finish_consistency_reports,
    start_consistency_reports,
)
from simcc_etl.orchestration.freshness import (
    FRESHNESS_REDIS_KEY,
    build_freshness_payload,
    publish_freshness_to_redis,
)
from simcc_etl.scrapers.base import (
    RawSnapshotWriter,
    parse_manifest_collected_at,
    resolve_raw_file_with_metadata,
)


def _make_memory_engine():
    engine = create_engine('sqlite:///:memory:', future=True)
    init_etl_db(engine)
    return engine


def test_parse_manifest_collected_at_handles_valid_and_invalid():
    assert parse_manifest_collected_at(None) is None
    assert parse_manifest_collected_at({}) is None
    assert parse_manifest_collected_at({'collected_at': 'not-a-date'}) is None

    parsed = parse_manifest_collected_at({
        'collected_at': '2026-05-01T12:30:00Z'
    })
    assert parsed == datetime(2026, 5, 1, 12, 30, tzinfo=timezone.utc)

    parsed_offset = parse_manifest_collected_at({
        'collected_at': '2026-05-01T09:30:00-03:00'
    })
    assert parsed_offset == datetime(2026, 5, 1, 12, 30, tzinfo=timezone.utc)


def test_resolve_raw_file_with_metadata_raw_vs_seed(tmp_path):
    settings = Settings(STORAGE_DIR=tmp_path)
    seed_dir = settings.seed_dir
    seed_dir.mkdir(parents=True, exist_ok=True)
    seed_file = seed_dir / 'programs.csv'
    seed_file.write_text('seed', encoding='utf-8')

    path, collected = resolve_raw_file_with_metadata(
        settings, 'capes_programs', 'programs.csv'
    )
    assert path == seed_file
    assert collected is None

    snap_dt = datetime(2026, 6, 15, 8, 0, tzinfo=timezone.utc)
    RawSnapshotWriter(settings.raw_dir, 'capes_programs').write(
        {'programs.csv': 'raw'},
        record_count=1,
        collected_at=snap_dt,
    )

    raw_path, raw_collected = resolve_raw_file_with_metadata(
        settings, 'capes_programs', 'programs.csv'
    )
    assert raw_path.read_text(encoding='utf-8') == 'raw'
    assert raw_collected == snap_dt


def test_finish_consistency_reports_reference_at_rules():
    engine = _make_memory_engine()
    sm = sessionmaker(engine, expire_on_commit=False)

    # 1) Completed with explicit reference_at
    meta1 = RoutineExecutionMeta(routine_name='import_capes_programs')
    ids1 = start_consistency_reports(engine, engine, meta1)
    ref_dt = datetime(2026, 4, 10, 14, 0, tzinfo=timezone.utc)
    finish_consistency_reports(
        engine,
        engine,
        ids1,
        meta1,
        RoutineOutcome(
            stats=Stats(found=10, succeeded=10, failed=0, reference_at=ref_dt)
        ),
    )

    # 2) Partial with succeeded > 0 and explicit reference_at
    meta2 = RoutineExecutionMeta(
        routine_name='import_labs', lattes_ids=['1234']
    )
    ids2 = start_consistency_reports(engine, engine, meta2)
    ref_dt2 = datetime(2026, 4, 11, 9, 0, tzinfo=timezone.utc)
    finish_consistency_reports(
        engine,
        engine,
        ids2,
        meta2,
        RoutineOutcome(
            stats=Stats(found=2, succeeded=1, failed=0, reference_at=ref_dt2)
        ),
    )

    # 3) OpenAlex partial with succeeded > 0 falls back to now
    meta3 = RoutineExecutionMeta(routine_name='enrich_from_openalex')
    ids3 = start_consistency_reports(engine, engine, meta3)
    with patch(
        'simcc_etl.orchestration.consistency._probe_openalex',
        return_value={
            'unseen_pending_articles': 5,
            'unseen_pending_researchers': 0,
        },
    ):
        finish_consistency_reports(
            engine,
            engine,
            ids3,
            meta3,
            RoutineOutcome(stats=Stats(found=10, succeeded=5, failed=0)),
        )

    with sm() as session:
        r1 = session.scalar(
            select(ConsistencyReport).where(ConsistencyReport.id == ids1[0])
        )
        r2 = session.scalar(
            select(ConsistencyReport).where(ConsistencyReport.id == ids2[0])
        )
        r3 = session.scalar(
            select(ConsistencyReport).where(ConsistencyReport.id == ids3[0])
        )

    assert r1 is not None
    assert r1.status == STATUS_COMPLETED
    assert r1.reference_at == ref_dt

    assert r2 is not None
    assert r2.status == STATUS_PARTIAL
    assert r2.reference_at == ref_dt2

    assert r3 is not None
    assert r3.status == STATUS_PARTIAL
    assert r3.reference_at is not None


def _add_report(  # noqa: PLR0913
    session,
    rtype: str,
    ended_at: datetime,
    *,
    status: str = STATUS_COMPLETED,
    coverage: str = COVERAGE_FULL,
    reference_at: datetime | None = None,
    result: dict | None = None,
) -> None:
    session.add(
        ConsistencyReport(
            scope='simcc',
            type=rtype,
            origin='system',
            coverage=coverage,
            status=status,
            started_at=ended_at,
            ended_at=ended_at,
            reference_at=reference_at,
            before={},
            result=result or {},
        )
    )


def test_build_freshness_payload_all_rules():
    engine = _make_memory_engine()
    sm = sessionmaker(engine, expire_on_commit=False)

    d1 = datetime(2026, 1, 10, 6, 0, tzinfo=timezone.utc)
    d2 = datetime(2026, 1, 10, 8, 0, tzinfo=timezone.utc)
    pub1 = datetime(2026, 1, 10, 10, 0, tzinfo=timezone.utc)

    capes_snap = datetime(2025, 12, 1, 12, 0, tzinfo=timezone.utc)
    capes_imp = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    pub_capes = datetime(2026, 1, 5, 11, 0, tzinfo=timezone.utc)

    oa_part = datetime(2026, 1, 9, 20, 0, tzinfo=timezone.utc)
    qualis_dt = datetime(2026, 1, 8, 15, 0, tzinfo=timezone.utc)
    foment_dt = datetime(2026, 1, 7, 14, 0, tzinfo=timezone.utc)
    unpublished_oda = datetime(2026, 1, 11, 12, 0, tzinfo=timezone.utc)

    with sm() as session:
        # Daily Lattes: soap_lattes -> hop_index -> publish_to_read_db
        _add_report(
            session, rtype='soap_lattes', ended_at=d1, reference_at=d1
        )
        _add_report(session, rtype='hop_index', ended_at=d2, reference_at=d2)
        _add_report(session, rtype='publish_to_read_db', ended_at=pub1)

        # Semiannual CAPES: imported earlier, published at pub_capes
        _add_report(
            session,
            rtype='capes_programs',
            ended_at=capes_imp,
            reference_at=capes_snap,
        )
        _add_report(session, rtype='publish_to_read_db', ended_at=pub_capes)

        # Partial OpenAlex with succeeded > 0
        _add_report(
            session,
            rtype='openalex',
            status=STATUS_PARTIAL,
            coverage=COVERAGE_PARTIAL,
            ended_at=oa_part,
            reference_at=oa_part,
            result={'stats': {'found': 10, 'succeeded': 4, 'failed': 0}},
        )

        # Manual qualis & foment_scholars
        _add_report(
            session, rtype='qualis', ended_at=qualis_dt, reference_at=qualis_dt
        )
        _add_report(
            session,
            rtype='foment_scholars',
            ended_at=foment_dt,
            reference_at=foment_dt,
        )

        # Unpublished ODA import (after latest publish_to_read_db = pub1)
        _add_report(
            session,
            rtype='oda_research_groups',
            ended_at=unpublished_oda,
            reference_at=unpublished_oda,
        )
        session.commit()

        payload = build_freshness_payload(session)

    assert payload['schema_version'] == 1
    assert payload['published_at'] == '2026-01-10T10:00:00Z'

    sources = payload['sources']
    assert sources['lattes']['collected_at'] == '2026-01-10T06:00:00Z'
    assert sources['lattes']['updated_at'] == '2026-01-10T10:00:00Z'

    assert sources['capes']['collected_at'] == '2025-12-01T12:00:00Z'
    assert sources['capes']['updated_at'] == '2026-01-05T11:00:00Z'

    assert sources['openalex']['collected_at'] == '2026-01-09T20:00:00Z'
    assert sources['openalex']['updated_at'] == '2026-01-10T10:00:00Z'

    assert sources['qualis']['collected_at'] == '2026-01-08T15:00:00Z'
    assert sources['qualis']['updated_at'] == '2026-01-10T10:00:00Z'

    assert sources['foment']['collected_at'] == '2026-01-07T14:00:00Z'
    assert sources['foment']['updated_at'] == '2026-01-10T10:00:00Z'

    # Unpublished ODA excluded
    assert sources['oda']['collected_at'] is None
    assert sources['oda']['updated_at'] is None

    # Labs never imported
    assert sources['labs']['collected_at'] is None
    assert sources['labs']['updated_at'] is None


def test_publish_freshness_to_redis_success_and_failure():
    payload = {'schema_version': 1, 'published_at': None, 'sources': {}}

    with patch('redis.Redis.from_url') as mock_from_url:
        mock_client = MagicMock()
        mock_client.__enter__.return_value = mock_client
        mock_from_url.return_value = mock_client

        ok = publish_freshness_to_redis('redis://localhost:6379/0', payload)
        assert ok is True
        mock_client.set.assert_called_once_with(
            FRESHNESS_REDIS_KEY, json.dumps(payload)
        )

    with patch(
        'redis.Redis.from_url', side_effect=RuntimeError('redis down')
    ):
        ok = publish_freshness_to_redis('redis://localhost:6379/0', payload)
        assert ok is False
