from datetime import UTC, datetime

import pytest

from simcc_etl.scrapers.base import RawSnapshotWriter, read_latest_snapshot


def test_raw_snapshot_writer_and_read_latest(tmp_path):
    writer = RawSnapshotWriter(raw_dir=tmp_path, source='oda')
    ts1 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)

    snap1 = writer.write(
        {
            'groups.json': '{"groups": [1, 2]}',
            'nested/extra.bin': b'\x00\x01\x02',
        },
        record_count=2,
        collected_at=ts1,
    )

    assert snap1 == tmp_path / 'oda' / '20260101T120000Z'
    assert (snap1 / 'groups.json').read_text(encoding='utf-8') == (
        '{"groups": [1, 2]}'
    )
    assert (snap1 / 'nested' / 'extra.bin').read_bytes() == b'\x00\x01\x02'

    loaded = read_latest_snapshot(tmp_path, 'oda')
    assert loaded is not None
    latest_path, manifest = loaded
    assert latest_path == snap1.resolve()
    assert manifest['source'] == 'oda'
    assert manifest['collected_at'] == '2026-01-01T12:00:00Z'
    assert manifest['record_count'] == 2
    assert manifest['files'] == ['groups.json', 'nested/extra.bin']
    assert len(manifest['checksum_sha256']) == 64

    ts2 = datetime(2026, 2, 1, 8, 30, 0, tzinfo=UTC)
    snap2 = writer.write(
        {'groups.json': '[]'}, record_count=0, collected_at=ts2
    )
    loaded2 = read_latest_snapshot(tmp_path, 'oda')
    assert loaded2 is not None
    assert loaded2[0] == snap2.resolve()
    assert loaded2[1]['record_count'] == 0
    assert loaded2[1]['checksum_sha256'] != manifest['checksum_sha256']


def test_read_latest_snapshot_missing(tmp_path):
    assert read_latest_snapshot(tmp_path, 'oda') is None


def test_raw_snapshot_writer_validation(tmp_path):
    with pytest.raises(ValueError, match='source'):
        RawSnapshotWriter(raw_dir=tmp_path, source='../escape')

    writer = RawSnapshotWriter(raw_dir=tmp_path, source='labs')
    with pytest.raises(ValueError, match='empty'):
        writer.write({}, record_count=0)

    with pytest.raises(ValueError, match='manifest.json'):
        writer.write({'manifest.json': '{}'}, record_count=1)


def test_raw_snapshot_metadata_and_resolve_raw_file(tmp_path):
    from unittest.mock import MagicMock

    from simcc_etl.scrapers.base import resolve_raw_file

    settings = MagicMock()
    settings.raw_dir = tmp_path / 'raw'
    settings.seed_dir = tmp_path / 'seed'

    assert resolve_raw_file(settings, 'capes_programs', 'programs.csv') == (
        settings.seed_dir / 'programs.csv'
    )

    writer = RawSnapshotWriter(settings.raw_dir, 'capes_programs')
    writer.write(
        {'programs.csv': 'a\n1\n'},
        record_count=1,
        metadata={'export_date': '28/11/2026'},
    )

    path = resolve_raw_file(settings, 'capes_programs', 'programs.csv')
    assert path.read_text() == 'a\n1\n'
    _, manifest = read_latest_snapshot(settings.raw_dir, 'capes_programs')
    assert manifest['metadata'] == {'export_date': '28/11/2026'}
