from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

from simcc_etl.core.settings import Settings

logger = structlog.get_logger(__name__)

_TIMESTAMP_FMT = '%Y%m%dT%H%M%SZ'


def _validate_source(source: str) -> str:
    cleaned = source.strip()
    if not cleaned or '/' in cleaned or '\\' in cleaned or '..' in cleaned:
        raise ValueError(f'Invalid scraper source name: {source!r}')
    return cleaned


def _compute_combined_sha256(
    file_hashes: list[tuple[str, str]],
) -> str:
    digest = hashlib.sha256()
    for rel_path, file_sha in sorted(file_hashes):
        digest.update(f'{rel_path}:{file_sha}\n'.encode('utf-8'))
    return digest.hexdigest()


class RawSnapshotWriter:
    """Persist raw scraped payloads in timestamped snapshot directories."""

    def __init__(
        self,
        raw_dir: Path | str | None = None,
        source: str | None = None,
    ) -> None:
        if raw_dir is None:
            raw_dir = Settings().raw_dir
        self.raw_dir = Path(raw_dir)
        self.source = _validate_source(source) if source is not None else None

    def write(
        self,
        files: Mapping[str, bytes | str | Path],
        record_count: int,
        *,
        source: str | None = None,
        collected_at: datetime | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Path:
        """Write a raw snapshot and atomically update ``latest``.

        Args:
            files: Mapping of relative file paths to payload bytes,
                UTF-8 text, or source file ``Path`` objects.
            record_count: Total number of records in the snapshot.
            source: Logical scraper source name (defaults to ``self.source``).
            collected_at: Optional UTC timestamp; defaults to now.
            metadata: Optional extra fields stored under ``metadata`` in
                the manifest (e.g. source reference date or year).

        Returns:
            Path to the created snapshot directory.
        """
        resolved_source = source if source is not None else self.source
        if resolved_source is None:
            raise ValueError('source must be provided')
        safe_source = _validate_source(resolved_source)
        if record_count < 0:
            raise ValueError('record_count must be non-negative')
        if not files:
            raise ValueError('files mapping must not be empty')

        ts = (collected_at or datetime.now(UTC)).astimezone(UTC)
        ts_label = ts.strftime(_TIMESTAMP_FMT)

        source_dir = self.raw_dir / safe_source
        source_dir.mkdir(parents=True, exist_ok=True)

        snapshot_dir = source_dir / ts_label
        staging_dir = Path(
            tempfile.mkdtemp(prefix=f'.tmp-{ts_label}-', dir=source_dir)
        )

        try:
            written_files: list[str] = []
            file_hashes: list[tuple[str, str]] = []

            for rel_name, payload in sorted(files.items()):
                rel_path = Path(rel_name)
                if rel_path.is_absolute() or '..' in rel_path.parts:
                    raise ValueError(
                        f'Invalid relative snapshot path: {rel_name!r}'
                    )
                if rel_path.as_posix() == 'manifest.json':
                    raise ValueError(
                        'manifest.json is reserved and cannot be overwritten'
                    )

                dest_file = staging_dir / rel_path
                dest_file.parent.mkdir(parents=True, exist_ok=True)

                if isinstance(payload, Path):
                    raw_bytes = payload.read_bytes()
                elif isinstance(payload, str):
                    raw_bytes = payload.encode('utf-8')
                else:
                    raw_bytes = bytes(payload)

                dest_file.write_bytes(raw_bytes)
                file_sha = hashlib.sha256(raw_bytes).hexdigest()
                posix_rel = rel_path.as_posix()
                written_files.append(posix_rel)
                file_hashes.append((posix_rel, file_sha))

            manifest: dict[str, Any] = {
                'source': safe_source,
                'collected_at': ts.strftime('%Y-%m-%dT%H:%M:%SZ'),
                'record_count': record_count,
                'files': written_files,
                'checksum_sha256': _compute_combined_sha256(file_hashes),
            }
            if metadata:
                manifest['metadata'] = dict(metadata)
            manifest_path = staging_dir / 'manifest.json'
            manifest_path.write_text(
                json.dumps(manifest, indent=2, ensure_ascii=False) + '\n',
                encoding='utf-8',
            )

            if snapshot_dir.exists():
                shutil.rmtree(snapshot_dir)
            staging_dir.replace(snapshot_dir)
        except Exception:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

        self._update_latest(source_dir, snapshot_dir)
        logger.info(
            'raw_snapshot_written',
            source=safe_source,
            snapshot=str(snapshot_dir),
            record_count=record_count,
            file_count=len(written_files),
        )
        return snapshot_dir

    @staticmethod
    def _update_latest(source_dir: Path, snapshot_dir: Path) -> None:
        latest_path = source_dir / 'latest'
        tmp_link = source_dir / f'.latest-{uuid.uuid4().hex}'

        if latest_path.is_dir() and not latest_path.is_symlink():
            shutil.rmtree(latest_path)

        try:
            os.symlink(snapshot_dir.name, tmp_link)
            os.replace(tmp_link, latest_path)
        except (OSError, NotImplementedError):
            if tmp_link.exists() or tmp_link.is_symlink():
                tmp_link.unlink(missing_ok=True)
            tmp_marker = source_dir / f'.latest-{uuid.uuid4().hex}'
            tmp_marker.write_text(snapshot_dir.name, encoding='utf-8')
            os.replace(tmp_marker, latest_path)


def read_latest_snapshot(
    raw_dir: Path,
    source: str,
) -> tuple[Path, dict[str, Any]] | None:
    """Return ``(snapshot_path, manifest)`` for the latest snapshot.

    Returns ``None`` if no valid ``latest`` pointer or ``manifest.json``
    exists for ``source``.
    """
    safe_source = _validate_source(source)
    source_dir = Path(raw_dir) / safe_source
    latest_path = source_dir / 'latest'

    if not latest_path.exists() and not latest_path.is_symlink():
        return None

    if latest_path.is_symlink():
        snapshot_dir = latest_path.resolve()
    elif latest_path.is_file():
        target = latest_path.read_text(encoding='utf-8').strip()
        if not target:
            return None
        snapshot_dir = (source_dir / target).resolve()
    else:
        snapshot_dir = latest_path.resolve()

    manifest_path = snapshot_dir / 'manifest.json'
    if not manifest_path.is_file():
        return None

    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    return snapshot_dir, manifest


def parse_manifest_collected_at(
    manifest: Mapping[str, Any] | None,
) -> datetime | None:
    """Parse ISO UTC ``collected_at`` from a snapshot manifest."""
    if not manifest:
        return None
    raw = manifest.get('collected_at')
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def resolve_raw_file_with_metadata(
    settings: Settings,
    source: str,
    filename: str,
) -> tuple[Path, datetime | None]:
    """Return ``(file_path, collected_at)`` from latest snapshot or seed."""
    snapshot = read_latest_snapshot(settings.raw_dir, source)
    if snapshot is not None:
        snapshot_dir, manifest = snapshot
        candidate = snapshot_dir / filename
        if candidate.exists():
            return candidate, parse_manifest_collected_at(manifest)
    return settings.seed_dir / filename, None


def resolve_raw_file(
    settings: Settings,
    source: str,
    filename: str,
) -> Path:
    """Return ``filename`` from the latest snapshot of ``source``.

    Falls back to ``settings.seed_dir / filename`` when there is no snapshot
    or the snapshot does not contain the file.
    """
    return resolve_raw_file_with_metadata(settings, source, filename)[0]
