import io

import httpx
import polars as pl
import pytest

from simcc_etl.clients.admin_api import AdminApiClient, ResearcherTarget
from simcc_etl.core.settings import Settings


def _parquet_bytes(df: pl.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.write_parquet(buf)
    return buf.getvalue()


def test_admin_api_fetch_researchers(tmp_path):
    settings = Settings(
        ADMIN_API_URL='https://admin.test',
        ADMIN_SERVICE_TOKEN='secret-token',
        STORAGE_DIR=tmp_path,
    )
    payload = _parquet_bytes(
        pl.DataFrame({
            'lattes_id': ['123', '123', '9999999999999999', None],
            'refresh_interval_days': [7, 2, 0, 5],
        })
    )
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, content=payload)

    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        client = AdminApiClient(settings=settings, http=http_client)
        targets = client.fetch_researchers()

    assert len(seen_requests) == 1
    assert str(seen_requests[0].url) == (
        'https://admin.test/academic/researchers/export/parquet'
    )
    assert seen_requests[0].headers['X-Service-Token'] == 'secret-token'
    assert targets == [
        ResearcherTarget(
            lattes_id='0000000000000123', refresh_interval_days=2
        ),
        ResearcherTarget(
            lattes_id='9999999999999999', refresh_interval_days=1
        ),
    ]


def test_admin_api_fetch_researchers_missing_column(tmp_path):
    settings = Settings(
        ADMIN_API_URL='https://admin.test', STORAGE_DIR=tmp_path
    )
    payload = _parquet_bytes(pl.DataFrame({'other': ['a']}))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=payload)

    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        client = AdminApiClient(settings=settings, http=http_client)
        with pytest.raises(ValueError, match='lattes_id'):
            client.fetch_researchers()


def test_admin_api_fetch_metadata_parquets(tmp_path):
    settings = Settings(
        ADMIN_API_URL='https://admin.test', STORAGE_DIR=tmp_path
    )
    dest_dir = tmp_path / 'meta'

    endpoints = {
        '/academic/institutions/export/parquet': 'institutions',
        '/academic/collections/export/parquet': 'collections',
        '/academic/researchers/institutions/export/parquet': (
            'researcher_institutions'
        ),
        '/academic/researchers/collections/export/parquet': (
            'researcher_collections'
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        name = endpoints[request.url.path]
        return httpx.Response(200, content=f'pq-{name}'.encode())

    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        client = AdminApiClient(settings=settings, http=http_client)
        saved = client.fetch_metadata_parquets(dest_dir=dest_dir)

    assert set(saved.keys()) == set(endpoints.values())
    for name, path in saved.items():
        assert path == dest_dir / f'{name}.parquet'
        assert path.read_bytes() == f'pq-{name}'.encode()
