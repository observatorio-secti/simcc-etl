import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from sqlalchemy.exc import IntegrityError

from simcc_etl.core.settings import Settings
from simcc_etl.core.types import Stats
from simcc_etl.jobs.sync.oda_groups import (
    _build_record,  # noqa: PLC2701
    _deduplicate_records,  # noqa: PLC2701
    _save_groups_to_database,  # noqa: PLC2701
    run,
)
from simcc_etl.scrapers import oda as oda_scraper
from simcc_etl.scrapers.base import RawSnapshotWriter, read_latest_snapshot


def test_build_record():
    raw_group = {
        'id': 'oda-123',
        'dgpId': 'dgp-456',
        'nome': 'Grupo de Inteligência Artificial',
        'areaPredominante': 'Ciência da Computação',
        'anoFormacao': 2020,
        'situacao': 'CERTIFICADO',
        'instituicoes': [
            {
                'sigla': 'UESC',
                'nome': 'Universidade Estadual de Santa Cruz',
                'tipoRelacao': 'SEDE',
            }
        ],
    }
    leaders = [{'name': 'Líder 1', 'lattes_id': '1111222233334444'}]

    record = _build_record(raw_group, leaders)
    assert record['oda_id'] == 'oda-123'
    assert record['dgp_id'] == 'dgp-456'
    assert record['name'] == 'Grupo de Inteligência Artificial'
    assert record['institution_acronym'] == 'UESC'
    assert record['leaders'] == leaders


def test_save_groups_to_database():
    session = MagicMock()
    res_mock = MagicMock()
    res_mock.mappings.return_value.all.return_value = [
        {'id': 'uuid-res-1', 'lattes_id': '1111222233334444'}
    ]
    upsert_mock = MagicMock()
    upsert_mock.mappings.return_value.first.return_value = {
        'id': 'uuid-group-1'
    }

    session.execute.side_effect = [res_mock, upsert_mock, MagicMock()]

    records = [
        {
            'oda_id': 'oda-1',
            'dgp_id': 'dgp-1',
            'name': 'Grupo Teste',
            'area': 'Computação',
            'year': 2021,
            'institution_acronym': 'UESC',
            'institution_name': 'Universidade Estadual',
            'leaders': [{'name': 'Líder 1', 'lattes_id': '1111222233334444'}],
        }
    ]

    succeeded, failed = _save_groups_to_database(session, records)
    assert succeeded == 1
    assert failed == 0
    assert session.commit.called
    upsert_stmt, upsert_params = session.execute.call_args_list[1].args
    assert 'ON CONFLICT (id)' in str(upsert_stmt)
    assert upsert_params['id'] == 'oda-1'


def test_oda_scraper_writes_snapshot(tmp_path):
    session = MagicMock()
    settings = Settings(STORAGE_DIR=tmp_path)
    paired = [
        (
            {
                'id': 'oda-1',
                'dgpId': 'dgp-1',
                'nome': 'Grupo Teste',
                'instituicoes': [{'sigla': 'UESC', 'nome': 'UESC'}],
            },
            [{'name': 'Líder 1', 'lattes_id': '1111222233334444'}],
        )
    ]

    with patch(
        'simcc_etl.scrapers.oda.OdaClient.fetch_groups_and_leaders',
        new=AsyncMock(return_value=paired),
    ):
        stats = oda_scraper.run(session, settings=settings)

    assert stats == Stats(found=1, succeeded=1, failed=0)
    snapshot = read_latest_snapshot(settings.raw_dir, 'oda')
    assert snapshot is not None
    snapshot_dir, manifest = snapshot
    assert manifest['record_count'] == 1
    assert (snapshot_dir / 'groups.json').is_file()


def test_oda_sync_reads_latest_snapshot(tmp_path):
    session = MagicMock()
    settings = Settings(STORAGE_DIR=tmp_path, ODA_API_URL='')
    payload = [
        {
            'group': {
                'id': 'oda-1',
                'dgpId': 'dgp-1',
                'nome': 'Grupo Snapshot',
                'instituicoes': [{'sigla': 'UESC', 'nome': 'UESC'}],
            },
            'leaders': [{'name': 'Líder 1', 'lattes_id': '1111222233334444'}],
        }
    ]
    RawSnapshotWriter(settings.raw_dir, 'oda').write(
        {'groups.json': json.dumps(payload)},
        record_count=1,
    )

    with patch(
        'simcc_etl.jobs.sync.oda_groups._save_groups_to_database',
        return_value=(1, 0),
    ) as save_mock:
        stats = run(session, settings=settings)

    assert (stats.found, stats.succeeded, stats.failed) == (1, 1, 0)
    assert stats.reference_at is not None
    saved_records = save_mock.call_args.args[1]
    assert len(saved_records) == 1
    assert saved_records[0]['name'] == 'Grupo Snapshot'


def test_run_raises_on_oda_http_502(tmp_path):
    session = MagicMock()
    settings = Settings(STORAGE_DIR=tmp_path)
    transport = httpx.MockTransport(
        lambda request: httpx.Response(502, request=request)
    )
    orig_client = httpx.AsyncClient

    def _mock_client(**kwargs):
        kwargs['transport'] = transport
        return orig_client(**kwargs)

    with (
        patch(
            'simcc_etl.clients.oda.httpx.AsyncClient',
            side_effect=_mock_client,
        ),
        pytest.raises(httpx.HTTPStatusError),
    ):
        run(session, settings=settings)


def test_run_raises_on_oda_connection_error(tmp_path):
    session = MagicMock()
    settings = Settings(STORAGE_DIR=tmp_path)

    def _raise_connect_error(request):
        raise httpx.ConnectError('connection refused', request=request)

    transport = httpx.MockTransport(_raise_connect_error)
    orig_client = httpx.AsyncClient

    def _mock_client(**kwargs):
        kwargs['transport'] = transport
        return orig_client(**kwargs)

    with (
        patch(
            'simcc_etl.clients.oda.httpx.AsyncClient',
            side_effect=_mock_client,
        ),
        pytest.raises(httpx.ConnectError),
    ):
        run(session, settings=settings)


def test_deduplicate_records_prefers_certified_and_latest_year():
    records = [
        {
            'dgp_id': 'dgp-1',
            'name': 'Grupo Dup',
            'institution_acronym': 'UEFS',
            'situation': 'EM_PREENCHIMENTO',
            'year': 2024,
        },
        {
            'dgp_id': 'dgp-2',
            'name': 'Grupo Dup',
            'institution_acronym': 'UEFS',
            'situation': 'CERTIFICADO',
            'year': 2015,
        },
        {
            'dgp_id': 'dgp-3',
            'name': 'Grupo Sem Inst',
            'institution_acronym': None,
            'situation': 'CERTIFICADO',
            'year': 2020,
        },
    ]

    deduped = _deduplicate_records(records)
    assert len(deduped) == 2
    assert {r['dgp_id'] for r in deduped} == {'dgp-2', 'dgp-3'}


def test_save_groups_to_database_falls_back_on_name_institution_conflict():
    session = MagicMock()
    res_mock = MagicMock()
    res_mock.mappings.return_value.all.return_value = []

    fallback_mock = MagicMock()
    fallback_mock.mappings.return_value.first.return_value = {
        'id': 'uuid-group-1'
    }

    session.execute.side_effect = [
        res_mock,
        IntegrityError(
            'dup', {}, Exception('uq_research_group_name_institution')
        ),
        fallback_mock,
    ]

    records = [
        {
            'oda_id': 'oda-1',
            'dgp_id': 'dgp-new',
            'name': 'Grupo Existente',
            'area': 'Agronomia',
            'year': 2020,
            'situation': 'CERTIFICADO',
            'institution_acronym': 'UEFS',
            'institution_name': 'UEFS',
            'leaders': [],
        }
    ]

    succeeded, failed = _save_groups_to_database(session, records)
    assert succeeded == 1
    assert failed == 0
    assert session.commit.called
    upsert_stmt, upsert_params = session.execute.call_args_list[1].args
    assert 'ON CONFLICT (id)' in str(upsert_stmt)
    assert upsert_params['id'] == 'oda-1'


def test_save_groups_to_database_uses_none_id_when_oda_id_empty():
    session = MagicMock()
    res_mock = MagicMock()
    res_mock.mappings.return_value.all.return_value = []

    upsert_mock = MagicMock()
    upsert_mock.mappings.return_value.first.return_value = {
        'id': 'generated-uuid'
    }
    session.execute.side_effect = [res_mock, upsert_mock]

    records = [
        {
            'oda_id': '',
            'dgp_id': 'dgp-1',
            'name': 'Grupo Sem ODA ID',
            'area': 'Computação',
            'year': 2021,
            'institution_acronym': 'UESC',
            'institution_name': 'Universidade Estadual',
            'leaders': [],
        }
    ]

    succeeded, failed = _save_groups_to_database(session, records)
    assert succeeded == 1
    assert failed == 0
    _, upsert_params = session.execute.call_args_list[1].args
    assert upsert_params['id'] is None
