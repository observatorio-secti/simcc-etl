from simcc_etl.clients.admin_api import AdminApiClient, ResearcherTarget
from simcc_etl.clients.cnpq_soap import (
    CnpqSoapClient,
    download_lattes_zip,
    fetch_lattes_10_id,
    fetch_lattes_last_update,
)
from simcc_etl.clients.hop_server import HopServerClient, HopServerError
from simcc_etl.clients.labs import LabsClient, fetch_labs, load_labs_from_file
from simcc_etl.clients.oda import OdaClient, fetch_groups, fetch_leaders
from simcc_etl.clients.openalex import OpenAlexClient, get_or_fetch_payload

__all__ = [
    'AdminApiClient',
    'CnpqSoapClient',
    'HopServerClient',
    'HopServerError',
    'LabsClient',
    'OdaClient',
    'OpenAlexClient',
    'ResearcherTarget',
    'download_lattes_zip',
    'fetch_groups',
    'fetch_labs',
    'fetch_lattes_10_id',
    'fetch_lattes_last_update',
    'fetch_leaders',
    'get_or_fetch_payload',
    'load_labs_from_file',
]
