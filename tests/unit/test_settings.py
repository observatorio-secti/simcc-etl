from pathlib import Path

from simcc_etl.core.settings import Settings


def test_settings_defaults():
    settings = Settings()
    assert '5432' in settings.WRITE_DATABASE_URL
    assert '5432' in settings.READ_DATABASE_URL
    assert settings.metadata_dir == Path('storage/metadata')
    assert settings.raw_dir == Path('storage/raw')
    assert settings.xml_current_path == Path('storage/xml/current')
    assert settings.xml_run_path == Path('storage/xml/run_current')
    assert settings.SOAP_MAX_WORKERS == 16
    assert settings.CHECK_LATTES_LAST_UPDATE is True
    assert settings.OPENALEX_BATCH_COMMIT_SIZE == 50
    assert settings.OPENAI_API_KEY is None
    assert settings.OPENAI_MODEL == 'gpt-4o-mini'
    assert not hasattr(settings, 'ODA_SYNC_INTERVAL_DAYS')
