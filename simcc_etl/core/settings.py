from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file='.env',
        env_file_encoding='utf-8',
        extra='ignore',
    )

    # Database URLs (psycopg v3)
    WRITE_DATABASE_URL: str = (
        'postgresql+psycopg://postgres:postgres@localhost:5432/simcc_write'
    )
    READ_DATABASE_URL: str = (
        'postgresql+psycopg://postgres:postgres@localhost:5432/simcc'
    )

    # Banco próprio do ETL (estado de execuções e consistência). Se vazio,
    # usa SQLite em DATA_DIR/simcc_etl.db. O Postgres do SIMCC só recebe
    # dados; o ETL não cria nem altera tabelas nele.
    ETL_DATABASE_URL: str | None = None

    # Redis URL
    REDIS_URL: str = 'redis://localhost:6379/0'

    # Security
    ETL_API_KEY: str = 'simcc-etl-secret-key'
    ADMIN_SERVICE_TOKEN: str = ''
    ADMIN_API_URL: str = 'http://localhost:8009'

    # Concurrency / Performance
    SOAP_MAX_WORKERS: int = 16

    # Apache Hop Server (container long-lived; ver serviço `hop` no compose)
    HOP_SERVER_URL: str = 'http://localhost:8080'
    HOP_SERVER_USER: str = 'cluster'
    HOP_SERVER_PASSWORD: str = 'cluster'
    # Tempo máximo (s) de uma execução síncrona de workflow (Index.hwf é
    # longo: o padrão cobre algumas horas).
    HOP_SERVER_TIMEOUT: float = 6 * 60 * 60
    HOP_WRITE_JDBC_URL: str = 'jdbc:postgresql://write_db:5432/simcc_write?user=postgres&password=postgres'
    HOP_ADMIN_JDBC_URL: str = (
        'jdbc:postgresql://admin_db:5432/db?user=db_user&password=db_password'
    )

    # Paths
    STORAGE_DIR: Path = Path('storage')
    LOG_DIR: Path = Path('logs')
    DATA_DIR: Path = Path('data')

    @property
    def etl_database_url(self) -> str:
        if self.ETL_DATABASE_URL:
            return self.ETL_DATABASE_URL
        return f'sqlite:///{self.DATA_DIR / "simcc_etl.db"}'

    @property
    def locks_dir(self) -> Path:
        return self.DATA_DIR / 'locks'

    # External APIs
    ALTERNATIVE_CNPQ_SERVICE: bool = True
    CNPQ_PROXY_URL: str = 'https://iapos-api.senaicimatec.com.br'
    CHECK_LATTES_LAST_UPDATE: bool = True
    OPENALEX_API_KEY: str | None = None
    OPENALEX_BATCH_COMMIT_SIZE: int = 50
    OPENAI_API_KEY: str | None = None
    OPENAI_MODEL: str = 'gpt-4o-mini'

    # Open DGP API (ODA) - Grupos de Pesquisa
    ODA_API_URL: str = 'https://observatoriocti.secti.ba.gov.br/oda/v1'

    # Laboratórios (UESC / VIP)
    LABS_API_URL: str = 'https://vip.uesc.br/list_labs_json'

    @property
    def xml_current_path(self) -> Path:
        return self.STORAGE_DIR / 'xml' / 'current'

    @property
    def xml_run_path(self) -> Path:
        return self.STORAGE_DIR / 'xml' / 'run_current'

    @property
    def xml_hop_input_path(self) -> Path:
        """Pasta fixa lida pelo Hop Server (montada em datasets/lattes_xml)."""
        return self.STORAGE_DIR / 'xml' / 'hop_input'

    @property
    def metadata_dir(self) -> Path:
        """Pasta para cache/snapshots de metadados exportados pelo admin."""
        return self.STORAGE_DIR / 'metadata'

    @property
    def raw_dir(self) -> Path:
        """Pasta para dados brutos coletados por scrapers."""
        return self.STORAGE_DIR / 'raw'

    @property
    def seed_dir(self) -> Path:
        return self.STORAGE_DIR / 'seed'

    @property
    def seed_researchers_dir(self) -> Path:
        """Pasta com CSVs de metadados de pesquisadores por instituição."""
        return self.seed_dir / 'researchers'
