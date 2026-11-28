from collections.abc import Generator
from typing import Annotated

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy.orm import Session

from simcc_etl.core.database import get_etl_session
from simcc_etl.core.settings import Settings


def get_db() -> Generator[Session, None, None]:
    """Sessão do banco próprio do ETL (etl_runs, consistency_reports)."""
    session = get_etl_session()
    try:
        yield session
    finally:
        session.close()


DbSession = Annotated[Session, Depends(get_db)]


def verify_api_key(
    x_etl_api_key: Annotated[str | None, Header()] = None,
) -> None:
    settings = Settings()
    if not x_etl_api_key or x_etl_api_key != settings.ETL_API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail='Invalid or missing X-ETL-API-Key',
        )
