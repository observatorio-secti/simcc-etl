import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from simcc_etl.api.routers import (
    consistency_router,
    dashboard_router,
    etl_router,
)
from simcc_etl.core.database import create_etl_tables
from simcc_etl.core.logging import configure_logging
from simcc_etl.orchestration.registry import register_all_routines


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.umask(0o022)
    register_all_routines()
    configure_logging()
    try:
        create_etl_tables()
    except Exception:
        pass
    yield


app = FastAPI(
    title='SimCC ETL Service',
    description='Pipeline de ETL desacoplado do SIMCC',
    version='0.1.0',
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=['*'],
    allow_credentials=True,
    allow_methods=['*'],
    allow_headers=['*'],
)

app.include_router(dashboard_router)
app.include_router(etl_router)
app.include_router(consistency_router)


@app.get('/', include_in_schema=False)
def root_redirect():
    return RedirectResponse(url='/docs')


@app.get('/health', tags=['Health'])
def health_check():
    return {'status': 'ok'}
