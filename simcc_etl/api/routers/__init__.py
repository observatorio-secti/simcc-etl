from simcc_etl.api.routers.consistency import consistency_router
from simcc_etl.api.routers.dashboard import dashboard_router
from simcc_etl.api.routers.etl import router as etl_router

__all__ = [
    'consistency_router',
    'dashboard_router',
    'etl_router',
]
