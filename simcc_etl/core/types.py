from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class RoutineKind(StrEnum):
    """Tipo de rotina executável pelo ETL."""

    JOB = 'job'
    SCRAPER = 'scraper'


class ScheduleCadence(StrEnum):
    """Cadência de agendamento de uma rotina."""

    DAILY = 'daily'
    MONTHLY = 'monthly'
    SEMIANNUAL = 'semiannual'
    MANUAL = 'manual'


class RoutineCategory(StrEnum):
    """Categorias fechadas de rotinas para exibição no console."""

    COLLECTION = 'collection'
    SCRAPING = 'scraping'
    PROCESSING = 'processing'
    CONSOLIDATION = 'consolidation'
    INDICATORS = 'indicators'
    INTEGRATION = 'integration'


@dataclass(slots=True)
class Stats:
    found: int = 0
    succeeded: int = 0
    failed: int = 0
    reference_at: datetime | None = None
