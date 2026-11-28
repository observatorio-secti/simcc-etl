"""Integração do vínculo de docentes com as duas chaves possíveis."""

from datetime import datetime, timezone

import pytest
import sqlalchemy as sa
from sqlalchemy.orm import Session

pytest.importorskip('testcontainers.postgres')
from testcontainers.postgres import PostgresContainer  # noqa: E402

from simcc_etl.core.settings import Settings  # noqa: E402
from simcc_etl.jobs.reference.capes_researchers import run  # noqa: E402

pytestmark = pytest.mark.integration

SCHEMA_SQL = """
CREATE TABLE public.researcher (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name varchar NOT NULL
);
CREATE TABLE public.graduate_program (
    graduate_program_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code varchar
);
CREATE TABLE public.graduate_program_researcher (
    graduate_program_id uuid NOT NULL
        REFERENCES public.graduate_program (graduate_program_id)
        ON UPDATE CASCADE ON DELETE CASCADE,
    researcher_id uuid NOT NULL REFERENCES public.researcher (id)
        ON UPDATE CASCADE ON DELETE CASCADE,
    year integer,
    type_ varchar,
    tag varchar,
    {key}
);
INSERT INTO public.researcher (name) VALUES ('Maria da Silva');
INSERT INTO public.graduate_program (code) VALUES ('28008014002P6');
"""


UNIQUE_WITH_YEAR = 'UNIQUE (graduate_program_id, researcher_id, year)'
LEGACY_PK = 'PRIMARY KEY (graduate_program_id, researcher_id)'


@pytest.fixture(scope='module')
def pg_engine():
    with PostgresContainer('pgvector/pgvector:pg17', driver='psycopg') as pg:
        engine = sa.create_engine(pg.get_connection_url())
        yield engine
        engine.dispose()


def _write_seed(settings: Settings, category: str) -> None:
    settings.seed_dir.mkdir(parents=True, exist_ok=True)
    (settings.seed_dir / 'program_researchers.csv').write_text(
        'nome,id do programa,categoria\n'
        f'Maria da Silva,28008014002P6,{category}\n',
        encoding='utf-8',
    )


@pytest.mark.parametrize(
    ('key', 'keeps_previous_year'),
    [(UNIQUE_WITH_YEAR, True), (LEGACY_PK, False)],
)
def test_upsert_works_with_both_table_keys(
    pg_engine, tmp_path, key, keeps_previous_year
):
    settings = Settings(STORAGE_DIR=tmp_path)
    current_year = datetime.now(timezone.utc).year
    with pg_engine.begin() as conn:
        conn.execute(sa.text('DROP SCHEMA public CASCADE'))
        conn.execute(sa.text('CREATE SCHEMA public'))
        conn.execute(sa.text(SCHEMA_SQL.format(key=key)))
        conn.execute(
            sa.text(
                'INSERT INTO public.graduate_program_researcher '
                '(graduate_program_id, researcher_id, year, type_) '
                "SELECT graduate_program_id, id, :year, 'COLABORADOR' "
                'FROM public.graduate_program, public.researcher'
            ),
            {'year': current_year - 1},
        )

    with Session(pg_engine) as session:
        for category in ('COLABORADOR', 'PERMANENTE'):
            _write_seed(settings, category)
            stats = run(session, settings=settings)
            assert (stats.succeeded, stats.failed) == (1, 0)

        rows = session.execute(
            sa.text(
                'SELECT year, type_ FROM public.graduate_program_researcher '
                'ORDER BY year'
            )
        ).all()

    expected = [(current_year, 'PERMANENTE')]
    if keeps_previous_year:
        expected.insert(0, (current_year - 1, 'COLABORADOR'))
    assert [tuple(r) for r in rows] == expected
