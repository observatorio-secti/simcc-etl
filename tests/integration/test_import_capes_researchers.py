"""Integração do vínculo de docentes com os schemas antigo e novo."""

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
    {year_column}
    type_ varchar,
    tag varchar,
    {key}
);
INSERT INTO public.researcher (name) VALUES ('Maria da Silva');
INSERT INTO public.graduate_program (code) VALUES ('28008014002P6');
"""

PAIR_PK = 'PRIMARY KEY (graduate_program_id, researcher_id)'

# (coluna year, chave, ano do vínculo preexistente ou None)
SCHEMAS = {
    'antigo_unique_com_year': (
        'year integer,',
        'UNIQUE (graduate_program_id, researcher_id, year)',
        2025,
    ),
    'antigo_pk_no_par': ('year integer,', PAIR_PK, 2025),
    'novo_sem_year': ('', PAIR_PK, None),
}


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


def _reset_schema(conn, year_column: str, key: str) -> None:
    conn.execute(sa.text('DROP SCHEMA public CASCADE'))
    conn.execute(sa.text('CREATE SCHEMA public'))
    conn.execute(sa.text(SCHEMA_SQL.format(year_column=year_column, key=key)))


@pytest.mark.parametrize('schema', list(SCHEMAS))
@pytest.mark.parametrize('preexisting', [True, False])
def test_upsert_keeps_one_row_per_pair(
    pg_engine, tmp_path, schema, preexisting
):
    year_column, key, year = SCHEMAS[schema]
    settings = Settings(STORAGE_DIR=tmp_path)
    with pg_engine.begin() as conn:
        _reset_schema(conn, year_column, key)
        if preexisting:
            columns = '(graduate_program_id, researcher_id, type_'
            values = "graduate_program_id, id, 'COLABORADOR'"
            if year is not None:
                columns += ', year'
                values += f', {year}'
            conn.execute(
                sa.text(
                    'INSERT INTO public.graduate_program_researcher '
                    f'{columns}) SELECT {values} '
                    'FROM public.graduate_program, public.researcher'
                )
            )

    with Session(pg_engine) as session:
        for category in ('COLABORADOR', 'PERMANENTE', 'PERMANENTE'):
            _write_seed(settings, category)
            stats = run(session, settings=settings)
            assert (stats.succeeded, stats.failed) == (1, 0)

        rows = session.execute(
            sa.text('SELECT type_ FROM public.graduate_program_researcher')
        ).all()

    assert [tuple(r) for r in rows] == [('PERMANENTE',)]
