from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from simcc_etl.jobs.reference.capes_programs import (
    UPSERT_SQL,
    get_institutions_mapping,
    process_program_row,
)
from simcc_etl.jobs.reference.capes_programs import run as run_programs
from simcc_etl.jobs.reference.capes_researchers import (
    run as run_researchers,
)


def test_get_institutions_mapping_requires_acronym():
    session = MagicMock()
    session.execute.return_value.mappings.return_value.all.return_value = [
        {
            'id': 'inst-1',
            'name': 'Universidade Estadual de Feira de Santana',
            'acronym': 'UEFS',
        },
        {
            'id': 'inst-2',
            'name': (
                'PONTIFÍCIA UNIVERSIDADE CATÓLICA DE MINAS GERAIS (PUC Minas)'
            ),
            'acronym': 'PUC Minas',
        },
        {
            'id': 'inst-3',
            'name': (
                'INSTITUTO FEDERAL DE EDUCAÇÃO, '
                'CIÊNCIA E TECNOLOGIA DA BAHIA (IFBA)'
            ),
            'acronym': 'IFBA',
        },
    ]

    result = get_institutions_mapping(session)

    sql_arg = str(session.execute.call_args[0][0])
    assert 'acronym IS NOT NULL' in sql_arg
    assert "TRIM(acronym) <> ''" in sql_arg
    assert result['universidade estadual de feira de santana'] == 'inst-1'
    assert (
        result['pontificia universidade catolica de minas gerais'] == 'inst-2'
    )
    assert (
        result['pontificia universidade catolica de minas gerais (puc minas)']
        == 'inst-2'
    )
    assert (
        result['instituto federal de educacao, ciencia e tecnologia da bahia']
        == 'inst-3'
    )
    assert (
        result[
            'instituto federal de educacao, '
            'ciencia e tecnologia da bahia (ifba)'
        ]
        == 'inst-3'
    )


def _program_row(**overrides):
    row = {
        'Código Programa': '28001010083P5',
        'Nome do programa': 'DIFUSÃO DO CONHECIMENTO',
        'Área de Avaliação': 'INTERDISCIPLINAR',
        'Nome Modalidade': 'ACADÊMICO',
        'Grau acadêmico Atual do PPG': 'Mestrado/Doutorado',
        'Situação Programa': 'EM FUNCIONAMENTO',
        'E-mail do programa': 'ppg@ufba.br',
        'URL do programa': 'https://ppg.ufba.br',
        'Sigla IES': 'UFBA',
        'Nome IES': 'UNIVERSIDADE FEDERAL DA BAHIA',
        'Código da IES': '4354',
        'Município do Programa': 'Salvador',
        'UF do Programa': 'BA',
    }
    row.update(overrides)
    return row


def test_process_program_row_ignored_situacao():
    row = _program_row(**{'Situação Programa': 'EM PROJETO'})
    data, err = process_program_row(row, {'ufba': 'ufba-uuid'}, {})
    assert data is None
    assert 'Ignorado' in str(err)


def test_process_program_row_non_partner_institution():
    row = _program_row(**{'Sigla IES': 'UFPE', 'Nome IES': 'UFPE'})
    data, err = process_program_row(row, {'ufba': 'ufba-uuid'}, {})
    assert data is None
    assert 'não parceira' in str(err)


def test_process_program_row_matches_by_acronym():
    data, err = process_program_row(_program_row(), {'ufba': 'ufba-uuid'}, {})
    assert err is None
    assert data == {
        'code': '28001010083P5',
        'name': 'DIFUSÃO DO CONHECIMENTO',
        'area': 'INTERDISCIPLINAR',
        'modality': 'ACADÊMICO',
        'type': 'Mestrado/Doutorado',
        'institution_id': 'ufba-uuid',
        'state': 'BA',
        'city': 'Salvador',
        'visible': True,
        'site': 'https://ppg.ufba.br',
        'email': 'ppg@ufba.br',
    }


def test_process_program_row_falls_back_to_name_and_professional():
    row = _program_row(**{
        'Sigla IES': 'OUTRA',
        'Nome Modalidade': 'PROFISSIONAL',
        'E-mail do programa': '',
    })
    data, err = process_program_row(
        row, {}, {'universidade federal da bahia': 'ufba-uuid'}
    )
    assert err is None
    assert data is not None
    assert data['institution_id'] == 'ufba-uuid'
    assert data['modality'] == 'PROFISSIONAL'
    assert data['email'] is None


def test_upsert_prefers_new_values_and_keeps_missing_columns():
    sql = str(UPSERT_SQL)
    assert 'coordinator' not in sql, (
        'colunas ausentes no CSV não devem ser tocadas'
    )
    assert (
        'site = COALESCE(EXCLUDED.site, public.graduate_program.site)' in sql
    )


def test_run_programs_reads_sucupira_csv(tmp_path):
    csv_path = tmp_path / 'programs.csv'
    header = ','.join(_program_row().keys())
    csv_path.write_text(
        '# Data da Exportação: 28/11/2026\n'
        + header
        + '\n'
        + ','.join(_program_row().values())
        + '\n'
        + ','.join(_program_row(**{'Sigla IES': 'UFPE'}).values())
        + '\n',
        encoding='utf-8',
    )
    acronyms = MagicMock()
    acronyms.mappings.return_value.all.return_value = [
        {'id': 'ufba-uuid', 'acronym': 'UFBA'}
    ]
    names = MagicMock()
    names.mappings.return_value.all.return_value = []
    session = MagicMock()
    session.execute.side_effect = [acronyms, names, MagicMock(), MagicMock()]
    settings_mock = MagicMock()
    settings_mock.seed_dir = tmp_path
    settings_mock.raw_dir = tmp_path / 'raw'

    stats = run_programs(session, settings=settings_mock)

    assert (stats.found, stats.succeeded, stats.failed) == (2, 1, 1)
    upserted = session.execute.call_args_list[-1].args[1]
    assert [p['code'] for p in upserted] == ['28001010083P5']
    session.commit.assert_called_once()


def test_run_researchers_inserts_only_current_year(tmp_path):
    csv_path = tmp_path / 'program_researchers.csv'
    csv_path.write_text(
        'nome,id do programa,categoria\n'
        'Maria Silva,31001017001P0,COLABORADOR\n'
        'Maria Silva,31001017001P0,PERMANENTE\n'
        'Joao Souza,31001017001P0,COLABORADOR\n'
        'Desconhecido,31001017001P0,PERMANENTE\n',
        encoding='utf-8',
    )

    res_exec = MagicMock()
    res_exec.mappings.return_value.all.return_value = [
        {'id': 'res-1', 'name': 'Maria Silva'},
        {'id': 'res-2', 'name': 'Joao Souza'},
    ]
    prog_exec = MagicMock()
    prog_exec.mappings.return_value.all.return_value = [
        {'id': 'pg-1', 'code': '31001017001P0'},
    ]
    session = MagicMock()
    session.execute.side_effect = [
        res_exec,
        prog_exec,
        MagicMock(),
        MagicMock(),
    ]

    settings_mock = MagicMock()
    settings_mock.seed_dir = tmp_path
    settings_mock.raw_dir = tmp_path / 'raw'

    with patch(
        'simcc_etl.jobs.reference.capes_researchers.Settings',
        return_value=settings_mock,
    ):
        stats = run_researchers(session)

    expected_year = datetime.now(timezone.utc).year
    assert stats.found == 4
    assert stats.succeeded == 2
    assert stats.failed == 1

    insert_call, update_call = session.execute.call_args_list[-2:]
    assert 'ON CONFLICT DO NOTHING' in str(insert_call.args[0])
    assert 'UPDATE public.graduate_program_researcher' in str(
        update_call.args[0]
    )
    assert update_call.args[1] == insert_call.args[1]
    assert all(
        'DROP CONSTRAINT' not in str(c.args[0])
        for c in session.execute.call_args_list
    )
    inserted_records = insert_call.args[1]
    assert inserted_records == [
        {
            'graduate_program_id': 'pg-1',
            'researcher_id': 'res-1',
            'year': expected_year,
            'type_': 'PERMANENTE',
        },
        {
            'graduate_program_id': 'pg-1',
            'researcher_id': 'res-2',
            'year': expected_year,
            'type_': 'COLABORADOR',
        },
    ]
    session.commit.assert_called_once()


def test_run_researchers_missing_csv(tmp_path):
    session = MagicMock()
    settings_mock = MagicMock()
    settings_mock.seed_dir = tmp_path
    settings_mock.raw_dir = tmp_path / 'raw'

    with patch(
        'simcc_etl.jobs.reference.capes_researchers.Settings',
        return_value=settings_mock,
    ):
        stats = run_researchers(session)

    assert stats.found == 0
    assert stats.succeeded == 0
    assert stats.failed == 0
    session.execute.assert_not_called()
