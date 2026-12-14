from unittest.mock import MagicMock, patch

from simcc_etl.jobs.reference.capes_programs import (
    UPSERT_SQL,
    build_program_and_institutions,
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
    prog_rows = MagicMock()
    prog_rows.mappings.return_value.all.return_value = [
        {'id': 'pg-uuid-1', 'code': '28001010083P5'}
    ]
    session = MagicMock()
    session.execute.side_effect = [
        acronyms,
        names,
        MagicMock(),
        MagicMock(),
        prog_rows,
        MagicMock(),
        MagicMock(),
    ]
    settings_mock = MagicMock()
    settings_mock.seed_dir = tmp_path
    settings_mock.raw_dir = tmp_path / 'raw'

    stats = run_programs(session, settings=settings_mock)

    assert (stats.found, stats.succeeded, stats.failed) == (2, 1, 1)
    upsert_call = next(
        c
        for c in session.execute.call_args_list
        if 'INSERT INTO public.graduate_program ' in str(c.args[0])
    )
    assert [p['code'] for p in upsert_call.args[1]] == ['28001010083P5']
    inst_upsert_call = session.execute.call_args_list[-1]
    assert 'INSERT INTO public.graduate_program_institution' in str(
        inst_upsert_call.args[0]
    )
    assert inst_upsert_call.args[1][0]['is_headquarters'] is True
    session.commit.assert_called_once()


def test_build_program_and_institutions_accepts_external_hq_with_partner():
    row = _program_row(**{
        'Sigla IES': 'FIOCRUZ',
        'Nome IES': 'FUNDACAO OSWALDO CRUZ',
        'Código da IES': '100',
        'Programa em Forma Associativa': 'Sim',
    })
    scraped = [
        {
            'ies_code': '100',
            'name': 'FUNDACAO OSWALDO CRUZ',
            'acronym': 'FIOCRUZ',
            'is_headquarters': True,
            'email': 'rede@fiocruz.br',
            'phone': '(21) 11112222',
            'site': 'https://fiocruz.br',
        },
        {
            'ies_code': '578',
            'name': 'UNIVERSIDADE FEDERAL DA BAHIA',
            'acronym': 'UFBA',
            'is_headquarters': False,
            'email': 'ppg@ufba.br',
            'phone': '(71) 32837287',
            'site': 'https://ufba.br',
        },
        {
            'ies_code': '1955',
            'name': 'LNCC',
            'acronym': 'LNCC',
            'is_headquarters': False,
            'email': None,
            'phone': None,
            'site': None,
        },
    ]

    data, insts, err = build_program_and_institutions(
        row, {'ufba': 'ufba-uuid'}, {}, scraped
    )

    assert err is None
    assert data is not None
    assert data['institution_id'] is None
    assert data['is_associative'] is True
    assert len(insts) == 3
    assert insts[0]['is_headquarters'] is True
    assert insts[0]['institution_id'] is None
    assert insts[1]['institution_id'] == 'ufba-uuid'
    assert insts[1]['phone'] == '(71) 32837287'
    assert insts[2]['institution_id'] is None


def test_run_researchers_upserts_by_pair(tmp_path):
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
        {'id': 'res-1', 'name': 'Maria Silva', 'lattes_id': None},
        {'id': 'res-2', 'name': 'Joao Souza', 'lattes_id': None},
    ]
    ri_exec = MagicMock()
    ri_exec.mappings.return_value.all.return_value = []
    prog_exec = MagicMock()
    prog_exec.mappings.return_value.all.return_value = [
        {
            'id': 'pg-1',
            'code': '31001017001P0',
            'institution_id': 'inst-1',
        },
    ]
    gpi_exec = MagicMock()
    gpi_exec.mappings.return_value.all.return_value = []
    session = MagicMock()
    session.execute.side_effect = [
        res_exec,
        ri_exec,
        prog_exec,
        gpi_exec,
        MagicMock(),
        MagicMock(),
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

    # Todos os 3 docentes distintos (inclusive Desconhecido) vão para members
    assert stats.found == 4
    assert stats.succeeded == 3
    assert stats.failed == 0

    member_call, insert_call, update_call = session.execute.call_args_list[-3:]
    assert 'INSERT INTO public.graduate_program_member' in str(
        member_call.args[0]
    )
    assert len(member_call.args[1]) == 3
    unknown_member = next(
        m for m in member_call.args[1] if m['name'] == 'Desconhecido'
    )
    assert unknown_member['researcher_id'] is None
    assert unknown_member['category'] == 'PERMANENTE'

    assert 'WHERE NOT EXISTS' in str(insert_call.args[0])
    assert 'year' not in str(insert_call.args[0])
    assert 'UPDATE public.graduate_program_researcher' in str(
        update_call.args[0]
    )
    assert update_call.args[1] == insert_call.args[1]
    assert insert_call.args[1] == [
        {
            'graduate_program_id': 'pg-1',
            'researcher_id': 'res-1',
            'type_': 'PERMANENTE',
        },
        {
            'graduate_program_id': 'pg-1',
            'researcher_id': 'res-2',
            'type_': 'COLABORADOR',
        },
    ]
    session.commit.assert_called_once()


def test_run_researchers_disambiguates_homonyms_by_institution(tmp_path):
    csv_path = tmp_path / 'program_researchers.csv'
    csv_path.write_text(
        'nome,id do programa,categoria\n'
        'Ana Costa,31001017001P0,PERMANENTE\n'
        'Carlos Lima,31001017001P0,COLABORADOR\n',
        encoding='utf-8',
    )

    res_exec = MagicMock()
    res_exec.mappings.return_value.all.return_value = [
        {'id': 'ana-ufba', 'name': 'Ana Costa', 'lattes_id': None},
        {'id': 'ana-usp', 'name': 'Ana Costa', 'lattes_id': None},
        {'id': 'carlos-1', 'name': 'Carlos Lima', 'lattes_id': None},
        {'id': 'carlos-2', 'name': 'Carlos Lima', 'lattes_id': None},
    ]
    ri_exec = MagicMock()
    ri_exec.mappings.return_value.all.return_value = [
        {'researcher_id': 'ana-ufba', 'institution_id': 'ufba-id'},
        {'researcher_id': 'ana-usp', 'institution_id': 'usp-id'},
    ]
    prog_exec = MagicMock()
    prog_exec.mappings.return_value.all.return_value = [
        {'id': 'pg-1', 'code': '31001017001P0', 'institution_id': None},
    ]
    gpi_exec = MagicMock()
    gpi_exec.mappings.return_value.all.return_value = [
        {'pid': 'pg-1', 'inst_id': 'ufba-id'},
    ]
    session = MagicMock()
    session.execute.side_effect = [
        res_exec,
        ri_exec,
        prog_exec,
        gpi_exec,
        MagicMock(),
        MagicMock(),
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

    assert stats.succeeded == 2
    member_call, insert_call, _ = session.execute.call_args_list[-3:]
    by_name = {m['name']: m for m in member_call.args[1]}
    assert by_name['Ana Costa']['researcher_id'] == 'ana-ufba'
    assert by_name['Carlos Lima']['researcher_id'] is None
    assert insert_call.args[1] == [
        {
            'graduate_program_id': 'pg-1',
            'researcher_id': 'ana-ufba',
            'type_': 'PERMANENTE',
        }
    ]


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
