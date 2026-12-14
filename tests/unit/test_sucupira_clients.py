from unittest.mock import MagicMock
from urllib.parse import parse_qs

import httpx
import pytest

from simcc_etl.clients import sucupira, sucupira_legado
from simcc_etl.scrapers import capes
from simcc_etl.scrapers.capes import partner_targets

# -- novo Sucupira --


def test_parse_programs_csv_reads_export_date_and_rows():
    content = (
        '﻿# Data da Exportação: 28/11/2026\n'
        'Código Programa,Sigla IES\n'
        '28001010083P5,UFBA\n'
    ).encode('utf-8')

    export_date, rows = sucupira.parse_programs_csv(content)

    assert export_date == '28/11/2026'
    assert rows == [{'Código Programa': '28001010083P5', 'Sigla IES': 'UFBA'}]


def test_download_programs_csv_retries_on_gateway_timeout():
    calls = {'csv': 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == '/programas':
            return httpx.Response(200, text='<html></html>')
        calls['csv'] += 1
        if calls['csv'] == 1:
            return httpx.Response(504, text='timeout')
        return httpx.Response(200, content=b'# Data\nA\n1\n')

    client = httpx.Client(
        base_url=sucupira.BASE_URL, transport=httpx.MockTransport(handler)
    )
    content = sucupira.download_programs_csv(client, backoff_s=0)

    assert content == b'# Data\nA\n1\n'
    assert calls['csv'] == 2


def test_download_programs_csv_does_not_retry_client_errors():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == '/programas':
            return httpx.Response(200)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(httpx.HTTPStatusError):
        sucupira.download_programs_csv(client, backoff_s=0)


def test_find_program_id_and_extract_institutions():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == '/programas':
            return httpx.Response(200)
        if request.url.path == '/api/data/online/ppg':
            return httpx.Response(
                200,
                json={
                    'content': [
                        {'codigo': '28001010064P0', 'idPrograma': 203573}
                    ]
                },
            )
        if request.url.path == '/api/data/online/ppg/203573':
            return httpx.Response(
                200,
                json={
                    'online': {
                        'instituicoes': [
                            {
                                'idIes': 4354,
                                'nomeIes': 'UNIVERSIDADE FEDERAL DA BAHIA',
                                'siglaIes': 'UFBA',
                                'principal': 1,
                                'contatoEmail': 'dmmdc@ufba.br',
                                'telDdd': '71 ',
                                'telNumero': '32837287',
                                'contatoUrl': 'http://ufba.br',
                            },
                            {
                                'idIes': 3870,
                                'nomeIes': 'UNIVERSIDADE DO ESTADO DA BAHIA',
                                'siglaIes': 'UNEB',
                                'principal': 0,
                                'contatoEmail': 'dmmdc@ufba.br',
                                'telDdd': '71',
                                'telNumero': '36345370',
                                'contatoUrl': 'http://uneb.br',
                            },
                        ]
                    }
                },
            )
        return httpx.Response(404)

    client = httpx.Client(
        base_url=sucupira.BASE_URL, transport=httpx.MockTransport(handler)
    )
    prog_id = sucupira.find_program_id(
        '28001010064P0', client=client, backoff_s=0
    )
    assert prog_id == 203573
    detail = sucupira.fetch_program_detail(prog_id, client=client, backoff_s=0)
    insts = sucupira.extract_program_institutions(detail)
    assert len(insts) == 2
    assert insts[0]['acronym'] == 'UFBA'
    assert insts[0]['is_headquarters'] is True
    assert insts[0]['phone'] == '(71) 32837287'
    assert insts[1]['acronym'] == 'UNEB'
    assert insts[1]['is_headquarters'] is False


def test_partner_targets_includes_associative_partner():
    programs = [
        {
            'Código Programa': '99001010001P0',
            'Situação Programa': 'EM FUNCIONAMENTO',
            'Sigla IES': 'FIOCRUZ',
            'Nome IES': 'FIOCRUZ',
            'Código da IES': '100',
        }
    ]
    assoc = {
        '99001010001P0': [
            {
                'ies_code': '100',
                'name': 'FIOCRUZ',
                'acronym': 'FIOCRUZ',
                'is_headquarters': True,
            },
            {
                'ies_code': '4354',
                'name': 'UFBA',
                'acronym': 'UFBA',
                'is_headquarters': False,
            },
        ]
    }
    targets = partner_targets(programs, {'ufba'}, assoc)
    assert len(targets) == 2
    assert {t.ies_id for t in targets} == {'100', '4354'}
    assert all(t.program_codes == ['99001010001P0'] for t in targets)


# -- Sucupira legado --

PAGE_HTML = """
<form id="form" action="/sucupira/consulta.jsf;jsessionid=abc">
  <input name="form:j_idt33:ano" value="2026" />
  <input id="form:j_idt33:inst:valueId" name="form:j_idt33:inst:valueId" />
  <input id="form:j_idt33:inst:input" name="form:j_idt33:inst:input" />
  <select name="form:j_idt33:j_idt49" disabled="disabled">
    <option value="0">-- SELECIONE --</option>
  </select>
  <input type="hidden" name="javax.faces.ViewState" value="vs-0" />
</form>
"""


def _partial(**updates: str) -> str:
    body = ''.join(
        f'<update id="{k}"><![CDATA[{v}]]></update>'
        for k, v in updates.items()
    )
    return f'<partial-response><changes>{body}</changes></partial-response>'


def _listing(rows: list[tuple[str, str]], total: int, pages: int) -> str:
    trs = ''.join(
        f'<tr><td>{name}</td><td>{cat}</td><td><a>ver</a></td></tr>'
        for name, cat in rows
    )
    options = ''.join(
        f'<option value="{p}">{p}</option>' for p in range(1, pages + 1)
    )
    return (
        '<table><thead><tr><th>Docente</th><th>Categoria</th>'
        f'<th>&nbsp;</th></tr></thead><tbody>{trs}</tbody></table>'
        '<select id="form:j_idt94:j_idt101" '
        f'onchange="selecionarOrdenacao(this)">{options}</select>'
        f'<li>1 a {len(rows)} de {total} registro(s)</li>'
    )


def _legacy_handler(log: list[dict]):
    program_select = (
        '<select name="form:j_idt33:j_idt113">'
        '<option value="-1">-- SELECIONE --</option>'
        '<option value="203569">MEMÓRIA (28006011005P2)</option>'
        '</select>'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == 'GET':
            return httpx.Response(200, text=PAGE_HTML)
        data = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
        log.append(data)
        source = data['javax.faces.source']
        if source.endswith('inst:input'):
            return httpx.Response(
                200,
                text=_partial(**{
                    'form:j_idt33:inst:listbox': '<select></select>',
                    'javax.faces.ViewState': 'vs-1',
                }),
            )
        if source.endswith('inst:listbox'):
            return httpx.Response(
                200,
                text=_partial(**{
                    'form:j_idt33:programa': program_select,
                    'javax.faces.ViewState': 'vs-2',
                }),
            )
        if source == 'form:consultar':
            listing = _listing(
                [
                    ('ANA', 'PERMANENTE'),
                    ('BIA', 'COLABORADOR<br />PERMANENTE'),
                ],
                total=3,
                pages=2,
            )
            return httpx.Response(
                200, text=_partial(**{'form:listagemDocentes': listing})
            )
        if source == 'form:j_idt94:j_idt101':
            listing = _listing([('CAIO', 'VISITANTE')], total=3, pages=2)
            return httpx.Response(200, text=_partial(form=listing))
        return httpx.Response(500)

    return handler


def test_fetch_docentes_follows_jsf_flow_and_pagination(monkeypatch):
    monkeypatch.setattr(sucupira_legado, 'REQUEST_DELAY_S', 0)
    log: list[dict] = []
    client = httpx.Client(transport=httpx.MockTransport(_legacy_handler(log)))
    result = sucupira_legado.fetch_docentes(
        '4440',
        'UNIVERSIDADE ESTADUAL DO SUDOESTE DA BAHIA',
        ['28006011005P2', '99999999999P9'],
        2025,
        client=client,
    )

    assert result == {
        '28006011005P2': [
            {'Docente': 'ANA', 'Categoria': 'PERMANENTE'},
            {'Docente': 'BIA', 'Categoria': 'COLABORADOR / PERMANENTE'},
            {'Docente': 'CAIO', 'Categoria': 'VISITANTE'},
        ]
    }
    search = next(
        d for d in log if d['javax.faces.source'] == 'form:consultar'
    )
    assert search['form:j_idt33:ano'] == '2025'
    assert search['form:j_idt33:inst:valueId'] == '4440'
    # O nome do campo de programa vem da resposta, não do HTML inicial.
    assert search['form:j_idt33:j_idt113'] == '203569'
    assert search['javax.faces.ViewState'] == 'vs-2'
    page_two = log[-1]
    assert page_two['form:j_idt94:j_idt101'] == '2'


def test_parse_listing_without_table():
    rows, total = sucupira_legado.parse_listing('<p>Nenhum registro</p>')
    assert rows == []
    assert total is None


# -- alvos da coleta --


def test_partner_targets_groups_active_programs_by_ies():
    programs = [
        {
            'Sigla IES': 'UESB',
            'Código da IES': '4440',
            'Nome IES': 'UESB NOME',
            'Código Programa': 'A',
            'Situação Programa': 'EM FUNCIONAMENTO',
        },
        {
            'Sigla IES': 'uesb',
            'Código da IES': '4440',
            'Nome IES': 'UESB NOME',
            'Código Programa': 'B',
            'Situação Programa': 'EM FUNCIONAMENTO',
        },
        {
            'Sigla IES': 'UESB',
            'Código da IES': '4440',
            'Nome IES': 'UESB NOME',
            'Código Programa': 'C',
            'Situação Programa': 'EM PROJETO',
        },
        {
            'Sigla IES': 'UFPE',
            'Código da IES': '1',
            'Nome IES': 'UFPE',
            'Código Programa': 'D',
            'Situação Programa': 'EM FUNCIONAMENTO',
        },
    ]

    targets = partner_targets(programs, {'uesb'})

    assert len(targets) == 1
    assert targets[0].ies_id == '4440'
    assert targets[0].program_codes == ['A', 'B']


def test_partner_targets_include_extra_acronyms_missing_from_db(tmp_path):
    seed = tmp_path / 'seed'
    seed.mkdir()
    (seed / 'programs.csv').write_text(
        'Sigla IES,Código da IES,Nome IES,Código Programa,Situação Programa\n'
        'SENAI CIMATEC,3840,UNIVERSIDADE SENAI CIMATEC,28023013001P1,'
        'EM FUNCIONAMENTO\n'
        'UFBA,4354,UNIVERSIDADE FEDERAL DA BAHIA,28001010083P5,'
        'EM FUNCIONAMENTO\n'
        'UFPE,1,UFPE,X,EM FUNCIONAMENTO\n',
        encoding='utf-8',
    )
    session = MagicMock()
    session.execute.return_value.scalars.return_value = ['UFBA']
    settings = MagicMock(raw_dir=tmp_path / 'raw', seed_dir=seed)

    targets = capes._load_partner_targets(session, settings)

    assert {ies.ies_id for ies in targets} == {'3840', '4354'}
