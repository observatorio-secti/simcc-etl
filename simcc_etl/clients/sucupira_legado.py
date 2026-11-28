"""Cliente das consultas públicas do Sucupira legado (JSF/RichFaces).

As páginas de consulta (docentes, linhas de pesquisa...) seguem o mesmo
fluxo: escolher o ano, buscar a IES pelo autocomplete, escolher o programa
e clicar em "Consultar". Tudo é feito por requisições AJAX do JSF, que
exigem o ``ViewState`` da sessão e os nomes dos componentes. Esses nomes são
gerados pelo servidor (``form:j_idt33:...``) e podem mudar entre respostas,
por isso são sempre redescobertos a partir do HTML mais recente.
"""

from __future__ import annotations

import re
import time
from html import unescape
from typing import Any

import httpx
from bs4 import BeautifulSoup

from simcc_etl.core.logging import get_logger

logger = get_logger('simcc_etl.clients.sucupira_legado')

BASE_URL = 'https://sucupira-legado.capes.gov.br'
CONSULTAS_PATH = '/sucupira/public/consultas/coleta'
DOCENTES_PAGE = 'docente/listaDocente.jsf'
RESEARCH_LINES_PAGE = 'linhaPesquisa/listaLinhaPesquisa.jsf'

TIMEOUT = httpx.Timeout(connect=15.0, read=120.0, write=15.0, pool=15.0)
REQUEST_DELAY_S = 0.5
USER_AGENT = 'Mozilla/5.0 (compatible; simcc-etl)'

_AJAX_HEADERS = {
    'Faces-Request': 'partial/ajax',
    'X-Requested-With': 'XMLHttpRequest',
}
_UPDATE_RE = re.compile(
    r'<update id="([^"]+)"><!\[CDATA\[(.*?)\]\]></update>', re.S
)
_TOTAL_RE = re.compile(r'de\s+(\d+)\s+registro\(s\)')
_PROGRAM_CODE_RE = re.compile(r'\((\d{11}P\d)\)')


class LegacyQueryError(RuntimeError):
    """Resposta inesperada do Sucupira legado."""


def _clean(text: str) -> str:
    return re.sub(r'\s+', ' ', text).strip()


def _cell_text(td: Any) -> str:
    """Texto da célula; valores separados por ``<br>`` viram ``a / b``."""
    parts = (_clean(p) for p in td.get_text('\n').split('\n'))
    return ' / '.join(p for p in parts if p)


def parse_partial_response(xml: str) -> dict[str, str]:
    """Extrai os blocos ``<update id=...>`` de uma resposta AJAX do JSF."""
    return dict(_UPDATE_RE.findall(xml))


def parse_listing(html: str) -> tuple[list[dict[str, str]], int | None]:
    """Converte a tabela de resultados em dicionários (cabeçalho -> valor).

    Retorna também o total de registros informado no rodapé, se houver.
    """
    soup = BeautifulSoup(html, 'html.parser')
    table = soup.find('table')
    rows: list[dict[str, str]] = []
    if table is not None:
        headers = [_clean(th.get_text()) for th in table.find_all('th')]
        body = table.find('tbody') or table
        for tr in body.find_all('tr'):
            cells = [_cell_text(td) for td in tr.find_all('td')]
            if not cells:
                continue
            row = {h: v for h, v in zip(headers, cells) if h}
            if any(row.values()):
                rows.append(row)
    total_match = _TOTAL_RE.search(soup.get_text(' '))
    total = int(total_match.group(1)) if total_match else None
    return rows, total


def _page_selector(html: str) -> tuple[str, list[str]] | None:
    """Retorna o ``<select>`` de páginas e suas opções, se houver."""
    soup = BeautifulSoup(html, 'html.parser')
    for select in soup.find_all('select'):
        if 'selecionarOrdenacao' in (select.get('onchange') or ''):
            pages = [o['value'] for o in select.find_all('option')]
            return select['id'], pages
    return None


def _program_options(select: Any) -> dict[str, str]:
    """Mapeia o código do programa (ex.: 28006011005P2) para o id interno."""
    options: dict[str, str] = {}
    for option in select.find_all('option'):
        match = _PROGRAM_CODE_RE.search(option.get_text())
        if match:
            options[match.group(1)] = option['value']
    return options


class LegacyQuery:
    """Sessão de uma página de consulta do Sucupira legado."""

    def __init__(
        self,
        page: str,
        *,
        client: httpx.Client | None = None,
        delay_s: float | None = None,
    ) -> None:
        self.url = f'{BASE_URL}{CONSULTAS_PATH}/{page}'
        self._owns_client = client is None
        self._http = client or httpx.Client(
            timeout=TIMEOUT,
            headers={'User-Agent': USER_AGENT},
            follow_redirects=True,
        )
        self._delay_s = REQUEST_DELAY_S if delay_s is None else delay_s
        self._action = ''
        self._view_state = ''
        self._prefix = ''
        self._fields: dict[str, str] = {}
        self._program_field = ''
        self._last_html = ''

    # -- ciclo de vida -----------------------------------------------------

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    def __enter__(self) -> LegacyQuery:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- fluxo da consulta ---------------------------------------------------

    def open(self, year: int) -> None:
        """Carrega a página e prepara o formulário para o ``year`` dado."""
        resp = self._http.get(self.url)
        resp.raise_for_status()
        html = resp.text
        soup = BeautifulSoup(html, 'html.parser')

        form = soup.find('form', id='form')
        view_state = soup.find(
            'input', attrs={'name': 'javax.faces.ViewState'}
        )
        ies_input = soup.find('input', id=re.compile(r'inst:input$'))
        year_input = soup.find('input', attrs={'name': re.compile(r':ano$')})
        if not (form and view_state and ies_input and year_input):
            raise LegacyQueryError(f'Formulário inesperado em {self.url}')

        self._action = BASE_URL + unescape(form['action'])
        self._view_state = view_state['value']
        self._prefix = ies_input['id'].removesuffix('inst:input')
        self._fields = {'form': 'form', year_input['name']: str(year)}
        self._last_html = html

    def select_ies(self, ies_id: str, ies_name: str) -> dict[str, str]:
        """Seleciona a IES e retorna os programas: ``{código: id}``."""
        p = self._prefix
        # O servidor só aceita a IES depois de sugeri-la no autocomplete.
        self._ajax({
            f'{p}inst:valueId': '',
            f'{p}inst:input': ies_name[:40],
            'javax.faces.source': f'{p}inst:input',
            'javax.faces.partial.event': 'keyup',
            'javax.faces.partial.execute': f'{p}inst:input',
            'javax.faces.partial.render': f'{p}inst:listbox',
        })
        self._fields[f'{p}inst:valueId'] = ies_id
        self._fields[f'{p}inst:input'] = ies_name
        self._ajax({
            f'{p}inst:listbox': ies_id,
            'javax.faces.source': f'{p}inst:listbox',
            'javax.faces.behavior.event': 'valueChange',
            'javax.faces.partial.event': 'change',
            'javax.faces.partial.execute': f'{p}inst',
            'javax.faces.partial.render': (
                f'{p}inst:inst {p}inst:valueId {p}programa'
            ),
        })
        select = self._program_select()
        self._program_field = select['name']
        return _program_options(select)

    def select_program(self, program_id: str) -> None:
        """Define o programa usado na próxima consulta."""
        if not self._program_field:
            raise LegacyQueryError('Selecione a IES antes do programa.')
        self._fields[self._program_field] = program_id

    def search(self) -> list[dict[str, str]]:
        """Executa a consulta e percorre todas as páginas de resultado."""
        listing = self._submit('form:consultar')
        rows, total = parse_listing(listing)
        selector = _page_selector(listing)
        if selector is not None:
            select_id, pages = selector
            for page in pages[1:]:
                updates = self._ajax({
                    select_id: page,
                    'javax.faces.source': select_id,
                    'javax.faces.behavior.event': 'change',
                    'javax.faces.partial.event': 'change',
                    'org.richfaces.ajax.component': select_id,
                    'javax.faces.partial.execute': '@component',
                    'javax.faces.partial.render': '@component',
                    'rfExt': 'null',
                })
                page_rows, _ = parse_listing('\n'.join(updates.values()))
                rows.extend(page_rows)
        if total is not None and len(rows) != total:
            logger.warning(
                'Total de registros diferente do informado pelo Sucupira.',
                url=self.url,
                expected=total,
                collected=len(rows),
            )
        return rows

    # -- internos ------------------------------------------------------------

    def _ajax(self, extra: dict[str, str]) -> dict[str, str]:
        if self._delay_s:
            time.sleep(self._delay_s)
        data = {
            **self._fields,
            'javax.faces.ViewState': self._view_state,
            'javax.faces.partial.ajax': 'true',
            **extra,
        }
        resp = self._http.post(self._action, data=data, headers=_AJAX_HEADERS)
        resp.raise_for_status()
        updates = parse_partial_response(resp.text)
        if 'javax.faces.ViewState' in updates:
            self._view_state = updates.pop('javax.faces.ViewState')
        self._last_html = '\n'.join(updates.values())
        return updates

    def _submit(self, component_id: str) -> str:
        updates = self._ajax({
            component_id: component_id,
            'javax.faces.source': component_id,
            'javax.faces.behavior.event': 'action',
            'org.richfaces.ajax.component': component_id,
            'javax.faces.partial.execute': '@component',
            'javax.faces.partial.render': '@component',
            'rfExt': 'null',
        })
        listing = next(
            (v for k, v in updates.items() if k.startswith('form:listagem')),
            None,
        )
        if listing is None:
            messages = updates.get('mensagensGeraisDoSistema', '')
            raise LegacyQueryError(
                'Consulta sem listagem de resultados: '
                + _clean(BeautifulSoup(messages, 'html.parser').get_text())
            )
        return listing

    def _program_select(self) -> Any:
        soup = BeautifulSoup(self._last_html, 'html.parser')
        for select in soup.find_all('select'):
            name = select.get('name', '')
            if not name.startswith(self._prefix) or 'inst:' in name:
                continue
            return select
        raise LegacyQueryError('Campo de programa não encontrado.')


def fetch_docentes(
    ies_id: str,
    ies_name: str,
    program_codes: list[str],
    year: int,
    *,
    client: httpx.Client | None = None,
) -> dict[str, list[dict[str, str]]]:
    """Lista os docentes de cada programa da IES: ``{código: [linhas]}``.

    Cada linha traz as colunas da tabela do Sucupira (``Docente``,
    ``Categoria``). Programas que não aparecem para a IES no ano são
    ignorados com aviso.
    """
    result: dict[str, list[dict[str, str]]] = {}
    with LegacyQuery(DOCENTES_PAGE, client=client) as q:
        q.open(year)
        options = q.select_ies(ies_id, ies_name)
        for code in program_codes:
            program_id = options.get(code)
            if program_id is None:
                logger.warning(
                    'Programa não listado no Sucupira legado.',
                    code=code,
                    ies_id=ies_id,
                    year=year,
                )
                continue
            q.select_program(program_id)
            result[code] = q.search()
    return result


def fetch_research_lines(
    ies_id: str,
    ies_name: str,
    year: int,
    *,
    client: httpx.Client | None = None,
) -> list[dict[str, str]]:
    """Lista as linhas de pesquisa de todos os programas da IES no ano."""
    with LegacyQuery(RESEARCH_LINES_PAGE, client=client) as q:
        q.open(year)
        q.select_ies(ies_id, ies_name)
        return q.search()
