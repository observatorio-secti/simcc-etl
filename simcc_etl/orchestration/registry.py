from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from simcc_etl.core.types import (
    RoutineCategory,
    RoutineKind,
    ScheduleCadence,
    Stats,
)


@dataclass(frozen=True, slots=True)
class RoutineSpec:
    """Especificação canônica de uma rotina ou scraper no catálogo."""

    id: str
    fn: Callable[..., Stats]
    title: str
    description: str
    kind: RoutineKind
    category: RoutineCategory
    schedule: ScheduleCadence
    lock_scope: str = 'write_db'
    blocking: bool = True
    consistency_types: tuple[str, ...] = ()
    count_probes: tuple[tuple[str, str], ...] = ()


REGISTRY: dict[str, RoutineSpec] = {}


def register_routine(spec: RoutineSpec) -> None:
    """Registra uma especificação de rotina no catálogo global."""
    REGISTRY[spec.id] = spec


def get_routine_spec(routine_id: str) -> RoutineSpec | None:
    """Retorna a especificação de uma rotina pelo identificador."""
    return REGISTRY.get(routine_id)


def get_routine_catalog() -> list[dict[str, Any]]:
    """Retorna os metadados serializáveis das rotinas registradas."""
    return [
        {
            'id': spec.id,
            'title': spec.title,
            'description': spec.description,
            'kind': spec.kind.value,
            'category': spec.category.value,
            'schedule': spec.schedule.value,
            'lock_scope': spec.lock_scope,
            'blocking': spec.blocking,
            'consistency_types': list(spec.consistency_types),
        }
        for spec in REGISTRY.values()
    ]


def register_all_routines() -> None:
    """Registra todas as rotinas e scrapers canônicos no catálogo."""
    from simcc_etl.jobs.enrichment import article_themes, institution_links
    from simcc_etl.jobs.lattes import (
        collect_xml,
        extract_hop,
        remove_researchers,
        resolve_id10,
        sanitize,
    )
    from simcc_etl.jobs.metrics import (
        aggregate_production,
        classify_researchers,
        production_index,
        search_dictionary,
    )
    from simcc_etl.jobs.publish import read_db
    from simcc_etl.jobs.reference import (
        capes_programs,
        capes_ratings,
        capes_research_lines,
        capes_researchers,
        geo,
    )
    from simcc_etl.jobs.sync import (
        admin_metadata,
        oda_groups,
        openalex,
    )
    from simcc_etl.jobs.sync import (
        labs as labs_sync,
    )
    from simcc_etl.scrapers import (
        capes as capes_scraper,
    )
    from simcc_etl.scrapers import (
        labs as labs_scraper,
    )
    from simcc_etl.scrapers import (
        oda as oda_scraper,
    )

    specs = [
        # --- Seed ---
        RoutineSpec(
            id='hop_seed',
            fn=extract_hop.run_seed,
            title='Carga inicial Hop (Lattes)',
            description=(
                'Executa a extração inicial completa de currículos Lattes '
                'via Hop.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.MANUAL,
            consistency_types=('hop_seed',),
            count_probes=(
                ('countries', 'SELECT COUNT(*) FROM country'),
                ('states', 'SELECT COUNT(*) FROM state'),
                (
                    'periodical_magazines',
                    'SELECT COUNT(*) FROM periodical_magazine',
                ),
            ),
        ),
        # --- Daily ---
        RoutineSpec(
            id='soap_lattes',
            fn=collect_xml.run,
            title='Coletar currículos SOAP Lattes',
            description=(
                'Verifica atualizações e baixa os XMLs de currículos Lattes '
                'via serviço SOAP do CNPq.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('soap_lattes',),
        ),
        RoutineSpec(
            id='hop_index',
            fn=extract_hop.run_index,
            title='Indexar currículos Hop',
            description=(
                'Processa e indexa no banco de escrita os currículos '
                'extraídos pelo pipeline Hop.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('hop_index',),
            count_probes=(
                ('researchers', 'SELECT COUNT(*) FROM researcher'),
                (
                    'bibliographic_productions',
                    'SELECT COUNT(*) FROM bibliographic_production',
                ),
                ('foment_rows', 'SELECT COUNT(*) FROM foment'),
            ),
        ),
        RoutineSpec(
            id='sync_admin_metadata',
            fn=admin_metadata.run,
            title='Sincronizar metadados do admin',
            description=(
                'Sincroniza instituições, coleções e vínculos exportados '
                'pelo simcc-admin.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INTEGRATION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('sync_admin_metadata',),
        ),
        RoutineSpec(
            id='sanitize_lattes_data',
            fn=sanitize.run,
            title='Higienizar dados Lattes',
            description=(
                'Normaliza textos, datas, identificadores e registros brutos '
                'importados do Lattes.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('sanitize_lattes',),
        ),
        RoutineSpec(
            id='remove_researchers',
            fn=remove_researchers.run,
            title='Remover pesquisadores',
            description=(
                'Remove pesquisadores marcados para exclusão e limpa seus '
                'vínculos relacionados.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('remove_researchers',),
        ),
        RoutineSpec(
            id='seed_geo_reference',
            fn=geo.run,
            title='Referência geográfica',
            description=(
                'Atualiza territórios de identidade e municípios do IBGE e '
                'preenche o código IBGE das cidades.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.CONSOLIDATION,
            schedule=ScheduleCadence.DAILY,
        ),
        RoutineSpec(
            id='enrich_researcher_institution',
            fn=institution_links.run,
            title='Vincular instituições',
            description=(
                'Associa pesquisadores às suas instituições e unidades de '
                'referência.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.CONSOLIDATION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('enrich_researcher_institution',),
        ),
        RoutineSpec(
            id='aggregate_researcher_production',
            fn=aggregate_production.run,
            title='Agregar produção científica',
            description=(
                'Consolida totais e séries históricas de produção por '
                'pesquisador.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.CONSOLIDATION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('aggregate_production',),
            count_probes=(
                (
                    'researcher_productions',
                    'SELECT COUNT(*) FROM researcher_production',
                ),
            ),
        ),
        RoutineSpec(
            id='calculate_production_index',
            fn=production_index.run_all,
            title='Calcular índices de produção',
            description=(
                'Executa o cálculo completo dos índices de produção para '
                'pesquisadores e programas.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INDICATORS,
            schedule=ScheduleCadence.DAILY,
            consistency_types=(
                'indprod_researchers',
                'indprod_graduate_programs',
            ),
        ),
        RoutineSpec(
            id='classify_researchers',
            fn=classify_researchers.run,
            title='Classificar pesquisadores',
            description=(
                'Classifica pesquisadores por áreas de atuação, estratos e '
                'critérios analíticos.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INDICATORS,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('classify_researchers',),
        ),
        RoutineSpec(
            id='build_search_dictionary',
            fn=search_dictionary.run,
            title='Construir dicionário de busca',
            description=(
                'Gera e atualiza os termos e tokens usados na busca textual.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('search_dictionary',),
            count_probes=(
                (
                    'search_dictionary',
                    'SELECT COUNT(*) FROM search_dictionary',
                ),
            ),
        ),
        RoutineSpec(
            id='publish_to_read_db',
            fn=read_db.run,
            title='Publicar no banco de leitura',
            description=(
                'Publica os dados consolidados no banco de leitura, atualiza '
                'as visões materializadas e invalida o cache de busca.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.CONSOLIDATION,
            schedule=ScheduleCadence.DAILY,
            consistency_types=('publish_to_read_db',),
        ),
        # --- Monthly ---
        RoutineSpec(
            id='scrape_oda_groups',
            fn=oda_scraper.run,
            title='Coletar grupos ODA (snapshot)',
            description=(
                'Coleta grupos e líderes da API ODA e grava snapshot bruto '
                'em storage/raw/oda/.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.MONTHLY,
            lock_scope='scraper:oda',
            consistency_types=('scrape_oda_groups',),
        ),
        RoutineSpec(
            id='sync_oda_research_groups',
            fn=oda_groups.run,
            title='Sincronizar grupos de pesquisa (ODA)',
            description=(
                'Persiste os grupos de pesquisa da ODA no banco de escrita a '
                'partir do último snapshot.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INTEGRATION,
            schedule=ScheduleCadence.MONTHLY,
            blocking=False,
            consistency_types=('oda_research_groups',),
            count_probes=(
                ('research_groups', 'SELECT COUNT(*) FROM research_group'),
            ),
        ),
        RoutineSpec(
            id='scrape_labs',
            fn=labs_scraper.run,
            title='Coletar laboratórios (snapshot)',
            description=(
                'Coleta laboratórios da fonte externa e grava snapshot bruto '
                'em storage/raw/labs/.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.MONTHLY,
            lock_scope='scraper:labs',
            consistency_types=('scrape_labs',),
        ),
        RoutineSpec(
            id='import_labs',
            fn=labs_sync.run,
            title='Importar laboratórios',
            description=(
                'Importa laboratórios e os associa às instituições, com ou '
                'sem pesquisador responsável.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INTEGRATION,
            schedule=ScheduleCadence.MONTHLY,
            blocking=False,
            consistency_types=('import_labs',),
        ),
        RoutineSpec(
            id='enrich_from_openalex',
            fn=openalex.run,
            title='Enriquecer com OpenAlex',
            description=(
                'Complementa metadados de artigos e citações usando a API do '
                'OpenAlex.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INTEGRATION,
            schedule=ScheduleCadence.MONTHLY,
            consistency_types=('openalex',),
        ),
        RoutineSpec(
            id='resolve_cnpq_lattes_id',
            fn=resolve_id10.run,
            title='Resolver IDs Lattes (CNPq)',
            description=(
                'Consulta o CNPq para resolver identificadores Lattes '
                'ausentes ou desatualizados.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INTEGRATION,
            schedule=ScheduleCadence.MONTHLY,
            consistency_types=('resolve_cnpq_lattes_id',),
        ),
        # --- Semiannual ---
        RoutineSpec(
            id='scrape_capes_programs',
            fn=capes_scraper.run_programs,
            title='Coletar programas CAPES',
            description=(
                'Baixa o CSV de todos os programas de pós-graduação do '
                'Sucupira para storage/raw/capes_programs/.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.SEMIANNUAL,
            lock_scope='scraper:capes',
            consistency_types=('capes_scraping',),
        ),
        RoutineSpec(
            id='scrape_capes_program_institutions',
            fn=capes_scraper.run_program_institutions,
            title='Coletar instituições associadas CAPES',
            description=(
                'Consulta no Sucupira as instituições associadas (sede e '
                'parceiras) dos programas em forma associativa.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.SEMIANNUAL,
            lock_scope='scraper:capes',
            consistency_types=('capes_scraping',),
        ),
        RoutineSpec(
            id='scrape_capes_researchers',
            fn=capes_scraper.run_researchers,
            title='Coletar docentes CAPES',
            description=(
                'Coleta no Sucupira legado os docentes dos programas das '
                'instituições parceiras.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.SEMIANNUAL,
            lock_scope='scraper:capes',
            consistency_types=('capes_scraping',),
        ),
        RoutineSpec(
            id='scrape_capes_research_lines',
            fn=capes_scraper.run_research_lines,
            title='Coletar linhas de pesquisa CAPES',
            description=(
                'Coleta no Sucupira legado as linhas de pesquisa dos '
                'programas das instituições parceiras.'
            ),
            kind=RoutineKind.SCRAPER,
            category=RoutineCategory.SCRAPING,
            schedule=ScheduleCadence.SEMIANNUAL,
            lock_scope='scraper:capes',
            consistency_types=('capes_scraping',),
        ),
        RoutineSpec(
            id='import_capes_programs',
            fn=capes_programs.run,
            title='Importar programas CAPES',
            description=(
                'Importa e atualiza os programas de pós-graduação a partir '
                'dos dados da CAPES.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.SEMIANNUAL,
            consistency_types=('capes_programs',),
            count_probes=(
                (
                    'graduate_programs',
                    'SELECT COUNT(*) FROM graduate_program',
                ),
            ),
        ),
        RoutineSpec(
            id='import_capes_ratings',
            fn=capes_ratings.run,
            title='Importar conceitos CAPES',
            description=(
                'Importa as notas e avaliações dos programas de '
                'pós-graduação da CAPES.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.SEMIANNUAL,
            consistency_types=('capes_ratings',),
            count_probes=(
                (
                    'graduate_programs',
                    'SELECT COUNT(*) FROM graduate_program',
                ),
            ),
        ),
        RoutineSpec(
            id='import_capes_researchers',
            fn=capes_researchers.run,
            title='Importar docentes e discentes CAPES',
            description=(
                'Importa vínculos de pesquisadores e discentes dos programas '
                'CAPES.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.SEMIANNUAL,
            consistency_types=('capes_researchers',),
            count_probes=(
                (
                    'graduate_program_researchers',
                    'SELECT COUNT(*) FROM graduate_program_researcher',
                ),
                (
                    'graduate_program_members',
                    'SELECT COUNT(*) FROM graduate_program_member',
                ),
            ),
        ),
        RoutineSpec(
            id='import_program_research_lines',
            fn=capes_research_lines.run,
            title='Importar linhas de pesquisa',
            description=(
                'Importa e associa as linhas de pesquisa dos programas de '
                'pós-graduação.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.COLLECTION,
            schedule=ScheduleCadence.SEMIANNUAL,
            consistency_types=('capes_research_lines',),
            count_probes=(
                (
                    'graduate_program_research_lines',
                    'SELECT COUNT(*) FROM research_lines_programs',
                ),
            ),
        ),
        # --- Manual / Granular ---
        RoutineSpec(
            id='classify_article_themes',
            fn=article_themes.run,
            title='Classificar temas de artigos',
            description=(
                'Classifica artigos científicos em temas e áreas de '
                'conhecimento.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.PROCESSING,
            schedule=ScheduleCadence.MANUAL,
            consistency_types=('classify_article_themes',),
        ),
        RoutineSpec(
            id='calculate_researcher_indprod',
            fn=production_index.run_researcher_indprod,
            title='Índice de produção (pesquisadores)',
            description=(
                'Calcula o indicador de produção científica individual dos '
                'pesquisadores.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INDICATORS,
            schedule=ScheduleCadence.MANUAL,
            consistency_types=('indprod_researchers',),
            count_probes=(
                (
                    'researcher_ind_prod',
                    'SELECT COUNT(*) FROM researcher_ind_prod',
                ),
            ),
        ),
        RoutineSpec(
            id='calculate_graduate_program_indprod',
            fn=production_index.run_graduate_program_indprod,
            title='Índice de produção (programas)',
            description=(
                'Calcula o indicador de produção dos programas de '
                'pós-graduação.'
            ),
            kind=RoutineKind.JOB,
            category=RoutineCategory.INDICATORS,
            schedule=ScheduleCadence.MANUAL,
            consistency_types=('indprod_graduate_programs',),
            count_probes=(
                (
                    'graduate_program_ind_prod',
                    'SELECT COUNT(*) FROM graduate_program_ind_prod',
                ),
            ),
        ),
    ]

    for spec in specs:
        register_routine(spec)
