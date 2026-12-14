PROFILES: dict[str, list[str]] = {
    'daily': [
        'soap_lattes',
        'hop_index',
        'sync_admin_metadata',
        'sanitize_lattes_data',
        'remove_researchers',
        'seed_geo_reference',
        'enrich_researcher_institution',
        'aggregate_researcher_production',
        'calculate_production_index',
        'classify_researchers',
        'build_search_dictionary',
        'publish_to_read_db',
    ],
    'monthly': [
        'scrape_oda_groups',
        'sync_oda_research_groups',
        'scrape_labs',
        'import_labs',
        'enrich_from_openalex',
        'resolve_cnpq_lattes_id',
    ],
    'semiannual': [
        'scrape_capes_programs',
        'scrape_capes_program_institutions',
        'scrape_capes_researchers',
        'scrape_capes_research_lines',
        'import_capes_programs',
        'import_capes_ratings',
        'import_capes_researchers',
        'import_program_research_lines',
        'seed_geo_reference',
    ],
    'seed': [
        'hop_seed',
        'seed_geo_reference',
    ],
}


def get_profile_routines(profile: str) -> list[str]:
    """Retorna a lista de rotinas associada a um perfil de execução."""
    if profile not in PROFILES:
        raise ValueError(f'Perfil de execução desconhecido: {profile!r}')
    return list(PROFILES[profile])


def list_profiles() -> list[str]:
    """Retorna os nomes dos perfis de execução disponíveis."""
    return list(PROFILES.keys())
