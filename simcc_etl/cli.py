import argparse
import os
import sys
from pathlib import Path

from simcc_etl.core.locking import AlreadyRunningError
from simcc_etl.core.logging import configure_logging
from simcc_etl.orchestration import (
    get_routine_catalog,
    list_profiles,
    register_all_routines,
    run_pipeline,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='SimCC ETL CLI')
    subparsers = parser.add_subparsers(dest='command', required=True)

    run_parser = subparsers.add_parser(
        'run', help='Executa um perfil ou lista de rotinas do ETL.'
    )
    run_parser.add_argument(
        '--profile',
        choices=list_profiles(),
        default=None,
        help='Perfil de execução (daily, monthly, semiannual, seed).',
    )
    run_parser.add_argument(
        '--routines',
        nargs='*',
        default=None,
        help='Nomes das rotinas a executar na ordem.',
    )
    run_parser.add_argument(
        '--lattes-ids',
        nargs='*',
        default=None,
        help='Lista de Lattes IDs para execução parcial.',
    )
    run_parser.add_argument(
        '--force',
        action='store_true',
        help='Ignora caches/TTL quando suportado pela rotina.',
    )
    run_parser.add_argument(
        '--triggered-by',
        default='cli',
        help='Origem da execução registrada no histórico.',
    )

    scrape_parser = subparsers.add_parser(
        'scrape', help='Executa um scraper isolado.'
    )
    scrape_parser.add_argument(
        'scraper_id',
        help='Identificador do scraper registrado.',
    )
    scrape_parser.add_argument(
        '--force',
        action='store_true',
        help='Ignora caches/TTL quando suportado.',
    )
    scrape_parser.add_argument(
        '--triggered-by',
        default='cli',
        help='Origem da execução registrada no histórico.',
    )

    list_parser = subparsers.add_parser(
        'list', help='Lista as rotinas e scrapers registrados.'
    )
    list_parser.add_argument(
        '--kind',
        choices=['job', 'scraper'],
        default=None,
        help='Filtra por tipo (job ou scraper).',
    )
    list_parser.add_argument(
        '--schedule',
        choices=['daily', 'monthly', 'semiannual', 'manual'],
        default=None,
        help='Filtra por cadência de agendamento.',
    )

    return parser


def main() -> None:
    os.umask(0o022)
    os.chdir(Path(__file__).resolve().parents[1])
    register_all_routines()

    parser = _build_parser()
    args = parser.parse_args()

    if args.command == 'list':
        catalog = get_routine_catalog()
        if args.kind:
            catalog = [c for c in catalog if c['kind'] == args.kind]
        if args.schedule:
            catalog = [c for c in catalog if c['schedule'] == args.schedule]
        print('Rotinas disponíveis no catálogo:')
        for item in catalog:
            print(
                f'  - {item["id"]} [{item["kind"]}/{item["schedule"]}] '
                f'({item["category"]})'
            )
        sys.exit(0)

    configure_logging()

    try:
        if args.command == 'scrape':
            run_pipeline(
                routines=[args.scraper_id],
                triggered_by=args.triggered_by,
                force=args.force,
            )
        else:
            run_pipeline(
                profile=args.profile,
                routines=args.routines,
                lattes_ids=args.lattes_ids,
                triggered_by=args.triggered_by,
                force=args.force,
            )
        print('✅ ETL finalizado com sucesso.')
    except AlreadyRunningError:
        print('❌ Erro: Outro processo ETL já está em execução no momento.')
        sys.exit(1)
    except Exception as e:
        print(f'❌ Erro durante a execução do ETL: {str(e)}')
        sys.exit(1)


if __name__ == '__main__':
    main()
