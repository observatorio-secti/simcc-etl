# Agendamento via Cron (`simcc-etl`)

Este diretório contém a configuração de `cron` para executar os perfis agendados do **simcc-etl**.

## Perfis e Janelas de Execução

| Perfil | Expressão Cron | Frequência | Comando executado |
| :--- | :--- | :--- | :--- |
| `daily` | `0 2 * * *` | Diariamente às 02:00 | `simcc-etl run --profile daily --triggered-by cron` |
| `monthly` | `0 4 1 * *` | Dia 1 de cada mês às 04:00 | `simcc-etl run --profile monthly --triggered-by cron` |
| `semiannual` | `0 5 1 1,7 *` | Dia 1 de janeiro e julho às 05:00 | `simcc-etl run --profile semiannual --triggered-by cron` |

O wrapper [`run-profile.sh`](run-profile.sh) garante a existência de `logs/` e executa `simcc-etl run --profile "$1" --triggered-by cron` **dentro do container `etl`** (`docker compose exec -T etl …`). O container precisa estar no ar (`docker compose up -d etl`).

Isso é obrigatório: o histórico de execuções fica no banco próprio do ETL (SQLite em `/app/data/simcc_etl.db`, volume `simcc_etl_data`) e os locks de execução são arquivos em `/app/data/locks/`. Se o cron rodasse no host, ele usaria outro banco e outros locks, e a API não veria as execuções nem impediria execuções simultâneas.

Para desenvolvimento, `SIMCC_ETL_LOCAL=1` roda no host (carrega o `.env` e usa `simcc-etl` no `PATH` ou `poetry run simcc-etl`).

## Instalação do Crontab

```bash
chmod +x deploy/cron/run-profile.sh
# Edite SIMCC_ETL_DIR em deploy/cron/simcc-etl.crontab se necessário
crontab deploy/cron/simcc-etl.crontab
```

## Onde Ficam os Snapshots (`storage/raw/`)

Os scrapers gravam os payloads brutos em `STORAGE_DIR/raw/<source>/<YYYYMMDDTHHMMSSZ>/` (por padrão `storage/raw/<source>/<YYYYMMDDTHHMMSSZ>/`), contendo:

- Os arquivos coletados da fonte;
- `manifest.json` com `source`, `collected_at`, `record_count`, `files` e `checksum_sha256`;
- O ponteiro atômico `storage/raw/<source>/latest`, atualizado para o snapshot mais recente.

## Banco próprio do ETL e migração do banco antigo

O simcc-etl não cria nem altera tabelas no Postgres do SIMCC. O estado dele (`etl_runs`, `consistency_reports`, `alembic_version_etl`) fica no SQLite em `DATA_DIR` (volume `simcc_etl_data` no compose). As migrations (`migrations/`) só valem para esse SQLite e rodam sozinhas no startup da API e a cada `simcc-etl run`.

As tabelas antigas que o ETL criava no Postgres não são mais usadas. Depois do deploy, com o ETL parado, remova-as **no write_db e no read_db** (o publish aborta se os schemas de `public` divergirem):

```sql
DROP TABLE IF EXISTS consistency_reports, etl_runs, research_group_ind_prod, alembic_version_etl;
```

Para backup, copie o volume com o container parado, ou use `sqlite3 /app/data/simcc_etl.db ".backup /app/data/backup.db"` com ele rodando.
