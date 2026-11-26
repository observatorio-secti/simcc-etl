# Agendamento via Cron (`simcc-etl`)

Este diretório contém a configuração de `cron` para executar os perfis agendados do **simcc-etl**.

## Perfis e Janelas de Execução

| Perfil | Expressão Cron | Frequência | Comando executado |
| :--- | :--- | :--- | :--- |
| `daily` | `0 2 * * *` | Diariamente às 02:00 | `simcc-etl run --profile daily --triggered-by cron` |
| `monthly` | `0 4 1 * *` | Dia 1 de cada mês às 04:00 | `simcc-etl run --profile monthly --triggered-by cron` |
| `semiannual` | `0 5 1 1,7 *` | Dia 1 de janeiro e julho às 05:00 | `simcc-etl run --profile semiannual --triggered-by cron` |

O wrapper [`run-profile.sh`](run-profile.sh) carrega o `.env` da raiz do repositório (se existir), garante a existência de `logs/` e executa `simcc-etl run --profile "$1" --triggered-by cron` (usando `simcc-etl` no `PATH` ou `poetry run simcc-etl`).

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
