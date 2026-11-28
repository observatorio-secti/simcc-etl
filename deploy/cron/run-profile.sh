#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "Uso: $0 <daily|monthly|semiannual>" >&2
    exit 2
fi

PROFILE="$1"
case "$PROFILE" in
    daily|monthly|semiannual)
        ;;
    *)
        echo "Perfil inválido: '$PROFILE'. Use daily, monthly ou semiannual." >&2
        exit 2
        ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$REPO_DIR"

mkdir -p logs

# Por padrão roda dentro do container `etl`, para usar o mesmo banco do ETL
# (SQLite em /app/data), os mesmos locks e o mesmo storage que a API.
# SIMCC_ETL_LOCAL=1 roda no host (desenvolvimento); nesse caso o histórico e
# os locks ficam em ./data e não são vistos pela API em container.
if [[ "${SIMCC_ETL_LOCAL:-0}" != "1" ]]; then
    exec docker compose exec -T etl \
        simcc-etl run --profile "$PROFILE" --triggered-by cron
fi

if [[ -f .env ]]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
fi

if command -v simcc-etl >/dev/null 2>&1; then
    exec simcc-etl run --profile "$PROFILE" --triggered-by cron
fi

exec poetry run simcc-etl run --profile "$PROFILE" --triggered-by cron
