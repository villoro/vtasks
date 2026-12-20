#!/usr/bin/env bash
# Publishes the dbt semantic layer (models + metrics) and the charts/dashboards in vtasks/vdbt/lightdash to production.
# Normally the hourly flow does this after a merge; this is for setup, or from a machine that can reach the NAS
# (Tailscale) when that is not enough. Run it from anywhere:
#
#   LIGHTDASH_API_KEY=ldpat_... ./scripts/lightdash/deploy.sh
#
# - LIGHTDASH_API_KEY: personal access token (Lightdash > Settings > Personal access tokens).
# - The MotherDuck token is read from the encrypted vtasks secrets (needs VTASKS_TOKEN, like the pipeline),
#   or pass MOTHERDUCK_TOKEN directly.
# - Only the Git-managed content is touched: whatever is edited in the UI is overwritten (`upload --force`).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DBT="$ROOT/vtasks/vdbt"
CLI="$ROOT/scripts/lightdash/cli.sh"   # pinned to the server version
: "${LIGHTDASH_API_KEY:?create a personal access token in Lightdash and export LIGHTDASH_API_KEY}"
export LIGHTDASH_URL="${LIGHTDASH_URL:-http://vnas:5011}"
export LIGHTDASH_PROJECT="${LIGHTDASH_PROJECT:-1795eee3-8eaa-431b-b230-e46dcdf763d1}"

if [[ -z "${MOTHERDUCK_TOKEN:-}" ]]; then
    : "${VTASKS_TOKEN:?export VTASKS_TOKEN (the master key of vtasks secrets.yaml) or MOTHERDUCK_TOKEN}"
    MOTHERDUCK_TOKEN="$(cd "$ROOT" && uv run python -c "from vtasks.common.secrets import read_secret; print(read_secret('MOTHERDUCK_TOKEN'), end='')" 2>/dev/null)"
fi
export MOTHERDUCK_TOKEN

# `uv run` puts the project's dbt on PATH, which the Lightdash CLI shells out to
uv run --directory "$ROOT" dbt deps --project-dir "$DBT" --profiles-dir "$DBT" >/dev/null
uv run --directory "$ROOT" "$CLI" deploy --assume-yes --project-dir "$DBT" --profiles-dir "$DBT" --target lightdash
"$CLI" upload --force --path "$DBT/lightdash"
