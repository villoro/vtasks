#!/usr/bin/env bash
# Publishes the dbt semantic layer (models + metrics) and the charts/dashboards in this folder to Lightdash.
# Run it from anywhere, on a machine that can reach the NAS (Tailscale) after changing models or content here.
#
#   LIGHTDASH_API_KEY=ldpat_... ./vtasks/vdbt/lightdash/deploy.sh
#
# - LIGHTDASH_API_KEY: personal access token (Lightdash > Settings > Personal access tokens).
# - The MotherDuck token is read from the encrypted vtasks secrets (needs VTASKS_TOKEN, like the pipeline),
#   or pass MOTHERDUCK_TOKEN directly.
# - Only the content in this folder is touched: whatever is edited in the UI is overwritten (`upload --force`).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."   # vtasks/vdbt
: "${LIGHTDASH_API_KEY:?create a personal access token in Lightdash and export LIGHTDASH_API_KEY}"
export LIGHTDASH_URL="${LIGHTDASH_URL:-http://vnas:5011}"
export LIGHTDASH_PROJECT="${LIGHTDASH_PROJECT:-1795eee3-8eaa-431b-b230-e46dcdf763d1}"
CLI="npx --yes @lightdash/cli@3.553.9"   # keep in step with the server version (stacks/lightdash in vnas)

if [[ -z "${MOTHERDUCK_TOKEN:-}" ]]; then
    : "${VTASKS_TOKEN:?export VTASKS_TOKEN (the master key of vtasks secrets.yaml) or MOTHERDUCK_TOKEN}"
    MOTHERDUCK_TOKEN="$(cd ../.. && uv run python -c "from vtasks.common.secrets import read_secret; print(read_secret('MOTHERDUCK_TOKEN'), end='')" 2>/dev/null)"
fi
export MOTHERDUCK_TOKEN

HERE="$PWD"
# `uv run` puts the project's dbt on PATH, which the Lightdash CLI shells out to
uv run --directory ../.. dbt deps --project-dir "$HERE" --profiles-dir "$HERE" >/dev/null
uv run --directory ../.. $CLI deploy --assume-yes --project-dir "$HERE" --profiles-dir "$HERE" --target lightdash
cd "$HERE" && $CLI upload --force
