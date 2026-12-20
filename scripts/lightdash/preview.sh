#!/usr/bin/env bash
# Try Lightdash changes in a preview project before merging (production is only touched by the hourly flow).
# A preview is a temporary copy of the project on the same server: the semantic layer is compiled from this checkout,
# the MotherDuck connection is copied from production, and the content (charts, dashboards, spaces) is uploaded from
# vtasks/vdbt/lightdash. Previews expire after 30 days.
#
#   ./scripts/lightdash/preview.sh [name]        create or update the preview (default name: the git branch)
#   ./scripts/lightdash/preview.sh stop [name]   delete it
#
# - LIGHTDASH_API_KEY: personal access token of a user with the organization Developer role (enough for previews,
#   not for production).
# - MOTHERDUCK_TOKEN: used by `dbt compile` on this machine (a read-only token is enough). Or VTASKS_TOKEN, and it is
#   read from the encrypted vtasks secrets.
# Then look at it with ./screenshot.py or in the browser (the URLs are printed at the end).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DBT="$ROOT/vtasks/vdbt"
CLI="$ROOT/scripts/lightdash/cli.sh"
: "${LIGHTDASH_API_KEY:?export LIGHTDASH_API_KEY (personal access token, Lightdash > Settings > Personal access tokens)}"
export LIGHTDASH_URL="${LIGHTDASH_URL:-http://vnas:5011}"
# The production project: the preview copies its warehouse connection
export LIGHTDASH_PROJECT="${LIGHTDASH_PROJECT:-1795eee3-8eaa-431b-b230-e46dcdf763d1}"
export CI=true   # no interactive prompts

if [[ "${1:-}" == "stop" ]]; then
    NAME="${2:-$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)}"
    exec "$CLI" stop-preview --name "$NAME"
fi
NAME="${1:-$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)}"

if [[ -z "${MOTHERDUCK_TOKEN:-}" ]]; then
    : "${VTASKS_TOKEN:?export MOTHERDUCK_TOKEN (read-only is enough) or VTASKS_TOKEN}"
    MOTHERDUCK_TOKEN="$(cd "$ROOT" && uv run python -c "from vtasks.common.secrets import read_secret; print(read_secret('MOTHERDUCK_TOKEN'), end='')" 2>/dev/null)"
fi
export MOTHERDUCK_TOKEN

# `uv run` puts the project's dbt on PATH, which the Lightdash CLI shells out to
uv run --directory "$ROOT" dbt deps --project-dir "$DBT" --profiles-dir "$DBT" >/dev/null
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT
# --no-warehouse-credentials: copy the connection from production. --skip-copy-content: the content comes from git.
# --no-combine: the preview is compiled from the whole project, nothing to merge from production.
uv run --directory "$ROOT" "$CLI" start-preview --name "$NAME" --project-dir "$DBT" --profiles-dir "$DBT" \
    --target lightdash --no-warehouse-credentials --skip-copy-content --no-combine --assume-yes 2>&1 | tee "$LOG"
PREVIEW="$(sed -n 's/^::set-output name=project_uuid:://p' "$LOG" | tail -1)"
: "${PREVIEW:?could not read the preview project uuid from the CLI output}"

"$CLI" upload --project "$PREVIEW" --force --path "$DBT/lightdash"

echo
echo "Preview '$NAME': $PREVIEW"
for dashboard in "$DBT"/lightdash/dashboards/*.yml; do
    echo "  $LIGHTDASH_URL/projects/$PREVIEW/dashboards/$(sed -n 's/^slug: //p' "$dashboard")/view"
done
echo "Screenshots: uv run --script scripts/lightdash/screenshot.py $PREVIEW"
