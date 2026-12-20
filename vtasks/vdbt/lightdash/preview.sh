#!/usr/bin/env bash
# Try Lightdash changes in a preview project before merging (production is only touched by the hourly flow).
# A preview is a temporary copy of the project on the same server: the semantic layer is compiled from this checkout,
# the MotherDuck connection is copied from production, and the content (charts, dashboards, spaces) is uploaded from
# this folder. Previews expire after 30 days.
#
#   ./vtasks/vdbt/lightdash/preview.sh [name]        create or update the preview (default name: the git branch)
#   ./vtasks/vdbt/lightdash/preview.sh stop [name]   delete it
#
# - LIGHTDASH_API_KEY: personal access token of a user with the organization Developer role (enough for previews,
#   not for production).
# - MOTHERDUCK_TOKEN: used by `dbt compile` on this machine (a read-only token is enough). Or VTASKS_TOKEN, and it is
#   read from the encrypted vtasks secrets.
# Then look at it with ./screenshot.py or in the browser (the URLs are printed at the end).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."   # vtasks/vdbt
HERE="$PWD"
CLI="$HERE/lightdash/cli.sh"
: "${LIGHTDASH_API_KEY:?export LIGHTDASH_API_KEY (personal access token, Lightdash > Settings > Personal access tokens)}"
export LIGHTDASH_URL="${LIGHTDASH_URL:-http://vnas:5011}"
# The production project: the preview copies its warehouse connection
export LIGHTDASH_PROJECT="${LIGHTDASH_PROJECT:-1795eee3-8eaa-431b-b230-e46dcdf763d1}"
export CI=true   # no interactive prompts

if [[ "${1:-}" == "stop" ]]; then
    NAME="${2:-$(git rev-parse --abbrev-ref HEAD)}"
    exec "$CLI" stop-preview --name "$NAME"
fi
NAME="${1:-$(git rev-parse --abbrev-ref HEAD)}"

if [[ -z "${MOTHERDUCK_TOKEN:-}" ]]; then
    : "${VTASKS_TOKEN:?export MOTHERDUCK_TOKEN (read-only is enough) or VTASKS_TOKEN}"
    MOTHERDUCK_TOKEN="$(cd ../.. && uv run python -c "from vtasks.common.secrets import read_secret; print(read_secret('MOTHERDUCK_TOKEN'), end='')" 2>/dev/null)"
fi
export MOTHERDUCK_TOKEN

# `uv run` puts the project's dbt on PATH, which the Lightdash CLI shells out to
uv run --directory ../.. dbt deps --project-dir "$HERE" --profiles-dir "$HERE" >/dev/null
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT
# --no-warehouse-credentials: copy the connection from production. --skip-copy-content: the content comes from git.
uv run --directory ../.. "$CLI" start-preview --name "$NAME" --project-dir "$HERE" --profiles-dir "$HERE" \
    --target lightdash --no-warehouse-credentials --skip-copy-content --assume-yes 2>&1 | tee "$LOG"
PREVIEW="$(sed -n 's/^::set-output name=project_uuid:://p' "$LOG" | tail -1)"
: "${PREVIEW:?could not read the preview project uuid from the CLI output}"

"$CLI" upload --project "$PREVIEW" --force --path "$HERE/lightdash"

echo
echo "Preview '$NAME': $PREVIEW"
for dashboard in "$HERE"/lightdash/dashboards/*.yml; do
    echo "  $LIGHTDASH_URL/projects/$PREVIEW/dashboards/$(sed -n 's/^slug: //p' "$dashboard")/view"
done
echo "Screenshots: uv run --script vtasks/vdbt/lightdash/screenshot.py $PREVIEW"
