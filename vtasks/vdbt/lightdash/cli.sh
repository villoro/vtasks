#!/usr/bin/env bash
# The Lightdash CLI at the version of the server (stacks/lightdash in the vnas repo): the single pin used by deploy.sh,
# preview.sh and the `lightdash-lint` prek hook. Handy by hand too: `./vtasks/vdbt/lightdash/cli.sh sql "select 1"`.
set -euo pipefail
# The CLI reports usage to analytics.lightdash.com unless told not to
export LIGHTDASH_CLI_ANALYTICS_DISABLED=true
exec npx --yes @lightdash/cli@3.553.9 "$@"
