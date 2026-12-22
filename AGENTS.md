# AGENTS.md

Guidance for AI agents (and humans) working in this repository.

## What this is

`vtasks` is Arnau Villoro's **personal ELT pipeline**. It extracts data from various
personal sources (MEGA S4 object storage, Google Sheets, Google Calendar, CoinGecko,
Indexa Capital), keeps KeePass backups across MEGA and Dropbox,
loads it into DuckDB / MotherDuck, transforms it with **dbt**, and exposes the result to
**Lightdash** for analysis (it replaced Metabase in 2026-12). Everything is orchestrated with **Prefect 3** and runs hourly on
the author's NAS.

The acronym order is intentional: this is **E-L-T** (extract → load raw → transform with
dbt), not classic ETL.

## High-level architecture

```
sources (APIs, S4, GSheets, GCal)
        │  extract + load raw          (vtasks/jobs/*)
        ▼
   DuckDB / MotherDuck  (raw__* schemas)
        │  transform                   (vtasks/vdbt — dbt project)
        ▼
   staging → core → marts schemas
        │  sync / upload               (vtasks/jobs/local/maintain.py)
        ▼
   MotherDuck  ──►  Lightdash (visualization, vtasks/vdbt/lightdash)
```

Orchestration entrypoint: [`vtasks/schedules/hourly.py`](vtasks/schedules/hourly.py).
The `hourly` flow runs phases **in order**: `maintain` → `updates` → `export` →
`run_dbt` → `post_dbt`. Each phase runs a list of subflows and fails the parent if any
child fails (see `run_flows`). A failed phase does not stop the next one (`run_dbt` can fail and `post_dbt` still
runs), the `hourly` run just ends as failed.

**Alerting:** `hourly` pings Healthchecks.io (`vtasks/common/healthchecks.py`): `start`, then success or `fail`. An
e-mail goes out when a run fails or when no run finishes in time (worker or server down, schedule paused). The `fail`
body is the failed state's message: `run_flows` builds it as a tree (phase, then flow, then its exception; failed dbt
nodes under `run_dbt`), so keep exception messages short and specific, they are what the e-mail shows. Pings only
happen on the NAS (`is_pro`), never locally or in CI. The ping URL is the secret `HC_PING_URL`, the only credential a
ping needs. If the check is recreated in Healthchecks, save its new URL there. The check is `vtasks-hourly` in the
vnas repo (`stacks/alerts/checks.json`). A ping that fails after its retries raises, so the run goes red: no alerting is
a failure too.

`post_dbt` also publishes the Lightdash models and content (`vtasks/vdbt/python/lightdash.py`, content in
`vtasks/vdbt/lightdash/`). It only does something on the NAS once `LIGHTDASH_API_KEY` is set, and only when the dbt
project changed. See `vtasks/vdbt/lightdash/README.md`.

## Repository layout

| Path | Purpose |
|------|---------|
| `vtasks/common/` | Shared helpers: DuckDB IO (`duck.py`), Google Sheets (`gsheets.py`), MEGA S4 (`s4.py`), read-only MEGA client (`mega.py`), Dropbox (`dropbox.py`, only used by the backups), secrets (`secrets.py`), paths/env detection (`paths.py`), logging (`logs.py`), text utils (`texts.py`). |
| `vtasks/jobs/` | One folder per data source. Each is a set of Prefect `@flow`/`@task` functions. `main.py` usually exposes the top-level flow. |
| `vtasks/jobs/local/maintain.py` | DuckDB↔MotherDuck sync / upload flows. |
| `vtasks/schedules/hourly.py` | The hourly orchestration flow (main entrypoint). |
| `vtasks/vdbt/` | The dbt project (`dbt_project.yml`, `models/`, `macros/`, `profiles.yml`). |
| `vtasks/vdbt/python/` | Python wrapper that invokes dbt programmatically via `dbtRunner` and surfaces logs through Prefect (`run.py`, `dbt_utils.py`, `log_utils.py`, `paths.py`), and the Lightdash publish flow (`lightdash.py`). |
| `vtasks/vdbt/lightdash/` | Lightdash charts, dashboards and spaces as code (only what is published). |
| `scripts/` | Standalone, non-pipeline utilities (Calibre book sync, log parsing, subscriptions, hardware monitor, Lightdash CLI/preview/screenshot helpers in `scripts/lightdash/`). Not part of the Prefect flows. |
| `.github/` | CI workflow, Docker image for the Prefect server, version-bump scripts. |
| `prefect.yaml` | Prefect deployment definitions (one per flow). |
| `secrets.yaml` | Secrets, **encrypted at rest** with `vcrypto` (Fernet). Safe to commit. |

## Storage providers

- **MEGA S4** (S3-compatible, accessed with `boto3` via `vtasks/common/s4.py`): bucket `vtasks`.
  - `gcal/`: Google Calendar `token.pickle` (it rotates, so it is downloaded and re-uploaded
    every run) and monthly `backups/YYYY_MM.parquet`.
  - `money_lover/`: the Money Lover CSV uploaded from the phone (`MoneyLover-YYYY-MM-DD.csv`)
    and the yearly parquet backups (`<year>/<date>.parquet`). Loaded into `raw__s4.money_lover`.
  - The client picks the first reachable region (`ENDPOINTS`) once, when it is created.
    Real errors (credentials, missing bucket) are raised, not retried in other regions.
- **MEGA** (`vtasks/common/mega.py`): pure python, **read-only** client for a second account
  that only has the KeePass folder shared with it (no 2FA). Not an official SDK: login v2,
  share keys come from the `^!keys` key manager attribute. Never write to MEGA.
- **Dropbox** (`vtasks/common/dropbox.py`): only used by `vtasks/jobs/backups` for the shared
  family KeePass folders.
- **Backups flow** (`vtasks/jobs/backups`): `copy` first, then `backup_files`, then
  `clean_backups`. `CopyTask` locations are `provider:path` (`mega:KeePass/Arnau.kdbx`,
  `dropbox:/Casa/KeePass/Arnau.kdbx`). A `mega:` destination is rejected.

## dbt project (`vtasks/vdbt`)

Layered following dbt conventions, with schema-per-layer:

- **staging** (`stg__*`): `base_*` (1:1 with source, ephemeral) → `stg_*` (cleaned, materialized as table). Sources declared in `_sources.yml` files reference `raw__*` schemas.
- **core** (`core__*`): business entities, e.g. `core_expensor__investments`.
- **marts** (`marts__*`): final consumption tables for Lightdash. Their `meta.metrics` blocks are the Lightdash
  semantic layer.

Naming convention: `<layer>_<domain>__<entity>.sql` (e.g. `marts_expensor__totals.sql`).
Account lists for the "expensor" domain are configured as dbt `vars` in `dbt_project.yml`.

dbt is **not** run via the `dbt` CLI in production — it is invoked from Python
(`vtasks/vdbt/python/run.py:run_dbt`), which runs `clean → deps → [debug] → build →
source freshness` and selects the target automatically (`md` on NAS, `local` elsewhere).

## Lightdash (`vtasks/vdbt/lightdash`)

Everything is in [`vtasks/vdbt/lightdash/README.md`](vtasks/vdbt/lightdash/README.md): publishing, the change
workflow, credentials and the style guide (grid, vtint colors). The essentials:

- **Git is the source of truth** for charts and dashboards: commit the YAML. This overrides the generic Lightdash
  agent skill, which says not to commit downloaded content.
- **Never publish to production yourself.** Merging to `main` publishes at the next hourly run. To try a change, use a
  preview project: `scripts/lightdash/preview.sh` (create/update, named after the branch) and
  `preview.sh stop`, then look at it with `uv run --script scripts/lightdash/screenshot.py <preview uuid> <slug>`
  and read the PNGs.
- **Every PR that changes Lightdash content (or the models behind it) links its preview**: the dashboard URLs that
  `preview.sh` prints, and screenshots of what changed. Only a really tiny change (a typo in a title) can skip it. The
  repo is public and the dashboards show personal data, so never attach screenshots to the PR: link a private page
  (agents: a private claude.ai artifact) and keep the preview alive until the PR is merged.
- Read the README's "Gotchas" before writing chart YAML: several options fail silently.
- Use `scripts/lightdash/cli.sh` for every Lightdash CLI call: it is pinned to the server version and turns the
  CLI telemetry off. `cli.sh lint --path vtasks/vdbt/lightdash` validates the YAML (also a prek hook);
  `cli.sh sql "..." -o <file>` queries the warehouse through Lightdash (CSV output). Run `source scripts/lightdash/env.sh`
  first: the scripts only read environment variables.
- Chart and dashboard YAML keys must stay sorted alphabetically; the dashboard grid is 36 columns wide.

## Environment detection (important)

`vtasks/common/paths.py` infers the environment **once at import** into `ENV`:

- `GITHUB_ACTIONS` env var present → `"github"`
- Windows → `"local"`
- `/mnt/duckdb` exists → `"nas"` (this is "production", `is_pro() == True`)
- otherwise → raises `RuntimeError`

`is_pro()` gates production behavior: connecting to MotherDuck vs. a local
`.duckdb/villoro.duckdb` file, choosing the dbt target, and whether marts get uploaded to
MotherDuck. When testing locally you are **not** `pro`, so MotherDuck is skipped unless
`use_md=True` is passed explicitly.

## Secrets

- Stored encrypted in `secrets.yaml`, decrypted at runtime by `vcrypto`.
- The master key comes from the `VTASKS_TOKEN` environment variable (see the README,
  "Secrets", for how it is kept locally). Agents usually don't have it: ask the user to run
  anything that needs to decrypt or save a secret.
- Access via `from vtasks.common.secrets import read_secret` / `export_secret` / `save_secret`.
- Current secrets: `DROPBOX_TOKEN`, `GCAL_JSON`, `GSPREADSHEET_JSON`, `INDEXA_TOKEN`,
  `MOTHERDUCK_TOKEN`, `S4_ACCESS_KEY`, `S4_SECRET_KEY`, `MEGA_USER`, `MEGA_PASSWORD`, `HC_PING_URL`.
- Google service-account JSON and similar credentials are materialized on demand into
  `.auth/` (gitignored).

## Conventions

- **Logging:** always `from vtasks.common.logs import get_logger; logger = get_logger()`.
  `get_logger` returns the Prefect run logger when inside a flow/task, otherwise loguru.
  Prefer f-string `{var=}` debug style as used throughout.
- **Prefect:** name flows/tasks explicitly with dotted names
  (`@flow(name="crypto")`, `@task(name=f"{FLOW_NAME}.update_expensor")`).
- **DuckDB writes:** go through `vtasks/common/duck.py:write_df` (modes: `overwrite`,
  `append`, `merge`). Every write adds `_exported_at` and `_n_updates` columns.
- **External API calls:** wrap in retries/backoff (see `gsheets.retry_on_exception`,
  `backoff` dependency).
- **Imports:** sorted by `reorder-python-imports` (one import per line). Formatting/linting
  by `ruff`. Don't hand-format imports — let the hooks do it.
- **dbt model files** always come paired with a `.yml` describing columns/tests.

## Tooling & commands

Dependency management is **uv**; git hooks via **prek** (a pre-commit runner).

```bash
# setup
uv venv .venv
uv pip install --editable .
prek install

# update deps (regenerates requirements.txt via the uv-export hook)
uv lock --upgrade && uv sync

# run the full hourly pipeline locally
uv run python -m vtasks.schedules.hourly

# same, skipping steps: skip_gcal, skip_maintain, skip_updates (also parameters of the `_hourly` deployment)
uv run python -c "from vtasks.schedules.hourly import hourly; hourly(skip_gcal=True)"

# run a single job (module execution keeps relative imports working)
uv run python -m vtasks.jobs.crypto.main

# run dbt through the python wrapper
uv run python -m vtasks.vdbt.python.run

# version bump (updates pyproject.toml, prefect.yaml, dbt_project.yml together)
uvx bump-my-version bump [major|minor|patch]
```

`requirements.txt` is **generated** from `uv.lock` by a prek hook — never edit it by hand.

## CI

`.github/workflows/CI.yaml` runs on pull requests:

- `pre_commit` — runs all prek/pre-commit hooks (ruff, reorder-imports, yamlfmt, etc.).
- `labeler` — auto-labels the PR.
- `check_version` — enforces a version bump (via `villoro/vhooks`).
- `integration_tests` — installs deps and **runs the actual hourly flow end-to-end**
  (gated to changes under `vtasks/**`). There are **no unit tests** — this run is the test.

`integration_tests` hits live APIs, so it fails now and then for reasons unrelated to the PR (CoinGecko answering 429,
for example). Read the failed log before changing anything: if dbt passed and only an external call failed, rerun it
with `gh run rerun <run id> --failed`.

## Deployment

Manual, by design (the author does not give GitHub Actions access to the NAS):

```bash
set PREFECT_API_URL=http://vnas:6003/api   # NAS, reachable over Tailscale
uv run prefect --no-prompt deploy --all
```

Deployments and their schedules are defined in `prefect.yaml`.

## Working here

How the author likes changes done (learned over several PRs):

- **One PR per topic**, opened by the agent and left for the author to review and merge (squash). Don't merge or enable
  auto-merge unless told to.
- **Every PR bumps the version exactly once** (`uvx bump-my-version bump patch`, then `uv lock`). CI's
  `check_version` wants the version one step above `main`: no bump fails, and so do two. With two PRs open at once,
  the second one to merge has to rebase, take `main`'s version files and bump once again.
- **Run the hooks twice** before committing (`prek run`, `git add -A`, `prek run`): yamlfmt and ruff rewrite files on
  the first pass.
  If a hook still fails on every pass, two hooks are undoing each other: a module docstring followed by imports does
  that (reorder-python-imports drops the blank line, ruff-format adds it back). Use a `#` comment header instead, like
  `vtasks/common/mega.py`.
- `gh pr edit` fails on this repo (classic Projects deprecation): change PR titles and bodies with
  `gh api -X PATCH repos/villoro/vtasks/pulls/<n> -F body=@file`.
- **Fix data at the source.** No seeds or CASEs in dbt to rename typos or aliases: a wrong name should show up wrong in
  the dashboards, so it gets fixed where it was entered.
- **Ask with options.** For taste decisions (colors, layouts) build two or three proposals and show them (see the
  Lightdash README) instead of asking in the abstract.
- **Write down what you learn**: a gotcha or a convention that took time to find goes in this file or in the README of
  the folder it is about, in the same PR.

## Gotchas for agents

- **No real test suite.** Verifying behavior usually means running a flow/module, which
  hits live external services and needs decryptable secrets (`VTASKS_TOKEN`). Be careful
  about side effects (it writes to real Google Sheets and MotherDuck).
- Lightdash work does **not** need `VTASKS_TOKEN`: a Lightdash token and a MotherDuck token are enough (see the
  Lightdash README, "Changing charts and dashboards"). Check `keyring` service `lightdash-agent` before asking the user: `source scripts/lightdash/env.sh` loads it. On a
  new machine the credentials have to be copied once (README, "Credentials on a new machine"); never use the
  publisher's token from the vnas repo, it can deploy to production.
- MotherDuck may still hold tables of models that were deleted (e.g. `_marts__books.marts_books__monthly_trends`):
  check `models/` before relying on a table you found in the warehouse.
- `paths.ENV` is computed at import time; changing env vars after import has no effect.
- Running modules with `python path/to/file.py` will break relative imports — always use
  `python -m vtasks.<...>`.
- `requests` and `loguru` are imported directly but are only transitive dependencies (not
  declared in `pyproject.toml`).
- Windows is a first-class local environment (the repo lives on `C:\`); `paths.py`
  normalizes `\` → `/` for DuckDB paths. Keep cross-platform behavior in mind.
