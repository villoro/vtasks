# Lightdash content

BI for the dbt marts, served by the Lightdash instance on the NAS (`http://vnas:5011`, stack `stacks/lightdash`
in the `vnas` repo). It replaces Metabase.

- **Semantic layer**: the `meta.metrics` blocks in `models/marts/**/*.yml` (date columns get day/week/month/year
  dimensions automatically). Warehouse: MotherDuck, through the `lightdash` target in `../profiles.yml`
  (a dedicated target because the Lightdash CLI needs the token in the profile and a non-empty schema;
  `macros/generate_schema_name.sql` keeps the real schema names `_marts__*`).
- **Charts and dashboards as code**: `charts/`, `dashboards/` and `spaces/` here. One space and dashboard per
  topic: Books, Calendar, Expensor, FraVi, Fra Work, Home (the renovation: the `Home` account after the purchase day
  against the accepted budgets of the `Pressupostos` sheet, see below). They were migrated from the Metabase export.
- **Publishing** (`vtasks/vdbt/python/lightdash.py`, runs on the NAS worker only):
  - The hourly flow runs `lightdash.deploy` as part of `post_dbt`, even if dbt fails (the hourly run still reports the
    dbt failure). It hashes the tracked dbt and Lightdash publishing inputs, including the committed dbt package lock,
    plus the destination project, URL, and CLI version. The hash ignores generated files and the dbt release version.
    A publish starts by removing `/mnt/duckdb/.lightdash-published` and restores it only once both commands succeed.
    The next hourly run retries a failed or partial publish.
  - The unscheduled deployment `lightdash.deploy/lightdash.deploy` always publishes (`force=true`). Use it after
    upgrading Lightdash or restoring its database, since those don't change anything in git.
  - It does nothing in CI or locally, and on the NAS until `LIGHTDASH_API_KEY` is set (vnas repo,
    `docs/lightdash.md`). One publish at a time (a run waits up to 5 minutes for another one), each command has a
    timeout (deps 2, deploy 5, upload 2 minutes) and the CLI's own telemetry is off.
  - `scripts/lightdash/deploy.sh` remains available for setup and for use from a machine that can reach Lightdash.
  - UI edits to Git-managed content are overwritten the next time it is published, so edit the YAML (or edit in the
    UI, then `scripts/lightdash/cli.sh download` and commit the result).
- **Git is the source of truth** for the content here (unlike the default Lightdash workflow, where the server is and
  downloads are throwaway copies). Every chart and dashboard in production comes from this folder.

## Files

This folder only holds what is published: `charts/`, `dashboards/` and `spaces/`, one YAML per chart, dashboard and
space (and this README, which is not). The local tooling lives in `scripts/lightdash/`:

| File | What |
|------|------|
| `cli.sh` | The Lightdash CLI pinned to the server version (the only pin in this repo), telemetry off |
| `env.sh` | `source` it to load the agent credentials from the keyring into the environment |
| `deploy.sh` | Manual publish to production (setup, or from a machine that can reach Lightdash) |
| `preview.sh` | Create/update/delete a preview project from this checkout |
| `screenshot.py` | Screenshots of dashboards (any project), to review without a browser |

The commands below run from the repo root.

## Changing charts and dashboards

1. Edit the YAML. Keep keys sorted alphabetically at every level (the CLI writes them that way and warns otherwise) and
   check string filter values against the data (`scripts/lightdash/cli.sh sql "select distinct ..."`): a wrong case silently returns
   nothing.
2. `prek run lightdash-lint --all-files` (also runs on commit and in CI): schema validation, no server needed.
3. Preview it: `scripts/lightdash/preview.sh` creates (or updates) a preview project named after the git branch, compiled from this
   checkout, with the production MotherDuck connection and all the content in this folder. It prints the dashboard
   URLs. Production is not touched.
4. Look at it: `uv run --script scripts/lightdash/screenshot.py <preview uuid> books` (or open the URLs).
5. Open the PR with the preview link. **Mandatory** for any change to the content or to the models behind it (only a
   really tiny change, like a typo in a title, can skip it): the dashboard URLs, and screenshots of every tab that
   changed (before and after when it is a redesign). The repo is public and the dashboards show personal data: never
   attach the screenshots to the PR, link a private page with them (agents: a private claude.ai artifact).
   Merging publishes to production at the next hourly run.
6. After merging, delete by hand in production the charts the PR removed or renamed: `upload` adds and updates, it
   never deletes. List them in the PR.
7. `scripts/lightdash/preview.sh stop` once merged (previews also expire after 30 days).

Editing in the UI of a preview is fine to explore: download it with
`scripts/lightdash/cli.sh download --project <preview uuid> --dashboards <slug> --path <scratch dir>` and copy what you want back here.

### dbt changes that are not in MotherDuck yet

A preview reads the production warehouse, so a new model or column only exists there after the PR merges and dbt runs.
To preview it before (without writing to MotherDuck), temporarily point the model at its compiled SQL on the tables
that do exist: add `meta.sql_from: "(<compiled SELECT>)"` to the model YAML (refs replaced by
`villoro._marts__<domain>.<table>`, Jinja rendered), run `preview.sh`, and restore the YAML. **Never commit
`sql_from`.** Without warehouse credentials the preview types the columns of a new model as strings, so give them
`meta.dimension.type` (`date`, `number`...) in the YAML; `data_type` is not enough.

- Compile without touching MotherDuck: `uv run dbt compile --project-dir vtasks/vdbt --profiles-dir vtasks/vdbt
  --target lightdash --no-populate-cache --no-introspect --select <models>` (without the two flags it fails with
  `setting 'motherduck_token' can only be set during initialization`). The SQL lands in `vtasks/vdbt/target/compiled/`.
- Write the `sql_from` value with a YAML-safe quoting (`json.dumps` of the string works): compiled SQL has single quotes.
- A new raw source that is not loaded yet (a new Google Sheet) can be replaced by an inline `(VALUES ...)` subquery
  in the `sql_from`, typed from the sheet.

### Proposals

For taste decisions (colors, layout), show options instead of asking in the abstract: generate the variants as extra
charts and a temporary dashboard (slugs starting with `zz-`, one tab per option) next to the real content, preview,
screenshot, and delete them before committing. The author picks from the screenshots or the live preview.

Credentials (environment variables):

- `LIGHTDASH_API_KEY`: personal access token. A user with the **organization Developer role** can create previews but
  can't deploy to production, which is what an agent should use. Never use the publisher's token
  (`LIGHTDASH_API_KEY` in the vnas `prefect-worker` stack): it can deploy to production.
- `MOTHERDUCK_TOKEN`: only for `dbt compile` on your machine. MotherDuck's free tier has no read-only tokens, so this is
  a normal token: create a separate one for agents (MotherDuck > Settings > Tokens) so it can be revoked without
  touching the pipeline.
- `LIGHTDASH_EMAIL` / `LIGHTDASH_PASSWORD`: only for `screenshot.py`, the UI does not accept tokens.
- `LIGHTDASH_URL` and `LIGHTDASH_PROJECT` have defaults in the scripts (`preview.sh`, `env.sh`).

### Credentials on a new machine

They live in the OS keyring, service `lightdash-agent`, users `api_key`, `motherduck_token`, `email` and `password`
(the dedicated user `lightdash-agent@villoro.com`, org Developer role, no project role). They are **not** in git or SOPS
(Lightdash shows a token only once), so a new machine needs them copied once:

1. Check what is missing: `source scripts/lightdash/env.sh` (loads them into the environment without printing, and
   reports the missing ones). Then `scripts/lightdash/cli.sh sql "select 1" -o <file>` proves the token works.
2. On a machine that has them, export them encrypted to the new machine's age public key (the one in the vnas
   `.sops.yaml`, **not** the `# public key` comment in `keys.txt`, which can be stale) and paste the block to the agent:
   ```bash
   R=$(grep -o 'age1pq1[a-z0-9]*' ~/GIT/vnas/.sops.yaml | head -1)
   uv run --with keyring python -c "
   import keyring, json
   print(json.dumps({u: keyring.get_password('lightdash-agent', u) for u in ['api_key','motherduck_token','email','password']}))" | age -r "$R" -a
   ```
   The agent decrypts with `age -d -i ~/.config/sops/age/keys.txt` and writes each value with
   `keyring.set_password('lightdash-agent', <user>, <value>)`, never printing them.
3. A new machine's SOPS key is the one from KeePass, restored to `~/.config/sops/age/keys.txt` (see `docs/secrets.md`
   in the vnas repo). A freshly generated key is not a recipient and decrypts nothing.
4. Lost token: log in as `lightdash-agent` (or as admin, see the vnas `docs/lightdash.md`), create a new personal access
   token, and store it with `keyring.set_password`.

The Lightdash agent skill (chart and dashboard YAML reference, version-matched with the CLI) is not committed. Install
it outside the repo when needed: `scripts/lightdash/cli.sh install-skills --path <dir>` and read
`<dir>/.claude/skills/developing-in-lightdash/` (ignore the skills about developing Lightdash itself).

### Tooling gotchas

- Run `source scripts/lightdash/env.sh` first in every shell: `cli.sh`, `preview.sh` and `screenshot.py` only read
  environment variables.
- `cli.sh sql "..." -o <file>` needs `-o` and writes a CSV.
- Don't use `cli.sh login`: it can hang. The environment variables are enough.
- `screenshot.py` needs Chromium once: `uvx playwright@1.49.1 install chromium`.
- A throwaway `preview.sh zz-something` plus `preview.sh stop zz-something` is a safe end-to-end check of a new machine
  (about 2 minutes, it does not touch production).

### Home

- **Purchase vs renovation**: Home account expenses on `home.purchase_date` (dbt var, 2026-01-16) or before are the
  purchase and are left out; everything after is the renovation (`marts_expensor__home_costs`).
- **Budgets**: the `Pressupostos` sheet of the `Reforma HZ22` spreadsheet (`raw__gsheets.home_budgets`). Only quotes with
  `Estat` `Acceptat` or `Finalitzat` (works done) count. The sheet has the price without IVA (`Preu brut`), the IVA of each quote (`IVA`, 10% or 21%)
  and the price with IVA (`Preu net`): the budget compared with what was paid is `Preu net`
  (`marts_expensor__home_budget_vs_costs`, one row per category; `marts_expensor__home_monthly` for the cumulative paid
  against the total budget).
- **Categories must match** between the sheet and Money Lover: a category with costs and no budget usually means the
  names differ. Fix the name at the source, not in dbt.
- **Pending**: the `Pendent` column of the sheet, what is known to be still pending to pay for each quote. Expected total
  = paid + pending, and "expected vs budget" = budget - expected total (negative: over budget). Pending is not always
  budget - paid (extras, discounts), which is why it is read from the sheet.
- **Deviation** from the budget (`marts_expensor__home_budget_vs_costs`), in % of the budget per category: paid
  (`paid_deviation_pct`, bar) and paid + pending (`expected_deviation_pct`, dot). Positive is over budget; the gap
  between the bar and the dot is the pending.
- **Category filter**: one dashboard filter for every tile. The tiles read three explores (`home_costs`,
  `home_budget_vs_costs`, `home_monthly`), so the filter maps each tile to the `category` of its own explore with
  `tileTargets`. That is why `marts_expensor__home_monthly` has one row per month **and category**.
- To check a dashboard filter in a preview without a browser, open the dashboard with `?filters=<url-encoded JSON>`:
  the `filters` of `GET /api/v1/dashboards/<slug>?projectUuid=<uuid>` with new `values` (same filter ids).
- **Colors**: the villoro.com brand colors, paid in blue `#3A76FF` and budget in yellow `#FFC33A`; pending alone in vtint
  red 500 `#FF5722`, and paid + pending (expected total) in grey 900 `#1F1F1F`, like other totals.

## Style guide

- **Grid**: 36 columns. Rows of tiles should add up to 36 (KPIs: 4 x 9, two charts: 2 x 18). Avoid long stacks of
  full-width charts: pair related charts side by side, full width only for long time series.
- **Colors**: the [vtint palette](https://github.com/villoro/vpalette/blob/master/vpalette/colors.py) (shades 50 to 950).
  Different things get different hues. Related series of the same thing (raw value and trend, pages and books of one
  language) share the hue with shades far apart (300 and 700, not 500 and 600, which look the same).
  Totals are near black (`grey 900`).
- **KPI tiles** (big numbers) color their value like the series it matches in the charts below: a
  `conditionalFormattings` rule with operator `notNull` and `applyTo: text`. A value with a sign (Home: expected vs
  budget) gets one rule per sign.

| Domain | Value | vtint (base shade) | Hex |
|--------|-------|-------|-----------|
| Books | Español | red 500 | `#FF5722` |
| Books | Català | blue 500 | `#3B82F6` |
| Books | English | green 500 | `#22C55E` |
| Books | Italiano | amber 500 | `#FFC107` |
| Fra Work | MG | green 500 | `#22C55E` |
| Fra Work | MQ | indigo 500 | `#6366F1` |
| Fra Work | HZ22 | orange 500 | `#FF9800` |
| Fra Work | Gestione | pink 500 | `#EC4899` |
| Fra Work | Other | grey 300 | `#C4C4C4` |
| Any | Total | grey 900 | `#1F1F1F` |

**Expensor and FraVi** keep the colors of the old expensor HTML reports (`2025_02.html`): incomes green 500
`#22C55E`, expenses red 500 `#FF5722`, result amber `#FFC107` (the same hues, light, for raw months behind a trend),
total worth black, liquid blue `#3B82F6`, investments brown `#795548` and savings ratio purple `#A855F7`. Newer than the
reports, and picked to stay apart from black: financial worth (liquid + investments) indigo 600 `#2326EB`, invested
pink 400 `#F06BAD`, and the home in teal, equity 700 `#0C6E63` and debt 200 `#91F3E8`. Categories and investment types
use the reports' palette too (the full list is in the charts, `groupColorOverrides` and series colors). Ratios are lines
(the raw months light, the trend strong), never areas. Stacks put the big everyday categories (Rent, Utilities, Supermarket...) at the bottom.

**Calendar** is the exception: it uses the Google Calendar default colors of each calendar, so the dashboard looks
like the calendar itself. Where two related calendars look alike, the second one moves to a far-apart color of the same
family (marked with *). Series follow the calendar list order (by prefix), the first one at the bottom of stacks and
first in legends. The main calendar (`villoro7`) is left out of every chart. Raw weekly hours behind a trend line are
light grey (`#D4D4D4`), the trend has the calendar color.

| Calendar | Hex |
|----------|-----------|
| 05_Sport | `#F09300` |
| 11_Paid work | `#D50000` |
| 12_Work * | `#F06292` |
| 21_Class | `#0B8043` |
| 22_Practices | `#33B679` |
| 23_Study | `#7CB342` |
| 31_Leisure | `#3F51B5` |
| 32_Videogames * | `#039BE5` |
| 33_TV | `#7986CB` |
| 34_Books | `#B39DDB` |
| 41_CP * | `#8E24AA` |
| 51_Exams | `#E4C441` |
| 71_Other | `#C4C4C4` |
| 72_Meetings * | `#795548` |

- **Lines vs areas**: ratios and anything that is not a part of a whole are lines, not areas. A raw series goes light
  behind its trend, in the same hue. Lines on one chart must stay apart from the black total (dark greys, asphalt and
  brown were too close).
- **Series order**: with time on the axis, put the less common series at the bottom of stacks (Books: Italiano,
  Català, Español, English from bottom to top). The first pivot value is the bottom of the stack.
  Wealth: Home, then Liquid, Savings, Deposit, then Funds, ETF, PP, Stocks, Crypto, P2P.
- **Dashboard config**: set `isDateZoomDisabled: true` (yearly charts look broken at a lower grain) and add filters
  with `tileTargets` for tiles that use other explores (`false` excludes a tile). Use tabs for separate pages.

## Gotchas

Things that fail silently (lint passes, the chart is just wrong):

- **`layout.yField` must list every metric the series draw**, otherwise only the first one is drawn.
- Series take `name`, `stack`, `areaStyle`, `showSymbol` and `smooth`, but not `lineStyle` or `step`: there is no
  line width. To highlight one line (the current year), show its points (`showSymbol: true`) and give it a shade far
  from the rest.
- **Series are drawn in the order they are listed**, the last one on top (also the legend order). Put the ones that
  matter most last (year over year: the oldest first, so newer years cover older ones).
- **Pivoted charts ignore metric sorts and limits** (the groups come out alphabetically). For a top N, use one series
  and put the group in a dimension instead (Fra Work's `studio_project`).
- **Stacked areas break on missing rows**: a group without a row in some month becomes a null and the stack jumps.
  Densify in dbt (a row per group and month, 0 when empty), as `marts_expensor__accounts_values` does. Lightdash has
  no option to fill with zeros.
- A chart used in two tabs of a dashboard needs a different `tileSlug` in each tile.
- **Tiles have no background color.** Neither dashboard tiles nor big numbers have an option for it, and
  `applyTo: cell` in a big number's conditional formatting only colors the value (same as `text`).
- **Sankey charts have no color options.** Nodes take the colors of the chart's palette by column (column 0 the
  first color, column 1 the second...) and every link takes the color of its source node. A palette is an
  organization object (admins only), so palettes are code in the `vnas` repo (`stacks/lightdash/palettes.json`,
  created by its `post-deploy.sh`), and chart YAML can't reference one. Assign it to the chart once in the UI or with
  the API (`PATCH /api/v1/saved/<chart uuid>` with `colorPaletteUuid`, a developer can): `upload --force` keeps it.
  Redo it if the chart is ever deleted and created again. Expensor's "Where the money goes" uses the palette **Expensor flows**: grey 300 `#C4C4C4` (income categories),
  green 500 `#22C55E` (Incomes), red 500 `#FF5722` (Expenses and Savings), red 200 `#FFBDA8` (expense categories).
- Additional dimensions (`meta.additional_dimensions`) get the field id `<table>_<name>`.
- "The last N periods, including the current one": an `or` group of `inThePast` N-1 (`completed: true`) and
  `inTheCurrent` (`values: [1]`, `completed: false`). With `completed: true` alone the current period is left out,
  with `completed: false` it is a rolling window that cuts the first period.
- Big numbers compare row 1 with row 2: sort by the date descending and set `limit: 2`.
- A model that is only right for one value of a dimension at a time (Expensor flows, netted per `period`) gets a
  **required** dashboard filter with a default value (`required: true`, `values: [Last 12 months]`) and
  `tileTargets: false` for the other tiles. A default that names a fixed date goes stale: give the model a rolling
  value instead ("Last 12 months").
- Big redesigns are easier with a throwaway Python script that writes the YAML (constants for the colors, helpers for
  series and tiles). Keep it out of the repo: the committed YAML is the source of truth, and small changes are edited
  in place.
- Check string filter values against the data: a wrong case returns nothing, without errors.

## Differences from the Metabase dashboards

- Smartscalars (big numbers with a comparison) compare the latest period with the previous one, but the "N periods
  ago" comparison is gone. In Books, the comparisons are the current year against the same dates of last year
  (the `calendar_years_ago` and `is_year_to_date` dimensions of `marts_books__read`), and the all-time totals against
  the total on this date a year ago (`was_read_a_year_ago`, with a running-total table calculation). Until the first book of a year is logged, those cards show last year's figure.
- 100% stacked charts are done with a table calculation (share of the x group) in the migrated charts; new ones use
  `layout.stack: stack100` (Books does). The ones where categories come and go (stacked areas over sparse data break
  in the chart library) are bars instead of areas.
- "Paid working hours by week" and "Working hours by week" read `marts_gcal__weekly_work_trends` (hours and trend).
  The Metabase cards used `marts_gcal__working_days`, a table that dbt no longer builds.
- "Trend of pages read by month and language" now filters `metric = pages` (the model gained a `metric` column
  after the Metabase card was made, so the card was summing books, pages and hours together).
- Text headings and the empty FraVi dashboard were not migrated.
