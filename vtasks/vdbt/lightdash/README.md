# Lightdash content

BI for the dbt marts, served by the Lightdash instance on the NAS (`http://vnas:5011`, stack `stacks/lightdash`
in the `vnas` repo). It replaces Metabase.

- **Semantic layer**: the `meta.metrics` blocks in `models/marts/**/*.yml` (date columns get day/week/month/year
  dimensions automatically). Warehouse: MotherDuck, through the `lightdash` target in `../profiles.yml`
  (a dedicated target because the Lightdash CLI needs the token in the profile and a non-empty schema;
  `macros/generate_schema_name.sql` keeps the real schema names `_marts__*`).
- **Charts and dashboards as code**: `charts/`, `dashboards/` and `spaces/` here. One space and dashboard per
  topic: Books, Calendar, Expensor, Fra Work. They were migrated from the Metabase export.
- **Publishing** (`vtasks/vdbt/python/lightdash.py`, runs on the NAS worker only):
  - The hourly flow runs `lightdash.deploy` as part of `post_dbt`, even if dbt fails (the hourly run still reports the
    dbt failure). It publishes only if something changed since the last successful publish: it hashes `vtasks/vdbt`
    (models, metrics, macros, charts, dashboards; not `python/`, `target/` or `dbt_packages/`), the Lightdash project and
    URL, and the CLI version, and keeps the last published hash in `/mnt/duckdb/.lightdash-published` on the NAS. A failed
    publish stores nothing, so the next hour tries again.
  - The unscheduled deployment `lightdash.deploy/lightdash.deploy` always publishes (`force=true`). Use it after
    upgrading Lightdash or restoring its database, since those don't change anything in git.
  - It does nothing in CI or locally, and on the NAS until `LIGHTDASH_API_KEY` is set (vnas repo,
    `docs/lightdash.md`). One publish at a time (a run waits up to 5 minutes for another one), each command has a
    timeout (deps 2, deploy 5, upload 2 minutes) and the CLI's own telemetry is off.
  - `./deploy.sh` remains available for setup and for use from a machine that can reach Lightdash.
  - UI edits to Git-managed content are overwritten the next time it is published, so edit the YAML (or edit in the
    UI, then `npx @lightdash/cli download` and commit the result).

Differences from the Metabase dashboards:

- Smartscalars (big numbers with a comparison) compare the latest period with the previous one, but the "N periods
  ago" comparison is gone. "Total books read" and "Total pages read" show the all-time total.
- 100% stacked charts are done with a table calculation (share of the x group); the ones where categories come and
  go (stacked areas over sparse data break in the chart library) are bars instead of areas.
- "Paid working hours by week" and "Working hours by week" read `marts_gcal__weekly_work_trends` (hours and trend).
  The Metabase cards used `marts_gcal__working_days`, a table that dbt no longer builds.
- "Trend of pages read by month and language" now filters `metric = pages` (the model gained a `metric` column
  after the Metabase card was made, so the card was summing books, pages and hours together).
- Text headings and the empty FraVi dashboard were not migrated.
