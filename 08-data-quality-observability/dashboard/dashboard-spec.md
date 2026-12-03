# Dashboard — Data quality & observability

An Azure Monitor **Workbook** over the Log Analytics workspace this
project deploys. One page, three sections. Deploy it from
`workbook-template.json` (Azure portal → Monitor → Workbooks → New →
Advanced Editor → paste the JSON → Apply), or rebuild it by hand from
the spec below — every tile names its KQL file so you can check the
query before trusting the tile.

The workbook reads two log sources, both wired up by this project:

- **ADFPipelineRun / ADFActivityRun** — Data Factory diagnostic logs,
  sent to the workspace by the diagnostic setting in
  `infra/modules/loganalytics.bicep`. No forwarding step needed.
- **DQCheckResults_CL** — the custom log the check runner writes when
  run with `--send-to-log-analytics` (see `checks/README.md`). Empty
  until the first forwarded run; tiles that read it show "no data"
  until then, which is expected.

## Section 1 — Pipeline health

| Tile | Visual | KQL | Question it answers |
|---|---|---|---|
| Pipeline failure rate | Line chart, % failed per day, last 14 days | `kql/00-pipeline-failure-rate.kql` | Which pipelines are failing, and is it getting worse? |
| Run counts | Number tiles: runs / succeeded / failed, last 7 days | Same query, `summarize` without the `by Day` | How much ran, and how much failed? |
| Slowest activities | Table, top 10 by p95 duration, last 7 days | `kql/01-slowest-activities.kql` | Where is pipeline time going? |

## Section 2 — Data quality

| Tile | Visual | KQL | Question it answers |
|---|---|---|---|
| Quality score | Big number: latest `quality_score` from `dq.vw_data_quality_score` (or the runner's JSON) | — (SQL view, shown as a text tile; see note) | Are we at 100 right now? |
| Check failures by rule | Stacked columns, failures per rule per day, last 14 days | `kql/02-check-failures-over-time.kql` | Which rule fails most often? |
| Latest check results | Grid: one row per rule, latest status, violations | `kql/02-check-failures-over-time.kql` (or the `dq.vw_latest_check_summary` view) | What exactly failed on the last run? |
| Quarantine | Number tile: rows in `dq.dq_quarantine` for the latest run date | `sql/03-verify.sql` query 5 | How many bad rows are waiting for a fix? |

> Note: the workbook can only query Log Analytics, not Azure SQL. The
> two SQL-backed tiles above (quality score, quarantine count) are
> specified as **text tiles** you update from `sql/03-verify.sql`, or
> you forward the same numbers with the check runner
> (`--send-to-log-analytics`) and point the tiles at
> `DQCheckResults_CL` instead. Don't fake the numbers — a tile that
> shows a stale score is worse than no tile.

## Section 3 — Freshness

| Tile | Visual | KQL | Question it answers |
|---|---|---|---|
| Last successful run | Table: pipeline, last success, hours since | `kql/03-data-freshness.kql` (a) | Is data still flowing, or has the feed gone quiet? |
| Freshness check history | Line: newest-order age per run (R06) | `kql/03-data-freshness.kql` (b) | Is the data getting staler over time? |

## Alerting (not a tile — the workbook shows, the alerts wake you up)

Two alert rules deploy with the Bicep (see `infra/`):

- **Pipeline failure** (metric alert on the Data Factory):
  any failed pipeline run in 5 minutes → email.
- **Check failure** (scheduled KQL query on `DQCheckResults_CL`):
  a `FAIL` result in the last hour → email.

The workbook is for looking; the alerts are for being woken up. If a
tile and an alert disagree, trust the alert's query — then fix the tile.
