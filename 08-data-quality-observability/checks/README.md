# checks/ — Data quality rules, run locally

This folder holds the **local** version of the six quality rules. The same
six rules (same ids, same meaning) also run in SQL after the ADF load —
see `sql/01-log-results.sql` (`dbo.usp_run_quality_checks`). Run them
here *before* uploading files to the lake to catch bad data early; the
SQL checks catch anything that slips through after the load.

## The six rules

| ID | Rule | What it checks |
|----|------|----------------|
| R01 | `row_count_vs_source` | CSV row counts match `manifest.json` (the source control total). |
| R02 | `no_null_keys` | `order_id`, `customer_id`, `product_id` are never null or blank. |
| R03 | `unique_keys` | `order_id` is unique in orders; `email` is unique in customers. |
| R04 | `referential_integrity` | Every order references a product and a customer that exist. |
| R05 | `valid_ranges` | Quantity, prices and totals are > 0; `total = quantity x unit_price`. |
| R06 | `freshness` | The newest order is no older than `--freshness-days` (default 7) before the run date. |

Every rule is `blocking`: one failure fails the run. Severity is stored
on the rule so a team can relax a rule to `warning` later without
changing the runner.

## Run the checks

```bash
# Clean data — expect all PASS, score 100
python3 check_runner.py --input ../data-generator/output

# Data with injected faults — expect failures + quarantine CSVs
python3 check_runner.py --input ../data-generator/output-faulty \
    --out ./check-results-faulty.json --quarantine-dir ./quarantine

# Fail the command when a blocking rule fails (for CI pipelines)
python3 check_runner.py --input ../data-generator/output --fail-on-error
```

Output:

- `check-results.json` — one entry per rule (status, rows checked,
  violation count, details) plus `overall_status` and `quality_score`
  (percentage of evaluated rules passed). The raw bad rows are **not**
  in the JSON — they go to the quarantine CSVs.
- `quarantine/<RULE_ID>.csv` — one file per failed rule with the bad rows
  and the reason each one failed.

## Forward results to Log Analytics (optional)

The KQL queries in `kql/` and the dashboard in `dashboard/` read the
`DQCheckResults_CL` custom log. To send results there, set the workspace
id and shared key in the environment (never in a file) and pass the flag:

```bash
export LOG_ANALYTICS_WORKSPACE_ID=<workspace id>
export LOG_ANALYTICS_SHARED_KEY=<primary shared key>   # from the portal
python3 check_runner.py --input ../data-generator/output --send-to-log-analytics
```

The table `DQCheckResults_CL` is created automatically on first write.
In production you would send results from the pipeline instead (an ADF
Web activity or a Logic App calling the same Data Collector API) — the
runner's `--send-to-log-analytics` is the demo of that pattern.

## Adding a rule

1. Write a check function in `rules.py` returning
   `{"violations": [...], "rows_checked": int, "details": str}`.
2. Add its dict to `RULES` (same id, name, description, severity).
3. Add the same rule to `sql/01-log-results.sql` so the Python runner
   and the SQL checks stay in sync — a rule that exists in only one place
   is a rule that will drift.
