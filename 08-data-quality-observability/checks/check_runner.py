#!/usr/bin/env python3
"""Data quality check runner for Project 08 — Data quality & observability.

Runs the six rules from rules.py against the synthetic retail CSVs
(products.csv, customers.csv, orders.csv) and writes:
  - a results JSON file (--out): one entry per rule with pass/fail,
    rows checked, violation count, and details, plus an overall status
    and a quality score (percentage of rules passed)
  - a quarantine CSV per failed rule (--quarantine-dir): the bad rows,
    so you can inspect exactly what failed and why

This is the local version of the same checks that run in SQL after the
ADF load (see sql/01-log-results.sql — same rule ids, same meaning).
Run it BEFORE uploading files to the lake to catch bad data early, and
let the SQL checks catch anything that slips through after the load.

Optional: forward the results to a Log Analytics custom log
(DQCheckResults_CL) so the KQL queries in kql/ and the dashboard in
dashboard/ can see them. Set LOG_ANALYTICS_WORKSPACE_ID and
LOG_ANALYTICS_SHARED_KEY in the environment (never in a file), or pass
--log-analytics-workspace-id; the key always comes from the environment.

Usage:
    # Clean data — expect all PASS, score 100
    python3 check_runner.py --input ../data-generator/output

    # Data with injected faults — expect failures + quarantine files
    python3 check_runner.py --input ../data-generator/output-faulty \\
        --out ./check-results-faulty.json --quarantine-dir ./quarantine

    # Fail the command (exit 1) when a blocking rule fails — for CI
    python3 check_runner.py --input ../data-generator/output --fail-on-error

    # Forward results to Log Analytics (workspace id + key from env)
    LOG_ANALYTICS_WORKSPACE_ID=<id> LOG_ANALYTICS_SHARED_KEY=<key> \\
        python3 check_runner.py --input ../data-generator/output --send-to-log-analytics

Dependencies: Python 3.10+ standard library only.
"""

import argparse
import base64
import csv
import hashlib
import hmac
import json
import os
import sys
import urllib.request
from datetime import date, datetime, timezone

# rules.py lives in the same folder as this script.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from rules import RULES  # noqa: E402


def read_csv(path):
    """Read a CSV into a list of dicts. Missing file -> empty list + note."""
    if not os.path.exists(path):
        print(f"warning: {path} not found (treating as empty)")
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def load_inputs(input_dir):
    data = {
        "products": read_csv(os.path.join(input_dir, "products.csv")),
        "customers": read_csv(os.path.join(input_dir, "customers.csv")),
        "orders": read_csv(os.path.join(input_dir, "orders.csv")),
    }
    manifest_path = os.path.join(input_dir, "manifest.json")
    manifest = None
    if os.path.exists(manifest_path):
        with open(manifest_path, encoding="utf-8") as f:
            manifest = json.load(f)
    return data, manifest


def write_quarantine(quarantine_dir, rule_id, violations):
    """Write the bad rows for one rule to quarantine/<rule_id>.csv."""
    if not violations:
        return None
    os.makedirs(quarantine_dir, exist_ok=True)
    path = os.path.join(quarantine_dir, f"{rule_id}.csv")
    # Collect every key that appears in any violation, reason first.
    fields = ["reason"]
    for v in violations:
        for key in v:
            if key not in ("reason", "row") and key not in fields:
                fields.append(key)
        row = v.get("row") or {}
        for key in row:
            if key not in fields:
                fields.append(key)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for v in violations:
            flat = {k: v.get(k, "") for k in fields}
            row = v.get("row") or {}
            for key in fields:
                if key in row:
                    flat[key] = row[key]
            writer.writerow(flat)
    return path


def send_to_log_analytics(workspace_id, shared_key, log_type, records):
    """POST records to a Log Analytics custom log (HTTP Data Collector API).

    The table is created automatically as <log_type>_CL. Uses only the
    standard library. Raises on HTTP errors so failures are visible.
    """
    body = json.dumps(records).encode("utf-8")
    rfc1123date = datetime.now(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    content_length = str(len(body))
    string_to_hash = (
        f"POST\n{content_length}\napplication/json\n"
        f"x-ms-date:{rfc1123date}\n/api/logs"
    )
    decoded_key = base64.b64decode(shared_key)
    signature = base64.b64encode(
        hmac.new(decoded_key, string_to_hash.encode("utf-8"),
                 digestmod=hashlib.sha256).digest()
    ).decode("utf-8")
    url = (f"https://{workspace_id}.ods.opinsights.azure.com/api/logs"
           f"?api-version=2016-04-01")
    request = urllib.request.Request(url, data=body, method="POST")
    request.add_header("Content-Type", "application/json")
    request.add_header("Log-Type", log_type)
    request.add_header("x-ms-date", rfc1123date)
    request.add_header("Authorization", f"SharedKey {workspace_id}:{signature}")
    with urllib.request.urlopen(request, timeout=30) as response:
        print(f"Log Analytics: {response.status} "
              f"({len(records)} records -> {log_type}_CL)")


def run_all(data, manifest, run_date, freshness_days):
    """Run every rule; return (results list, overall status, score).

    Each result also carries the raw "violation_rows" list (used for the
    quarantine files); it is stripped out before the JSON is written.
    """
    ctx = {"manifest": manifest, "run_date": run_date,
           "freshness_days": freshness_days}
    results = []
    for rule in RULES:
        outcome = rule["check"](data, ctx)
        violations = outcome["violations"]
        if not manifest and rule["id"] == "R01":
            status = "SKIPPED"
        else:
            status = "FAIL" if violations else "PASS"
        results.append({
            "check_id": rule["id"],
            "check_name": rule["name"],
            "description": rule["description"],
            "severity": rule["severity"],
            "layer": rule["layer"],
            "status": status,
            "rows_checked": outcome["rows_checked"],
            "violations": len(violations),
            "details": outcome["details"],
            "quarantine_file": (f"{rule['id']}.csv" if violations else None),
            "violation_rows": violations,
        })
    evaluated = [r for r in results if r["status"] != "SKIPPED"]
    passed = [r for r in evaluated if r["status"] == "PASS"]
    score = round(100.0 * len(passed) / len(evaluated), 1) if evaluated else 0.0
    blocking_failed = [r for r in evaluated
                       if r["status"] == "FAIL" and r["severity"] == "blocking"]
    if blocking_failed:
        overall = "FAIL"
    elif any(r["status"] == "FAIL" for r in evaluated):
        overall = "WARN"
    else:
        overall = "PASS"
    return results, overall, score


def main():
    parser = argparse.ArgumentParser(
        description="Run data quality checks against retail CSVs.")
    parser.add_argument("--input", required=True,
                        help="Folder with products.csv, customers.csv, "
                             "orders.csv (and manifest.json if generated).")
    parser.add_argument("--out", default="./check-results.json",
                        help="Results JSON file (default: ./check-results.json).")
    parser.add_argument("--quarantine-dir", default="./quarantine",
                        help="Folder for per-rule quarantine CSVs "
                             "(default: ./quarantine).")
    parser.add_argument("--run-date", default=None,
                        help="Run date YYYY-MM-DD for the freshness check "
                             "(default: today).")
    parser.add_argument("--freshness-days", type=int, default=7,
                        help="Max age in days of the newest order "
                             "(default: 7).")
    parser.add_argument("--fail-on-error", action="store_true",
                        help="Exit 1 when a blocking rule fails (for CI).")
    parser.add_argument("--send-to-log-analytics", action="store_true",
                        help="Forward results to a Log Analytics custom log. "
                             "Workspace id from --log-analytics-workspace-id "
                             "or LOG_ANALYTICS_WORKSPACE_ID; shared key from "
                             "LOG_ANALYTICS_SHARED_KEY (env only, never a file).")
    parser.add_argument("--log-analytics-workspace-id", default=None,
                        help="Log Analytics workspace id (or set "
                             "LOG_ANALYTICS_WORKSPACE_ID).")
    args = parser.parse_args()

    run_date = (date.fromisoformat(args.run_date) if args.run_date
                else date.today())
    data, manifest = load_inputs(args.input)
    print(f"loaded: {len(data['products'])} products, "
          f"{len(data['customers'])} customers, {len(data['orders'])} orders"
          + (" (manifest found)" if manifest else " (no manifest.json)"))

    results, overall, score = run_all(data, manifest, run_date,
                                      args.freshness_days)
    for r in results:
        mark = {"PASS": "PASS", "FAIL": "FAIL", "SKIPPED": "SKIP"}[r["status"]]
        print(f"[{mark}] {r['check_id']} {r['check_name']}: "
              f"{r['violations']} violation(s) / {r['rows_checked']} rows — "
              f"{r['details']}")
        if r["violations"]:
            path = write_quarantine(args.quarantine_dir, r["check_id"],
                                    r["violation_rows"])
            print(f"      -> quarantine file: {path}")
    print(f"overall: {overall} — quality score {score}% "
          f"({sum(1 for r in results if r['status'] == 'PASS')}"
          f"/{len([r for r in results if r['status'] != 'SKIPPED'])} rules passed)")

    payload = {
        "run_date": run_date.isoformat(),
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_folder": args.input,
        "overall_status": overall,
        "quality_score": score,
        # violation_rows stay out of the JSON (they live in the quarantine
        # CSVs); the JSON carries counts and details only.
        "checks": [{k: v for k, v in r.items() if k != "violation_rows"}
                   for r in results],
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    print(f"results written to {args.out}")

    if args.send_to_log_analytics:
        workspace_id = (args.log_analytics_workspace_id
                        or os.environ.get("LOG_ANALYTICS_WORKSPACE_ID"))
        shared_key = os.environ.get("LOG_ANALYTICS_SHARED_KEY")
        if not workspace_id or not shared_key:
            print("error: --send-to-log-analytics needs a workspace id "
                  "(--log-analytics-workspace-id or "
                  "LOG_ANALYTICS_WORKSPACE_ID) and a shared key "
                  "(LOG_ANALYTICS_SHARED_KEY).")
            return 2
        records = [{
            "RunDate": run_date.isoformat(),
            "CheckId": r["check_id"],
            "CheckName": r["check_name"],
            "Status": r["status"],
            "Severity": r["severity"],
            "RowsChecked": r["rows_checked"],
            "Violations": r["violations"],
            "QualityScore": score,
        } for r in results]
        send_to_log_analytics(workspace_id, shared_key,
                              "DQCheckResults", records)

    if args.fail_on_error and overall == "FAIL":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
