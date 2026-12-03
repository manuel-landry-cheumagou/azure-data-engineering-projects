"""Rule definitions for Project 08 — Data quality & observability.

Each rule is a dict with:
  id          short id, used in the results table and the SQL checks (same
              ids as dbo.usp_run_quality_checks, so the two runners agree)
  name        snake_case name
  description what the rule checks, in plain words
  severity    "blocking" (a failure fails the pipeline run) or "warning"
  layer       where the rule runs: "landing" (files) or "silver"/"gold" (SQL)
  check       function(data, ctx) -> CheckOutcome

A CheckOutcome is a dict: {"violations": [...], "rows_checked": int,
"details": str}. "violations" is a list of dicts describing the bad rows
(order_id + reason); the runner writes them to the quarantine folder.

To add a rule: write a check function, add its dict to RULES, and add the
same rule (same id, same meaning) to sql/01-log-results.sql so the Python
runner and the SQL checks stay in sync.
"""

from datetime import date


def _is_blank(value):
    return value is None or str(value).strip() == ""


def check_row_count(data, ctx):
    """R01 — Row count: each CSV has exactly the rows the manifest claims.

    The generator writes manifest.json (the source control total). If the
    file was truncated or partly copied, the counts disagree and the load
    must not go ahead.
    """
    manifest = ctx.get("manifest") or {}
    violations = []
    rows_checked = 0
    for key, filename in (("products", "products.csv"),
                          ("customers", "customers.csv"),
                          ("orders", "orders.csv")):
        rows = data[key]
        rows_checked += len(rows)
        expected = manifest.get(key)
        if expected is None:
            continue  # no manifest: nothing to compare against
        if len(rows) != expected:
            violations.append({
                "file": filename,
                "reason": f"row count {len(rows)} != manifest {expected}",
            })
    if manifest:
        details = "CSV row counts match manifest.json."
    else:
        details = ("manifest.json not found — R01 could not compare counts; "
                   "generate data with data-generator/generate_data.py first.")
    return {"violations": violations, "rows_checked": rows_checked,
            "details": details}


def check_no_null_keys(data, ctx):
    """R02 — No null keys: every key column has a value on every row."""
    violations = []
    rows_checked = 0
    for row in data["products"]:
        rows_checked += 1
        if _is_blank(row.get("product_id")):
            violations.append({"file": "products.csv",
                               "reason": "product_id is null/blank",
                               "row": row})
    for row in data["customers"]:
        rows_checked += 1
        if _is_blank(row.get("customer_id")):
            violations.append({"file": "customers.csv",
                               "reason": "customer_id is null/blank",
                               "row": row})
    for row in data["orders"]:
        rows_checked += 1
        for key in ("order_id", "customer_id", "product_id"):
            if _is_blank(row.get(key)):
                violations.append({"file": "orders.csv",
                                   "order_id": row.get("order_id"),
                                   "reason": f"{key} is null/blank",
                                   "row": row})
                break
    return {"violations": violations, "rows_checked": rows_checked,
            "details": "Key columns (order_id, customer_id, product_id) "
                       "must never be null or blank."}


def check_unique_keys(data, ctx):
    """R03 — Uniqueness: order_id and customer email appear only once."""
    violations = []
    rows_checked = 0
    seen_orders = {}
    for row in data["orders"]:
        rows_checked += 1
        oid = row.get("order_id")
        if _is_blank(oid):
            continue  # R02 already flags blank ids; don't double-count
        if oid in seen_orders:
            violations.append({"file": "orders.csv", "order_id": oid,
                               "reason": f"duplicate order_id (first seen "
                                         f"on row {seen_orders[oid]})"})
        else:
            seen_orders[oid] = rows_checked
    seen_emails = {}
    for row in data["customers"]:
        rows_checked += 1
        email = (row.get("email") or "").strip().lower()
        if not email:
            continue
        if email in seen_emails:
            violations.append({"file": "customers.csv",
                               "customer_id": row.get("customer_id"),
                               "reason": f"duplicate email {email}"})
        else:
            seen_emails[email] = row.get("customer_id")
    return {"violations": violations, "rows_checked": rows_checked,
            "details": "order_id must be unique in orders.csv; email must "
                       "be unique in customers.csv."}


def check_referential_integrity(data, ctx):
    """R04 — Referential integrity: every order points at a real product
    and a real customer."""
    violations = []
    product_ids = {str(r["product_id"]) for r in data["products"]
                   if not _is_blank(r.get("product_id"))}
    customer_ids = {str(r["customer_id"]) for r in data["customers"]
                    if not _is_blank(r.get("customer_id"))}
    rows_checked = 0
    for row in data["orders"]:
        rows_checked += 1
        oid = row.get("order_id")
        if _is_blank(row.get("customer_id")) or _is_blank(row.get("product_id")):
            continue  # R02 already flags these
        if str(row["customer_id"]) not in customer_ids:
            violations.append({"file": "orders.csv", "order_id": oid,
                               "reason": "customer_id "
                                         f"{row['customer_id']} not in "
                                         "customers.csv (orphan order)"})
        elif str(row["product_id"]) not in product_ids:
            violations.append({"file": "orders.csv", "order_id": oid,
                               "reason": "product_id "
                                         f"{row['product_id']} not in "
                                         "products.csv (orphan order)"})
    return {"violations": violations, "rows_checked": rows_checked,
            "details": "Every order's customer_id and product_id must exist "
                       "in customers.csv / products.csv."}


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def check_valid_ranges(data, ctx):
    """R05 — Valid ranges: quantities and amounts are positive, and
    total_amount equals quantity x unit_price (to the cent)."""
    violations = []
    rows_checked = 0
    for row in data["orders"]:
        rows_checked += 1
        oid = row.get("order_id")
        qty = _to_float(row.get("quantity"))
        price = _to_float(row.get("unit_price"))
        total = _to_float(row.get("total_amount"))
        problems = []
        if qty is None:
            problems.append("quantity is not a number")
        elif qty <= 0:
            problems.append(f"quantity {qty} is not > 0")
        if price is None:
            problems.append("unit_price is not a number")
        elif price <= 0:
            problems.append(f"unit_price {price} is not > 0")
        if total is None:
            problems.append("total_amount is not a number")
        elif total <= 0:
            problems.append(f"total_amount {total} is not > 0")
        if qty is not None and price is not None and total is not None:
            if abs(total - round(qty * price, 2)) > 0.01:
                problems.append(
                    f"total_amount {total} != quantity x unit_price "
                    f"({qty} x {price} = {round(qty * price, 2)})")
        if problems:
            violations.append({"file": "orders.csv", "order_id": oid,
                               "reason": "; ".join(problems), "row": row})
    return {"violations": violations, "rows_checked": rows_checked,
            "details": "quantity, unit_price and total_amount must be > 0, "
                       "and total_amount must equal quantity x unit_price."}


def check_freshness(data, ctx):
    """R06 — Freshness: the newest order is no older than --freshness-days
    before the run date (default 7). A daily feed that stops arriving
    must fail loudly instead of silently loading stale data."""
    run_date = ctx.get("run_date") or date.today()
    max_days = ctx.get("freshness_days", 7)
    rows_checked = 0
    newest = None
    for row in data["orders"]:
        rows_checked += 1
        raw = (row.get("order_date") or "").strip()
        if not raw:
            continue
        try:
            parsed = date.fromisoformat(raw)
        except ValueError:
            continue
        if newest is None or parsed > newest:
            newest = parsed
    if newest is None:
        return {"violations": [{"file": "orders.csv",
                                "reason": "no parseable order_date found"}],
                "rows_checked": rows_checked,
                "details": "Could not determine the newest order date."}
    age_days = (run_date - newest).days
    violations = []
    if age_days > max_days:
        violations.append({"file": "orders.csv",
                           "reason": f"newest order is {newest} — "
                                     f"{age_days} days before run date "
                                     f"{run_date} (limit: {max_days} days)"})
    return {"violations": violations, "rows_checked": rows_checked,
            "details": f"Newest order date: {newest} ({age_days} days "
                       f"before run date {run_date}; limit {max_days} days)."}


# --- Rule registry -----------------------------------------------------------
# Keep the ids, names, and meanings in sync with sql/01-log-results.sql
# (dbo.usp_run_quality_checks runs the same six rules against the SQL
# staging tables).

RULES = [
    {"id": "R01", "name": "row_count_vs_source",
     "description": "CSV row counts match the source manifest (manifest.json).",
     "severity": "blocking", "layer": "landing",
     "check": check_row_count},
    {"id": "R02", "name": "no_null_keys",
     "description": "Key columns (order_id, customer_id, product_id) are never null or blank.",
     "severity": "blocking", "layer": "landing",
     "check": check_no_null_keys},
    {"id": "R03", "name": "unique_keys",
     "description": "order_id is unique in orders; email is unique in customers.",
     "severity": "blocking", "layer": "landing",
     "check": check_unique_keys},
    {"id": "R04", "name": "referential_integrity",
     "description": "Every order references a product and a customer that exist.",
     "severity": "blocking", "layer": "landing",
     "check": check_referential_integrity},
    {"id": "R05", "name": "valid_ranges",
     "description": "Quantities and amounts are > 0; total = quantity x unit_price.",
     "severity": "blocking", "layer": "landing",
     "check": check_valid_ranges},
    {"id": "R06", "name": "freshness",
     "description": "The newest order is no older than the freshness limit before the run date.",
     "severity": "blocking", "layer": "landing",
     "check": check_freshness},
]
