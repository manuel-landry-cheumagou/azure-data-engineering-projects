#!/usr/bin/env python3
"""Generate synthetic retail sales CSVs for Project 07 (incremental loads
& SCD Type 2 framework).

Same retail domain and catalog as Project 01, so the portfolio reads as
one story — but this generator is batch-aware and writes the `updated_at`
column the watermark framework is built on.

Batch 1 (--batch 1) is the backfill: a full snapshot of products and
customers plus the first orders. Every row has the same updated_at, so
the first load takes everything.

Batch 2 (--batch 2) is the incremental demo, regenerated from the same
seed so the base data is identical, then changed on purpose:
  - products 5, 12, 27 change a tracked attribute (price / price / category)
  - customers 3, 17, 42, 88, 150 change country + email
  - products 51-53 and customers 201-205 are NEW (IDs shifted by --id-offset)
  - product 9 and customer 8 are DELETED (missing from the snapshot)
  - orders are a delta: only NEW orders (IDs shifted by --id-offset)
Unchanged rows keep their batch 1 updated_at, so the watermark skips them.

Output layout (dated folders, matching the landing layout):
    <out>/<batch-date>/products.csv
    <out>/<batch-date>/customers.csv
    <out>/<batch-date>/orders.csv
Batch 2 also writes CHANGES.txt next to the CSVs: what changed, for the
demo runner to check against the audit log.

ALL DATA IS FAKE. Names, emails, and amounts are invented by this script
from fixed word lists and a seeded random generator, so every run with the
same seed produces the same files. Nothing here is real customer data.

Usage — batch 1 (the backfill):
    python3 generate_data.py --batch 1 --out ./output

Usage — batch 2 (the incremental demo):
    python3 generate_data.py --batch 2 --out ./output

Dependencies: Python 3.10+ standard library only.
"""

import argparse
import csv
import os
import random
from datetime import date, timedelta

# --- Fake catalog data (invented names; nothing real) -----------------------
# Same catalog as Project 01, so the projects share one product list.

CATEGORIES = {
    "Electronics": [
        ("Wireless Headphones", 79.99), ("Bluetooth Speaker", 49.99),
        ("USB-C Charger", 24.99), ("Laptop Stand", 39.99),
        ("Mechanical Keyboard", 89.99), ("Smart Watch", 199.99),
        ("Webcam HD", 59.99), ("Noise-Cancelling Earbuds", 129.99),
        ("Tablet 10-inch", 299.99), ("External SSD 1TB", 109.99),
        ("Monitor 27-inch", 249.99), ("Wireless Mouse", 29.99),
    ],
    "Home & Kitchen": [
        ("Coffee Maker", 89.99), ("Air Fryer", 119.99),
        ("Blender Pro", 69.99), ("Knife Set", 79.99),
        ("Cookware Set", 149.99), ("Vacuum Cleaner", 179.99),
        ("Bedding Set", 99.99), ("Desk Lamp", 34.99),
        ("Toaster", 39.99), ("Slow Cooker", 59.99),
    ],
    "Sports & Outdoors": [
        ("Yoga Mat", 29.99), ("Running Shoes", 119.99),
        ("Water Bottle 1L", 19.99), ("Camping Tent", 149.99),
        ("Dumbbell Set", 89.99), ("Basketball", 29.99),
        ("Fitness Tracker", 99.99), ("Backpack 30L", 59.99),
        ("Jump Rope", 14.99), ("Resistance Bands", 24.99),
    ],
    "Clothing": [
        ("Cotton T-Shirt", 19.99), ("Denim Jeans", 49.99),
        ("Hoodie", 44.99), ("Winter Jacket", 129.99),
        ("Sneakers", 89.99), ("Baseball Cap", 24.99),
        ("Scarf", 19.99), ("Running Shorts", 29.99),
    ],
    "Books & Media": [
        ("Mystery Novel", 14.99), ("Cookbook", 24.99),
        ("Board Game", 39.99), ("Puzzle 1000pc", 19.99),
        ("Sci-Fi Novel", 16.99),
    ],
    "Beauty": [
        ("Face Cream", 29.99), ("Shampoo Set", 19.99),
        ("Perfume 50ml", 59.99), ("Makeup Kit", 49.99),
        ("Lipstick Set", 34.99),
    ],
}

FIRST_NAMES = [
    "Ava", "Liam", "Maya", "Noah", "Zoe", "Ethan", "Ruby", "Lucas",
    "Ivy", "Mason", "Luna", "Logan", "Nora", "James", "Ella", "Henry",
    "Grace", "Leo", "Chloe", "Owen", "Penny", "Caleb", "Hazel", "Eli",
]
LAST_NAMES = [
    "Smith", "Johnson", "Brown", "Garcia", "Miller", "Davis", "Wilson",
    "Anderson", "Thomas", "Taylor", "Moore", "Martin", "Lee", "Walker",
    "Hall", "Allen", "Young", "King", "Wright", "Scott",
]
COUNTRIES = ["USA", "Canada", "UK", "France", "Germany", "Australia"]

# New products that appear only in batch 2 (the catalog has no spares left
# once batch 1 takes 50 of its 51 items).
NEW_PRODUCTS = [
    ("Smart Speaker Mini", "Electronics", 59.99),
    ("Air Purifier", "Home & Kitchen", 129.99),
    ("Hiking Boots", "Sports & Outdoors", 99.99),
]

# Deterministic change sets for batch 2 (IDs refer to batch 1 rows).
CHANGED_PRODUCTS = [5, 12, 27]        # price up / price down / category move
CHANGED_CUSTOMERS = [3, 17, 42, 88, 150]  # country move + email change
DELETED_PRODUCT = 9
DELETED_CUSTOMER = 8
NEW_CUSTOMER_COUNT = 5

BATCH1_DATE = "2026-12-01"
BATCH2_DATE = "2026-12-03"


def make_products(rng, count):
    """Pick products from the catalog until we have `count` of them."""
    catalog = [
        (name, category, price)
        for category, items in CATEGORIES.items()
        for name, price in items
    ]
    rng.shuffle(catalog)
    products = []
    for i, (name, category, price) in enumerate(catalog[:count], start=1):
        # Vary the price a little so the catalog is not identical every run.
        jitter = round(rng.uniform(-0.1, 0.1), 2)
        products.append({
            "product_id": i,
            "product_name": name,
            "category": category,
            "unit_price": round(max(price + price * jitter, 1.0), 2),
        })
    return products


def make_customers(rng, count):
    customers = []
    used_emails = set()
    for i in range(1, count + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        # Make the email unique even when names repeat.
        email = f"{first.lower()}.{last.lower()}{i}@example.com"
        assert email not in used_emails
        used_emails.add(email)
        customers.append({
            "customer_id": i,
            "first_name": first,
            "last_name": last,
            "email": email,
            "country": rng.choice(COUNTRIES),
            # Signup somewhere in the year before the order window.
            "signup_date": (date(2026, 1, 1) + timedelta(days=rng.randrange(0, 330))).isoformat(),
        })
    return customers


def make_orders(rng, count, products, customers, start, days, first_id=1):
    orders = []
    for n in range(count):
        product = rng.choice(products)
        customer = rng.choice(customers)
        order_date = start + timedelta(days=rng.randrange(0, days))
        quantity = rng.randint(1, 5)
        # Orders usually use the catalog price; sometimes a small discount.
        unit_price = product["unit_price"]
        if rng.random() < 0.15:
            unit_price = round(unit_price * 0.9, 2)
        orders.append({
            "order_id": first_id + n,
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "order_date": order_date.isoformat(),
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": round(quantity * unit_price, 2),
        })
    orders.sort(key=lambda o: (o["order_date"], o["order_id"]))
    return orders


def write_csv(path, rows, fields):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {path} ({len(rows)} rows)")


def apply_batch2_changes(products, customers, rng, id_offset, batch2_updated_at):
    """Mutate batch 1 rows into the batch 2 snapshot. Returns a summary."""
    summary = []
    by_id = {p["product_id"]: p for p in products}
    cust_by_id = {c["customer_id"]: c for c in customers}

    # Changed products: price up, price down, category move.
    for pid in CHANGED_PRODUCTS:
        p = by_id.get(pid)
        if p is None:
            continue
        if pid == 5:
            p["unit_price"] = round(p["unit_price"] * 1.10, 2)
            summary.append(f"product {pid} ({p['product_name']}): price up to {p['unit_price']}")
        elif pid == 12:
            p["unit_price"] = round(p["unit_price"] * 0.90, 2)
            summary.append(f"product {pid} ({p['product_name']}): price down to {p['unit_price']}")
        else:
            cats = list(CATEGORIES.keys())
            new_cat = cats[(cats.index(p["category"]) + 1) % len(cats)]
            p["category"] = new_cat
            summary.append(f"product {pid} ({p['product_name']}): category moved to {new_cat}")
        p["updated_at"] = batch2_updated_at

    # Changed customers: country move + email change.
    for cid in CHANGED_CUSTOMERS:
        c = cust_by_id.get(cid)
        if c is None:
            continue
        old_country = c["country"]
        c["country"] = COUNTRIES[(COUNTRIES.index(old_country) + 1) % len(COUNTRIES)]
        c["email"] = c["email"].replace("@example.com", "@example.net")
        c["updated_at"] = batch2_updated_at
        summary.append(
            f"customer {cid} ({c['first_name']} {c['last_name']}): "
            f"country {old_country} -> {c['country']}, new email {c['email']}")

    # Deleted rows: simply leave them out of the snapshot.
    products[:] = [p for p in products if p["product_id"] != DELETED_PRODUCT]
    customers[:] = [c for c in customers if c["customer_id"] != DELETED_CUSTOMER]
    summary.append(f"product {DELETED_PRODUCT}: DELETED (missing from snapshot)")
    summary.append(f"customer {DELETED_CUSTOMER}: DELETED (missing from snapshot)")

    # New products (IDs shifted by --id-offset so they never collide).
    base_pid = id_offset + 50
    for i, (name, category, price) in enumerate(NEW_PRODUCTS, start=1):
        products.append({
            "product_id": base_pid + i,
            "product_name": name,
            "category": category,
            "unit_price": price,
            "updated_at": batch2_updated_at,
        })
        summary.append(f"product {base_pid + i} ({name}): NEW")

    # New customers.
    base_cid = id_offset + 200
    used = {c["email"] for c in customers}
    for i in range(1, NEW_CUSTOMER_COUNT + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        cid = base_cid + i
        email = f"{first.lower()}.{last.lower()}{cid}@example.com"
        assert email not in used
        used.add(email)
        customers.append({
            "customer_id": cid,
            "first_name": first,
            "last_name": last,
            "email": email,
            "country": rng.choice(COUNTRIES),
            "signup_date": (date(2026, 1, 1) + timedelta(days=rng.randrange(0, 330))).isoformat(),
            "updated_at": batch2_updated_at,
        })
        summary.append(f"customer {cid} ({first} {last}): NEW")

    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic retail CSVs (batch 1 = backfill, batch 2 = changes).")
    parser.add_argument("--batch", type=int, default=1, choices=[1, 2],
                        help="Which batch to generate (default: 1).")
    parser.add_argument("--orders", type=int, default=None,
                        help="Number of orders (default: 5000 for batch 1, 500 for batch 2).")
    parser.add_argument("--products", type=int, default=50,
                        help="Number of products, max 50 in the catalog (default: 50).")
    parser.add_argument("--customers", type=int, default=200,
                        help="Number of customers (default: 200).")
    parser.add_argument("--start", type=str, default=None,
                        help="First order date YYYY-MM-DD (default: 2026-09-03 batch 1, 2026-12-03 batch 2).")
    parser.add_argument("--days", type=int, default=None,
                        help="Order window in days (default: 90 batch 1, 7 batch 2).")
    parser.add_argument("--seed", type=int, default=42,
                        help="Random seed for reproducible output (default: 42).")
    parser.add_argument("--id-offset", type=int, default=100000,
                        help="ID offset for batch 2 new rows (default: 100000).")
    parser.add_argument("--batch-date", type=str, default=None,
                        help="Batch date YYYY-MM-DD (default: 2026-12-01 batch 1, 2026-12-03 batch 2).")
    parser.add_argument("--out", type=str, default="./output",
                        help="Output folder (default: ./output).")
    args = parser.parse_args()

    batch = args.batch
    batch_date = args.batch_date or (BATCH1_DATE if batch == 1 else BATCH2_DATE)
    updated_at = f"{batch_date} 08:00:00"
    start = date.fromisoformat(
        args.start or ("2026-09-03" if batch == 1 else "2026-12-03"))
    days = args.days if args.days is not None else (90 if batch == 1 else 7)
    order_count = args.orders if args.orders is not None else (5000 if batch == 1 else 500)

    rng = random.Random(args.seed)

    # The catalog has 51 items; cap the request instead of failing.
    catalog_size = sum(len(v) for v in CATEGORIES.values())
    product_count = min(args.products, catalog_size)
    if args.products > catalog_size:
        print(f"note: catalog has {catalog_size} products; generating {catalog_size}.")

    products = make_products(rng, product_count)
    customers = make_customers(rng, args.customers)

    # Batch 1 stamps everything with its own date. Batch 2 stamps the
    # regenerated base rows with the BATCH 1 date: only the rows
    # apply_batch2_changes touches (changed + new) get the batch 2 date.
    # That is what makes the watermark skip the unchanged rows.
    base_updated_at = f"{BATCH1_DATE} 08:00:00" if batch == 2 else updated_at
    for p in products:
        p["updated_at"] = base_updated_at
    for c in customers:
        c["updated_at"] = base_updated_at

    summary = []
    if batch == 1:
        orders = make_orders(rng, order_count, products, customers, start, days)
    else:
        summary = apply_batch2_changes(products, customers, rng,
                                       args.id_offset, updated_at)
        # Orders are a delta: only NEW orders, never touching batch 1 IDs.
        orders = make_orders(rng, order_count, products, customers, start, days,
                             first_id=args.id_offset + 1)

    for o in orders:
        o["updated_at"] = updated_at

    # Sanity checks: totals reconcile, no orphan orders.
    product_ids = {p["product_id"] for p in products}
    customer_ids = {c["customer_id"] for c in customers}
    for o in orders:
        assert round(o["quantity"] * o["unit_price"], 2) == o["total_amount"], o
        assert o["product_id"] in product_ids, f"orphan product in {o}"
        assert o["customer_id"] in customer_ids, f"orphan customer in {o}"

    out_dir = os.path.join(args.out, batch_date)
    os.makedirs(out_dir, exist_ok=True)
    write_csv(os.path.join(out_dir, "products.csv"), products,
              ["product_id", "product_name", "category", "unit_price", "updated_at"])
    write_csv(os.path.join(out_dir, "customers.csv"), customers,
              ["customer_id", "first_name", "last_name", "email", "country",
               "signup_date", "updated_at"])
    write_csv(os.path.join(out_dir, "orders.csv"), orders,
              ["order_id", "customer_id", "product_id", "order_date",
               "quantity", "unit_price", "total_amount", "updated_at"])

    if summary:
        changes_path = os.path.join(out_dir, "CHANGES.txt")
        with open(changes_path, "w", encoding="utf-8") as f:
            f.write(f"Batch 2 changes vs batch 1 (batch date {batch_date}):\n")
            for line in summary:
                f.write(f"  - {line}\n")
        print(f"wrote {changes_path}")
        print("changes in this batch:")
        for line in summary:
            print(f"  - {line}")
    print(f"done. Batch {batch} ({batch_date}): {len(products)} products, "
          f"{len(customers)} customers, {len(orders)} orders. "
          f"Order window: {start} to {start + timedelta(days=days - 1)}.")


if __name__ == "__main__":
    main()
