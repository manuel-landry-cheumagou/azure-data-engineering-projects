#!/usr/bin/env python3
"""Generate synthetic retail sales CSVs for Project 08 (data quality).

Same retail catalog and domain as Project 01, so the quality checks run
against familiar data. Creates in the output folder:
  - products.csv   (product_id, product_name, category, unit_price)
  - customers.csv  (customer_id, first_name, last_name, email, country, signup_date)
  - orders.csv     (order_id, customer_id, product_id, order_date, quantity,
                    unit_price, total_amount)
  - manifest.json  (row counts per file — the source control total that
                    check R01 compares against)

ALL DATA IS FAKE. Names, emails, and amounts are invented by this script
from fixed word lists and a seeded random generator, so every run with the
same seed produces the same files. Nothing here is real customer data.

With --inject-faults, a small number of deliberately bad rows are added
after the clean generation, so the quality checks have something to catch:
  - null keys:       5 orders with a blank customer_id
  - duplicate ids:   5 extra rows reusing an existing order_id
  - negative amounts: 5 orders with quantity -2 (total goes negative too)
  - orphan orders:   5 orders pointing at customer_id/product_id 99999,
                     which do not exist in the dimension files
Fault counts are recorded in manifest.json. Clean runs (no flag) are
byte-identical to Project 01's generator with the same seed.

Usage:
    python3 generate_data.py --orders 5000 --out ./output
    python3 generate_data.py --orders 5000 --inject-faults --out ./output-faulty
    python3 generate_data.py --orders 1000 --products 25 --customers 100 \\
        --start 2026-09-01 --days 90 --seed 7 --out ./output

Dependencies: Python 3.10+ standard library only.
"""

import argparse
import csv
import json
import os
import random
from datetime import date, timedelta

# --- Fake catalog data (invented names; nothing real) -----------------------
# Same catalog as Project 01, so the portfolio reads as one story.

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

# How many faulty rows of each kind --inject-faults adds.
FAULT_COUNTS = {
    "null_keys": 5,
    "duplicate_order_ids": 5,
    "negative_amounts": 5,
    "orphan_orders": 5,
}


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


def make_orders(rng, count, products, customers, start, days):
    orders = []
    for i in range(1, count + 1):
        product = rng.choice(products)
        customer = rng.choice(customers)
        order_date = start + timedelta(days=rng.randrange(0, days))
        quantity = rng.randint(1, 5)
        # Orders usually use the catalog price; sometimes a small discount.
        unit_price = product["unit_price"]
        if rng.random() < 0.15:
            unit_price = round(unit_price * 0.9, 2)
        orders.append({
            "order_id": i,
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "order_date": order_date.isoformat(),
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": round(quantity * unit_price, 2),
        })
    orders.sort(key=lambda o: (o["order_date"], o["order_id"]))
    return orders


def inject_faults(rng, orders, kinds):
    """Add deliberately bad rows to a clean order list (in place).

    `kinds` is a subset of {"nulls", "duplicates", "negatives", "orphans"}.
    Returns a dict of how many rows of each fault kind were added.
    Faults are chosen with the same seeded generator, so the output is
    reproducible for a given seed.
    """
    counts = {}
    # 1. Null keys — blank customer_id on existing orders.
    #    NOTE: these rows fail the staging Copy activity (an empty string
    #    cannot convert to INT), so they never reach the SQL checks. They
    #    are for the local runner demo; leave them out for the pipeline
    #    demo (use --faults orphans,negatives).
    if "nulls" in kinds:
        counts["null_keys"] = FAULT_COUNTS["null_keys"]
        for order in rng.sample(orders, counts["null_keys"]):
            order["customer_id"] = ""
    # 2. Duplicate order_ids — copies of existing rows, same order_id.
    #    NOTE: these fail the gold load in Project 01 (unique constraint
    #    on fact_sales.order_id), so the pipeline stops before the checks.
    #    They are for the local runner demo.
    if "duplicates" in kinds:
        counts["duplicate_order_ids"] = FAULT_COUNTS["duplicate_order_ids"]
        for order in rng.sample(orders, counts["duplicate_order_ids"]):
            orders.append(dict(order))
    # 3. Negative amounts — quantity -2; total follows (also negative).
    #    These load cleanly (no CHECK constraints) and are caught by R05.
    if "negatives" in kinds:
        counts["negative_amounts"] = FAULT_COUNTS["negative_amounts"]
        for order in rng.sample(orders, counts["negative_amounts"]):
            order["quantity"] = -2
            order["total_amount"] = round(-2 * order["unit_price"], 2)
    # 4. Orphan orders — ids that exist in no dimension file.
    #    These load cleanly (the gold load skips them by inner join) and
    #    are caught by R04.
    if "orphans" in kinds:
        counts["orphan_orders"] = FAULT_COUNTS["orphan_orders"]
        for i, order in enumerate(rng.sample(orders, counts["orphan_orders"])):
            if i % 2 == 0:
                order["customer_id"] = 99999
            else:
                order["product_id"] = 99999
    orders.sort(key=lambda o: (o["order_date"], o["order_id"]))
    return counts


def write_csv(path, rows, fields):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {path} ({len(rows)} rows)")


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic retail CSVs.")
    parser.add_argument("--orders", type=int, default=5000,
                        help="Number of orders (default: 5000).")
    parser.add_argument("--products", type=int, default=50,
                        help="Number of products, max 50 in the catalog (default: 50).")
    parser.add_argument("--customers", type=int, default=200,
                        help="Number of customers (default: 200).")
    parser.add_argument("--start", type=str, default=None,
                        help="First order date YYYY-MM-DD (default: 90 days ago).")
    parser.add_argument("--days", type=int, default=90,
                        help="Order window in days (default: 90).")
    parser.add_argument("--seed", type=int, default=42,
                        help="Random seed for reproducible output (default: 42).")
    parser.add_argument("--inject-faults", action="store_true",
                        help="Add deliberately bad rows (null keys, duplicate "
                             "order ids, negative amounts, orphan orders) so "
                             "the quality checks have something to catch. "
                             "Use --faults to pick a subset.")
    parser.add_argument("--faults", type=str, default=None,
                        help="Comma-separated fault kinds to inject "
                             "(nulls,duplicates,negatives,orphans). "
                             "Implies --inject-faults. Example: "
                             "--faults orphans,negatives injects only the "
                             "faults the pipeline load tolerates (see the "
                             "project README fault demo).")
    parser.add_argument("--out", type=str, default="./output",
                        help="Output folder (default: ./output).")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    end = date.today()
    start = (
        date.fromisoformat(args.start)
        if args.start
        else end - timedelta(days=args.days)
    )

    # The catalog has 44 items; cap the request instead of failing.
    catalog_size = sum(len(v) for v in CATEGORIES.values())
    product_count = min(args.products, catalog_size)
    if args.products > catalog_size:
        print(f"note: catalog has {catalog_size} products; generating {catalog_size}.")

    products = make_products(rng, product_count)
    customers = make_customers(rng, args.customers)
    orders = make_orders(rng, args.orders, products, customers, start, args.days)

    fault_counts = None
    if args.faults:
        kinds = {k.strip() for k in args.faults.split(",") if k.strip()}
        unknown = kinds - {"nulls", "duplicates", "negatives", "orphans"}
        if unknown:
            parser.error(f"unknown fault kind(s): {sorted(unknown)} "
                         "(choose from nulls, duplicates, negatives, orphans)")
        fault_counts = inject_faults(rng, orders, kinds)
        print(f"injected faults: {fault_counts}")
    elif args.inject_faults:
        fault_counts = inject_faults(
            rng, orders, {"nulls", "duplicates", "negatives", "orphans"})
        print(f"injected faults: {fault_counts}")

    os.makedirs(args.out, exist_ok=True)
    write_csv(os.path.join(args.out, "products.csv"), products,
              ["product_id", "product_name", "category", "unit_price"])
    write_csv(os.path.join(args.out, "customers.csv"), customers,
              ["customer_id", "first_name", "last_name", "email", "country", "signup_date"])
    write_csv(os.path.join(args.out, "orders.csv"), orders,
              ["order_id", "customer_id", "product_id", "order_date",
               "quantity", "unit_price", "total_amount"])

    # Manifest = the source control total. R01 compares the files against it.
    # Row counts are the counts of the files as written (fault rows included).
    manifest = {
        "products": len(products),
        "customers": len(customers),
        "orders": len(orders),
        "generated_at": date.today().isoformat(),
        "seed": args.seed,
        "faults_injected": bool(fault_counts),
        "fault_counts": fault_counts or {},
    }
    manifest_path = os.path.join(args.out, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    print(f"wrote {manifest_path} {manifest}")
    print(f"done. Order window: {start} to {end}.")


if __name__ == "__main__":
    main()
