#!/usr/bin/env python3
"""Generate synthetic retail sales data for Project 02 (Databricks lakehouse).

Same retail domain as Project 01 (products, customers, orders) so the
portfolio reads as one story — but this generator is batch-aware:
  - --id-offset shifts every ID, so batch 2 never collides with batch 1.
  - --batch-date writes the files into a dated subfolder, matching the
    landing layout the Bronze notebook expects:
        <out>/<batch-date>/products.csv
        <out>/<batch-date>/customers.csv
        <out>/<batch-date>/orders.csv

ALL DATA IS FAKE. Names, emails, and amounts are invented by this script
from fixed word lists and a seeded random generator, so every run with the
same seed produces the same files. Nothing here is real customer data.

Usage — batch 1 (the backfill):
    python3 generate_data.py --orders 5000 --out ./output

Usage — batch 2 (the incremental demo, later dates, new IDs):
    python3 generate_data.py --orders 500 --start 2026-12-03 --days 7 \\
        --seed 7 --id-offset 100000 --batch-date 2026-12-03 --out ./output

Dependencies: Python 3.10+ standard library only.
"""

import argparse
import csv
import os
import random
from datetime import date, timedelta

# --- Fake catalog data (invented names; nothing real) -----------------------
# Same catalog as Project 01, so the two projects share one product list.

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


def make_products(rng, count, id_offset):
    """Pick products from the catalog until we have `count` of them."""
    catalog = [
        (name, category, price)
        for category, items in CATEGORIES.items()
        for name, price in items
    ]
    rng.shuffle(catalog)
    products = []
    for i, (name, category, price) in enumerate(catalog[:count], start=1):
        jitter = round(rng.uniform(-0.1, 0.1), 2)
        products.append({
            "product_id": i + id_offset,
            "product_name": name,
            "category": category,
            "unit_price": round(max(price + price * jitter, 1.0), 2),
        })
    return products


def make_customers(rng, count, id_offset):
    customers = []
    for i in range(1, count + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        customer_id = i + id_offset
        # The ID suffix keeps emails unique even when names repeat.
        email = f"{first.lower()}.{last.lower()}{customer_id}@example.com"
        customers.append({
            "customer_id": customer_id,
            "first_name": first,
            "last_name": last,
            "email": email,
            "country": rng.choice(COUNTRIES),
            # Signup somewhere in the year before the order window.
            "signup_date": (date(2026, 1, 1) + timedelta(days=rng.randrange(0, 330))).isoformat(),
        })
    return customers


def make_orders(rng, count, products, customers, start, days, id_offset):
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
            "order_id": i + id_offset,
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


def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic retail data in dated batch folders.")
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
    parser.add_argument("--id-offset", type=int, default=0,
                        help="Added to every ID so batches never collide "
                             "(default: 0; use e.g. 100000 for batch 2).")
    parser.add_argument("--batch-date", type=str, default=None,
                        help="Batch folder name YYYY-MM-DD (default: today).")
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
    batch_date = args.batch_date or end.isoformat()

    # The catalog has 50 items; cap the request instead of failing.
    catalog_size = sum(len(v) for v in CATEGORIES.values())
    product_count = min(args.products, catalog_size)
    if args.products > catalog_size:
        print(f"note: catalog has {catalog_size} products; generating {catalog_size}.")

    products = make_products(rng, product_count, args.id_offset)
    customers = make_customers(rng, args.customers, args.id_offset)
    orders = make_orders(rng, args.orders, products, customers,
                         start, args.days, args.id_offset)

    out_dir = os.path.join(args.out, batch_date)
    os.makedirs(out_dir, exist_ok=True)
    write_csv(os.path.join(out_dir, "products.csv"), products,
              ["product_id", "product_name", "category", "unit_price"])
    write_csv(os.path.join(out_dir, "customers.csv"), customers,
              ["customer_id", "first_name", "last_name", "email", "country", "signup_date"])
    write_csv(os.path.join(out_dir, "orders.csv"), orders,
              ["order_id", "customer_id", "product_id", "order_date",
               "quantity", "unit_price", "total_amount"])
    print(f"done. Batch folder: {out_dir}. Order window: {start} to {end}.")


if __name__ == "__main__":
    main()
