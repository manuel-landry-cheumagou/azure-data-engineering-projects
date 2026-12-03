#!/usr/bin/env python3
"""Simulate a live retail order-event stream for Project 04.

Each event is one order, as JSON, in the same retail domain as
Projects 01 and 02 (same product catalog, same customers) so the
portfolio reads as one story. The producer sends the events to an
Azure Event Hub — or, with no connection string, prints them to
stdout instead (dry-run mode), so you can review the event shape
without any Azure resources.

ALL DATA IS FAKE. Names, emails, and amounts are invented by this
script from fixed word lists and a seeded random generator, so every
run with the same seed produces the same events. Nothing here is real
customer data.

Usage — dry run (prints 20 events, no Azure needed):
    python3 produce_events.py --events 20

Usage — live (sends 500 events at ~5/second to your event hub):
    python3 produce_events.py --events 500 --rate 5 --live \\
        --connection-string "$EVENTHUB_CONNECTION_STRING"

Usage — also write the reference data (products/customers CSVs) that
notebook 02 loads as static dimensions:
    python3 produce_events.py --events 20 --reference-dir ./reference

Dependencies: Python 3.10+ standard library only for dry-run mode.
Live mode needs:  pip install azure-eventhub
"""

import argparse
import csv
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

# --- Fake catalog data (invented names; nothing real) -----------------------
# Same catalog as Projects 01 and 02, so all three projects share one
# product list. The producer fixes one price per product (no jitter
# between events) so total_amount always reconciles in the stream.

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

# The 50 products the stream draws from. Built once per run from the
# catalog (seeded shuffle), with a small price jitter applied once —
# so the same product always has the same price within a run, and
# quantity * unit_price always equals total_amount.
PRODUCT_COUNT = 50
CUSTOMER_COUNT = 200


def build_products(rng):
    """Pick PRODUCT_COUNT products from the catalog, one fixed price each."""
    catalog = [
        (name, category, price)
        for category, items in CATEGORIES.items()
        for name, price in items
    ]
    rng.shuffle(catalog)
    products = []
    for i, (name, category, price) in enumerate(catalog[:PRODUCT_COUNT], start=1):
        jitter = round(rng.uniform(-0.1, 0.1), 2)
        products.append({
            "product_id": i,
            "product_name": name,
            "category": category,
            "unit_price": round(max(price + price * jitter, 1.0), 2),
        })
    return products


def build_customers(rng):
    """Build CUSTOMER_COUNT fake customers (same shape as Project 02)."""
    customers = []
    for i in range(1, CUSTOMER_COUNT + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        # The ID suffix keeps emails unique even when names repeat.
        email = f"{first.lower()}.{last.lower()}{i}@example.com"
        customers.append({
            "customer_id": i,
            "first_name": first,
            "last_name": last,
            "email": email,
            "country": rng.choice(COUNTRIES),
            # Signup dates spread over the last year, oldest first.
            "signup_date": (
                datetime.now(timezone.utc).date() - timedelta(days=rng.randint(0, 365))
            ).isoformat(),
        })
    return customers


def make_event(rng, products, order_id):
    """Build one order event. The timestamp is 'now' minus a small
    random lag (0–30s) to simulate real orders arriving slightly late."""
    product = rng.choice(products)
    quantity = rng.randint(1, 5)
    unit_price = product["unit_price"]
    event_time = datetime.now(timezone.utc) - timedelta(seconds=rng.randint(0, 30))
    return {
        "event_id": uuid.uuid4().hex,
        "event_type": "order_placed",
        "order_id": order_id,
        "customer_id": rng.randint(1, CUSTOMER_COUNT),
        "product_id": product["product_id"],
        "product_name": product["product_name"],
        "category": product["category"],
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(quantity * unit_price, 2),
        # ISO 8601 UTC, e.g. 2026-12-02T23:41:05Z. The streaming
        # notebooks parse this as the event time for watermarks.
        "order_timestamp": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def write_reference_data(products, customers, out_dir):
    """Write products.csv and customers.csv — the static dimensions
    notebook 02 loads into Silver. Same columns as Project 02."""
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "products.csv"), "w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["product_id", "product_name", "category", "unit_price"]
        )
        writer.writeheader()
        writer.writerows(products)
    with open(os.path.join(out_dir, "customers.csv"), "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["customer_id", "first_name", "last_name", "email",
                        "country", "signup_date"],
        )
        writer.writeheader()
        writer.writerows(customers)
    print(
        f"Reference data written to {out_dir}/ "
        f"({len(products)} products, {len(customers)} customers)",
        file=sys.stderr,
    )


def send_live(events, connection_string, event_hub_name, rate):
    """Send events to Event Hubs, paced at ~`rate` events per second so
    the stream looks live in the Databricks notebooks. Imported lazily
    so dry-run mode works with the standard library only."""
    try:
        from azure.eventhub import EventHubProducerClient, EventData
    except ImportError:
        print(
            "ERROR: live mode needs the Azure Event Hubs SDK. Install it with:\n"
            "    pip install azure-eventhub",
            file=sys.stderr,
        )
        sys.exit(2)

    client = EventHubProducerClient.from_connection_string(
        connection_string, eventhub_name=event_hub_name
    )
    # One chunk per second: chunk_size events, then sleep 1s.
    chunk_size = max(1, int(round(rate)))
    sent = 0
    with client:
        for i in range(0, len(events), chunk_size):
            batch = client.create_batch()
            for event in events[i:i + chunk_size]:
                try:
                    batch.add(EventData(json.dumps(event)))
                except ValueError:
                    # Batch is full (Event Hubs caps a batch at 1 MB) —
                    # send what we have and start a new one.
                    client.send_batch(batch)
                    sent += len(batch)
                    batch = client.create_batch()
                    batch.add(EventData(json.dumps(event)))
            if len(batch) > 0:
                client.send_batch(batch)
                sent += len(batch)
            print(f"Sent {sent}/{len(events)} events...", file=sys.stderr)
            if i + chunk_size < len(events):
                time.sleep(1.0)
    print(f"Sent {sent} events to event hub '{event_hub_name}'.", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(
        description="Simulate a live retail order stream (Project 04)."
    )
    parser.add_argument("--events", type=int, default=20,
                        help="How many order events to generate (default: 20).")
    parser.add_argument("--rate", type=float, default=5,
                        help="Events per second in live mode (default: 5). "
                             "Dry-run mode prints as fast as it generates.")
    parser.add_argument("--seed", type=int, default=42,
                        help="Random seed — same seed, same events (default: 42).")
    parser.add_argument("--id-offset", type=int, default=0,
                        help="Added to every order_id (default: 0). Use it to "
                             "send a second stream without colliding IDs.")
    parser.add_argument("--reference-dir", default=None,
                        help="Also write products.csv and customers.csv here — "
                             "the static dimensions notebook 02 loads.")
    parser.add_argument("--live", action="store_true",
                        help="Send to Event Hubs instead of printing. Needs "
                             "--connection-string or EVENTHUB_CONNECTION_STRING.")
    parser.add_argument("--connection-string", default=None,
                        help="Event Hubs connection string (namespace or "
                             "hub level, Send rights). Prefer the "
                             "EVENTHUB_CONNECTION_STRING env var so the "
                             "secret never lands in your shell history.")
    parser.add_argument("--event-hub", default="orders",
                        help="Event hub name (default: orders).")
    args = parser.parse_args()

    if args.events < 1:
        print("ERROR: --events must be at least 1.", file=sys.stderr)
        sys.exit(2)
    if args.rate <= 0:
        print("ERROR: --rate must be positive.", file=sys.stderr)
        sys.exit(2)

    connection_string = args.connection_string or os.environ.get(
        "EVENTHUB_CONNECTION_STRING"
    )
    if args.live and not connection_string:
        print(
            "ERROR: live mode needs a connection string. Pass "
            "--connection-string or set EVENTHUB_CONNECTION_STRING.\n"
            "Run without --live for dry-run mode (prints events).",
            file=sys.stderr,
        )
        sys.exit(2)

    rng = random.Random(args.seed)
    products = build_products(rng)
    customers = build_customers(rng)

    if args.reference_dir:
        write_reference_data(products, customers, args.reference_dir)

    events = [
        make_event(rng, products, order_id + args.id_offset)
        for order_id in range(1, args.events + 1)
    ]

    if args.live:
        # Paced send: ~rate events per second, so the Databricks
        # streaming queries see a genuinely live feed. For a continuous
        # stream, run the producer in a loop (see the README, Step 6).
        send_live(events, connection_string, args.event_hub, args.rate)
    else:
        for event in events:
            print(json.dumps(event))
        print(
            f"Dry run: printed {len(events)} events. Nothing was sent. "
            f"Add --live with a connection string to send them.",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
