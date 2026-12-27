"""
DataToCrunch — Snowflake Supply Chain Project
Data Generator Script

2 modes x 2 environments — run from VS Code terminal:

    MODE 1 — Historical Load (Run ONCE before Snowflake demo)
        python generate_data.py --env dev  --mode historical
        python generate_data.py --env prod --mode historical
        Uploads 3 files x 100 records = 300 records instantly

    MODE 2 — Continuous Load (Run DURING Snowflake demo to show live pipeline)
        python generate_data.py --env dev  --mode continuous
        python generate_data.py --env prod --mode continuous
        Uploads 1 file (100 records) every 30 seconds until Ctrl+C

Record Types:
    Clean (70%) — well-formed records → STG_ORDERS
    Messy (20%) — recoverable issues (casing, whitespace, date format) → cleaned by SP → STG_ORDERS
    Bad   (10%) — unrecoverable (missing IDs, negative amounts) → DEAD_LETTER

Requirements:
    pip install azure-storage-blob faker

Usage:
    python generate_data.py --env dev  --mode historical
    python generate_data.py --env dev  --mode continuous
    python generate_data.py --env prod --mode historical
    python generate_data.py --env prod --mode continuous
"""

# ================================================================
# DATA VOLUME REFERENCE
# ================================================================
#
# HISTORICAL MODE (run once before demo)
# ----------------------------------------
#   Command : python generate_data.py --env dev  --mode historical
#             python generate_data.py --env prod --mode historical
#   Files   : 3 files
#   Records : 3 x 100 = 300 records total
#
#
# CONTINUOUS MODE (run during live demo)
# ----------------------------------------
#   Command : python generate_data.py --env dev  --mode continuous
#             python generate_data.py --env prod --mode continuous
#   Files   : 1 file every 30 seconds (until Ctrl+C)
#   Records : 100 records per file
#   Volume  : After  1 min  ->   200 records
#             After  5 mins ->  1000 records
#             After  1 hour -> 12000 records
#
# ORDER ID RANGES (no clashes between DEV and PROD)
# ----------------------------------------
#   DEV  Historical : ORD-10001 -> ORD-10300
#   DEV  Continuous : ORD-20001 -> onwards
#   PROD Historical : ORD-30001 -> ORD-30300
#   PROD Continuous : ORD-40001 -> onwards
#
# CONTAINERS
# ----------------------------------------
#   DEV  -> supply-chain-raw-dev
#   PROD -> supply-chain-raw-prod
#
# EXPECTED SNOWFLAKE COUNTS (per 300 records)
# ----------------------------------------
#   RAW_ORDERS  : 300 (all records)
#   STG_ORDERS  : ~270 (clean + messy cleaned by SP)
#   DEAD_LETTER : ~30 (bad only — missing IDs, negative amounts, invalid scores)
#   FACT_ORDERS : ≤ STG_ORDERS (after deduplication)
#   AGG_BASE    : = FACT_ORDERS
#
# ================================================================

import json
import os
import time
import random
import uuid
import argparse
from datetime import datetime, timedelta
from faker import Faker
from azure.storage.blob import BlobServiceClient

# ─────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────
# Never hardcode the key. Set this environment variable instead (see setup.md)
CONNECTION_STRING = os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")

CONTAINERS = {
    "dev":  "supply-chain-raw-dev",
    "prod": "supply-chain-raw-prod"
}

ORDER_RANGES = {
    "dev":  {"historical": 10001, "continuous": 20001},
    "prod": {"historical": 30001, "continuous": 40001},
}

RECORDS_PER_FILE      = 100
HISTORICAL_FILE_COUNT = 3
CONTINUOUS_INTERVAL   = 30

fake = Faker()

# ─────────────────────────────────────────────
# REFERENCE DATA
# ─────────────────────────────────────────────
CUSTOMERS = [
    {"customer_id": "CUST-101", "customer_name": "LogiFlow Supplies",    "region": "North America", "segment": "Enterprise"},
    {"customer_id": "CUST-102", "customer_name": "SwiftMove Co.",         "region": "Europe",        "segment": "Mid-Market"},
    {"customer_id": "CUST-103", "customer_name": "PrimeParts Ltd.",       "region": "Asia Pacific",  "segment": "Enterprise"},
    {"customer_id": "CUST-104", "customer_name": "GlobalTrade Inc.",      "region": "North America", "segment": "SMB"},
    {"customer_id": "CUST-105", "customer_name": "EuroLogistics GmbH",   "region": "Europe",        "segment": "Enterprise"},
    {"customer_id": "CUST-106", "customer_name": "AsiaPac Distributors", "region": "Asia Pacific",  "segment": "Mid-Market"},
]

SUPPLIERS = [
    {"supplier_id": "SUP-01", "supplier_name": "TechParts Inc.",  "country": "USA",    "lead_time_days": 5,  "performance_score": 94.5},
    {"supplier_id": "SUP-02", "supplier_name": "FastSupply GmbH", "country": "Germany","lead_time_days": 7,  "performance_score": 88.2},
    {"supplier_id": "SUP-03", "supplier_name": "AsiaMfg Co.",     "country": "China",  "lead_time_days": 14, "performance_score": 76.8},
    {"supplier_id": "SUP-04", "supplier_name": "QuickShip Ltd.",  "country": "UK",     "lead_time_days": 3,  "performance_score": 97.1},
    {"supplier_id": "SUP-05", "supplier_name": "GlobalParts SA",  "country": "France", "lead_time_days": 10, "performance_score": 82.4},
]

PRODUCTS = [
    {"product_id": "PROD-001", "product_name": "Industrial Sensor", "category": "Electronics", "unit_price": 120.00},
    {"product_id": "PROD-002", "product_name": "Control Panel",     "category": "Electrical",  "unit_price": 450.00},
    {"product_id": "PROD-003", "product_name": "Hydraulic Pump",    "category": "Mechanical",  "unit_price": 890.00},
    {"product_id": "PROD-004", "product_name": "Safety Valve",      "category": "Mechanical",  "unit_price": 230.00},
    {"product_id": "PROD-005", "product_name": "Circuit Breaker",   "category": "Electrical",  "unit_price": 175.00},
    {"product_id": "PROD-006", "product_name": "Pressure Gauge",    "category": "Electronics", "unit_price": 95.00},
]

WAREHOUSES = [
    {"warehouse_id": "WH-01", "warehouse_location": "Chicago, IL"},
    {"warehouse_id": "WH-02", "warehouse_location": "Dallas, TX"},
    {"warehouse_id": "WH-03", "warehouse_location": "Frankfurt, Germany"},
    {"warehouse_id": "WH-04", "warehouse_location": "Singapore"},
    {"warehouse_id": "WH-05", "warehouse_location": "London, UK"},
]

CARRIERS         = ["FedEx", "DHL", "UPS", "Maersk", "DB Schenker"]
ORDER_STATUSES   = ["Pending", "Processing", "Shipped", "In Transit", "Delivered", "Cancelled"]
PAYMENT_STATUSES = ["Paid", "Pending", "Overdue"]


# ─────────────────────────────────────────────
# RECORD GENERATORS
# ─────────────────────────────────────────────
def generate_clean_record(order_num: int) -> dict:
    customer  = random.choice(CUSTOMERS)
    supplier  = random.choice(SUPPLIERS)
    product   = random.choice(PRODUCTS)
    warehouse = random.choice(WAREHOUSES)
    carrier   = random.choice(CARRIERS)

    order_date   = fake.date_time_between(start_date="-90d", end_date="now")
    ship_date    = order_date + timedelta(days=random.randint(1, 3))
    est_delivery = ship_date  + timedelta(days=random.randint(2, 10))
    delay_days   = random.choices([0, random.randint(1, 5)], weights=[80, 20])[0]
    quantity     = random.randint(1, 100)
    total_amount = round(quantity * product["unit_price"], 2)

    return {
        "order_id":     f"ORD-{order_num:05d}",
        "order_date":   order_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "order_status": random.choice(ORDER_STATUSES),
        "customer": {
            "customer_id":   customer["customer_id"],
            "customer_name": customer["customer_name"],
            "region":        customer["region"],
            "segment":       customer["segment"],
        },
        "supplier": {
            "supplier_id":       supplier["supplier_id"],
            "supplier_name":     supplier["supplier_name"],
            "country":           supplier["country"],
            "lead_time_days":    supplier["lead_time_days"],
            "performance_score": supplier["performance_score"],
        },
        "shipment": {
            "shipment_id":        f"SHIP-{uuid.uuid4().hex[:6].upper()}",
            "carrier":            carrier,
            "ship_date":          ship_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "estimated_delivery": est_delivery.strftime("%Y-%m-%d"),
            "delay_days":         delay_days,
        },
        "items": [
            {
                "product_id":   product["product_id"],
                "product_name": product["product_name"],
                "category":     product["category"],
                "quantity":     quantity,
                "unit_price":   product["unit_price"],
            }
        ],
        "financials": {
            "total_amount":   total_amount,
            "payment_status": random.choice(PAYMENT_STATUSES),
        },
        "warehouse": {
            "warehouse_id":       warehouse["warehouse_id"],
            "warehouse_location": warehouse["warehouse_location"],
            "inventory_level":    random.randint(50, 1000),
        },
    }


def generate_messy_record(order_num: int) -> dict:
    """
    Messy record — cleanable by SP_BRONZE_TO_SILVER.
    Issues: nulls in non-critical fields, wrong casing, extra whitespace, wrong date format.
    These records will be CLEANED and loaded into STG_ORDERS (not rejected).
    """
    record = generate_clean_record(order_num)
    issue  = random.choice(["null_field", "wrong_case", "whitespace", "wrong_date_format"])

    if issue == "null_field":
        target = random.choice(["customer_name", "carrier", "warehouse_location"])
        if target == "customer_name":
            record["customer"]["customer_name"] = None
        elif target == "carrier":
            record["shipment"]["carrier"] = None
        elif target == "warehouse_location":
            record["warehouse"]["warehouse_location"] = None

    elif issue == "wrong_case":
        record["customer"]["region"] = record["customer"]["region"].lower()
        record["order_status"]       = record["order_status"].upper()

    elif issue == "whitespace":
        record["customer"]["customer_name"] = "  " + record["customer"]["customer_name"] + "  "
        record["shipment"]["carrier"]       = "  " + record["shipment"]["carrier"] + "  "

    elif issue == "wrong_date_format":
        order_date           = fake.date_time_between(start_date="-90d", end_date="now")
        record["order_date"] = order_date.strftime("%d-%m-%Y")

    return record


def generate_bad_record(order_num: int) -> dict:
    """
    Bad record — routed to DEAD_LETTER by SP_BRONZE_TO_SILVER.
    Issues: missing order_id, negative amounts, invalid score, missing customer.
    These records CANNOT be cleaned and will be REJECTED.
    """
    record = generate_clean_record(order_num)
    issue  = random.choice(["missing_order_id", "negative_amount", "invalid_score", "missing_customer"])

    if issue == "missing_order_id":
        record["order_id"] = None

    elif issue == "negative_amount":
        record["financials"]["total_amount"] = round(random.uniform(-5000, -1), 2)
        record["items"][0]["unit_price"]     = round(random.uniform(-500, -1), 2)

    elif issue == "invalid_score":
        record["supplier"]["performance_score"] = random.randint(101, 999)

    elif issue == "missing_customer":
        record["customer"] = {}

    return record


def generate_batch(batch_num: int, start_order: int) -> tuple:
    """
    Generate one batch of RECORDS_PER_FILE records.
    Mix: 70% clean  20% messy  10% bad

    Returns: (records, clean_count, messy_count, bad_count)
    """
    records     = []
    clean_count = 0
    messy_count = 0
    bad_count   = 0

    for i in range(RECORDS_PER_FILE):
        order_num = start_order + i
        roll      = random.random()

        if roll < 0.70:
            records.append(generate_clean_record(order_num))
            clean_count += 1
        elif roll < 0.90:
            records.append(generate_messy_record(order_num))
            messy_count += 1
        else:
            records.append(generate_bad_record(order_num))
            bad_count += 1

    print(f"   {clean_count} clean   {messy_count} messy   {bad_count} bad")
    print(f"   → STG_ORDERS: {clean_count + messy_count} (clean + messy cleaned by SP)")
    print(f"   → DEAD_LETTER: {bad_count} (unrecoverable)")
    return records, clean_count, messy_count, bad_count


# ─────────────────────────────────────────────
# ADLS GEN2 HELPERS
# ─────────────────────────────────────────────
def connect_to_adls() -> BlobServiceClient:
    print("\nConnecting to ADLS Gen2...")
    if not CONNECTION_STRING:
        raise SystemExit("   AZURE_STORAGE_CONNECTION_STRING is not set. See setup.md.")
    try:
        client = BlobServiceClient.from_connection_string(CONNECTION_STRING)
        client.get_service_properties()
        print("   Connected successfully.\n")
        return client
    except Exception as e:
        print(f"   Connection failed: {e}")
        print("   Check the AZURE_STORAGE_CONNECTION_STRING environment variable.")
        raise


def upload_batch(records: list, client: BlobServiceClient, container: str) -> None:
    ts        = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
    file_name = f"supply_chain_{ts}.json"
    json_data = json.dumps(records, indent=2, default=str)

    blob_client = client.get_blob_client(container=container, blob=file_name)
    blob_client.upload_blob(json_data, overwrite=True)
    print(f"   Uploaded -> {container}/{file_name}  ({len(records)} records)")


# ─────────────────────────────────────────────
# MODE 1 — HISTORICAL LOAD
# ─────────────────────────────────────────────
def run_historical(client: BlobServiceClient, env: str) -> None:
    container     = CONTAINERS[env]
    order_counter = ORDER_RANGES[env]["historical"]

    total_clean = 0
    total_messy = 0
    total_bad   = 0

    print("-" * 60)
    print(f"HISTORICAL LOAD — {env.upper()}")
    print(f"   Container : {container}")
    print(f"   Files     : {HISTORICAL_FILE_COUNT} x {RECORDS_PER_FILE} records = {HISTORICAL_FILE_COUNT * RECORDS_PER_FILE} total")
    print(f"   Orders    : ORD-{order_counter:05d} -> ORD-{order_counter + (HISTORICAL_FILE_COUNT * RECORDS_PER_FILE) - 1:05d}")
    print("-" * 60)

    for batch_num in range(1, HISTORICAL_FILE_COUNT + 1):
        print(f"\nFile {batch_num}/{HISTORICAL_FILE_COUNT}  (orders {order_counter}-{order_counter + RECORDS_PER_FILE - 1})")
        records, clean, messy, bad = generate_batch(batch_num, order_counter)
        upload_batch(records, client, container)
        total_clean += clean
        total_messy += messy
        total_bad   += bad
        order_counter += RECORDS_PER_FILE
        time.sleep(1)

    total_records = HISTORICAL_FILE_COUNT * RECORDS_PER_FILE

    print(f"\n{'=' * 60}")
    print(f"HISTORICAL LOAD COMPLETE — {env.upper()}")
    print(f"{'=' * 60}")
    print(f"   Total records uploaded  : {total_records}")
    print(f"   Clean records           : {total_clean}  (well-formed)")
    print(f"   Messy records           : {total_messy}  (cleanable by SP)")
    print(f"   Bad records             : {total_bad}  (unrecoverable)")
    print(f"")
    print(f"   EXPECTED IN SNOWFLAKE:")
    print(f"   {'─' * 45}")
    print(f"   RAW_ORDERS (Bronze)     : {total_records}")
    print(f"   STG_ORDERS (Silver)     : {total_clean + total_messy}  (clean + messy)")
    print(f"   DEAD_LETTER (Silver)    : {total_bad}  (bad only)")
    print(f"   FACT_ORDERS (Silver)    : ≤ {total_clean + total_messy}  (after dedup)")
    print(f"   AGG_BASE (Gold)         : = FACT_ORDERS count")
    print(f"{'=' * 60}\n")


# ─────────────────────────────────────────────
# MODE 2 — CONTINUOUS LOAD
# ─────────────────────────────────────────────
def run_continuous(client: BlobServiceClient, env: str) -> None:
    container     = CONTAINERS[env]
    order_counter = ORDER_RANGES[env]["continuous"]
    batch_num     = 1

    total_clean = 0
    total_messy = 0
    total_bad   = 0

    print("-" * 60)
    print(f"CONTINUOUS LOAD — {env.upper()}")
    print(f"   Container : {container}")
    print(f"   Records   : {RECORDS_PER_FILE} per file  1 file every {CONTINUOUS_INTERVAL}s")
    print(f"   Orders    : ORD-{order_counter:05d} onwards")
    print(f"   Press Ctrl+C to stop")
    print("-" * 60)

    try:
        while True:
            print(f"\nFile {batch_num}  [{datetime.utcnow().strftime('%H:%M:%S')} UTC]"
                  f"  (orders {order_counter}-{order_counter + RECORDS_PER_FILE - 1})")
            records, clean, messy, bad = generate_batch(batch_num, order_counter)
            upload_batch(records, client, container)
            total_clean += clean
            total_messy += messy
            total_bad   += bad
            order_counter += RECORDS_PER_FILE
            batch_num     += 1
            print(f"   Next file in {CONTINUOUS_INTERVAL}s...  (Ctrl+C to stop)")
            time.sleep(CONTINUOUS_INTERVAL)

    except KeyboardInterrupt:
        total_files   = batch_num - 1
        total_records = total_files * RECORDS_PER_FILE
        print(f"\n{'=' * 60}")
        print(f"CONTINUOUS LOAD STOPPED — {env.upper()}")
        print(f"{'=' * 60}")
        print(f"   Files uploaded          : {total_files}")
        print(f"   Total records           : {total_records}")
        print(f"   Clean                   : {total_clean}  (→ STG_ORDERS)")
        print(f"   Messy (cleanable)       : {total_messy}  (→ STG_ORDERS)")
        print(f"   Bad (unrecoverable)     : {total_bad}  (→ DEAD_LETTER)")
        print(f"")
        print(f"   EXPECTED IN SNOWFLAKE (cumulative):")
        print(f"   {'─' * 45}")
        print(f"   RAW_ORDERS  : +{total_records}")
        print(f"   STG_ORDERS  : +{total_clean + total_messy}")
        print(f"   DEAD_LETTER : +{total_bad}")
        print(f"   FACT_ORDERS : ≤ +{total_clean + total_messy} (after dedup)")
        print(f"   AGG_BASE    : = FACT_ORDERS")
        print(f"{'=' * 60}\n")


# ─────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="DataToCrunch — Supply Chain JSON Data Generator"
    )
    parser.add_argument(
        "--env",
        choices=["dev", "prod"],
        required=True,
        help="dev: upload to supply-chain-raw-dev | prod: upload to supply-chain-raw-prod"
    )
    parser.add_argument(
        "--mode",
        choices=["historical", "continuous"],
        required=True,
        help="historical: 300 records once | continuous: 100 records every 30s"
    )
    args = parser.parse_args()

    print("=" * 60)
    print("  DataToCrunch — Supply Chain Data Generator")
    print(f"  Environment : {args.env.upper()}")
    print(f"  Mode        : {args.mode.upper()}")
    print(f"  Container   : {CONTAINERS[args.env]}")
    print("=" * 60)

    client = connect_to_adls()

    if args.mode == "historical":
        run_historical(client, args.env)
    elif args.mode == "continuous":
        run_continuous(client, args.env)


if __name__ == "__main__":
    main()