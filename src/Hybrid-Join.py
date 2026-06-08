"""
Hybrid-Join.py
==============
Walmart Near-Real-Time Data Warehouse — HYBRIDJOIN ETL Pipeline

Course : DS3003 & DS3004 | Data Warehousing & Business Intelligence
Author : Ash Al Meeqaat | 23i-2586

What this script does
---------------------
1. Producer thread — streams transactional_data.csv into the stream buffer
2. Joiner thread  — implements HYBRIDJOIN to enrich each stream tuple with
                    customer and product master data, then outputs dw_loaded.csv
3. Loader         — reads dw_loaded.csv and bulk-inserts into master_table_sale
                    in MySQL (credentials taken from the user at runtime)

Run:
    python Hybrid-Join.py
"""

import os
import csv
import sys
import time
import getpass
import threading
from collections import deque, defaultdict

import pandas as pd
import mysql.connector
from datetime import datetime

# ============================================================
# CONFIGURATION
# ============================================================

hS               = 10_000   # Hash table slots
vP               = 500       # Disk partition size (tuples per load)
stream_buffer_max = 5_000   # Max stream buffer size
BATCH_SIZE       = 1_000    # MySQL insert batch size

# Paths — keep CSV files in the same folder as this script,
# OR update these to absolute paths if needed.
BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
DATA_DIR   = os.path.join(BASE_DIR, "..", "data", "raw")

TXN_FILE   = os.path.join(DATA_DIR, "transactional_data.csv")
CUST_FILE  = os.path.join(DATA_DIR, "customer_master_data.csv")
PROD_FILE  = os.path.join(DATA_DIR, "product_master_data.csv")
OUTPUT_FILE = os.path.join(BASE_DIR, "..", "data", "processed", "dw_loaded.csv")


# ============================================================
# HELPER
# ============================================================

def normalize_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Strip whitespace and lowercase all column names."""
    df.columns = [c.strip().lower() for c in df.columns]
    return df


# ============================================================
# LOAD MASTER DATA (R — disk-based relation)
# ============================================================

print("Loading master data...")

cust_df = normalize_cols(pd.read_csv(CUST_FILE, dtype=str).fillna(""))
cust_df_sorted = cust_df.sort_values(by="customer_id").reset_index(drop=True)
R_records = cust_df_sorted.to_dict(orient="records")
num_R = len(R_records)

# Build index on customer_id for fast partition lookup
index_R: dict = defaultdict(list)
for pos, rec in enumerate(R_records):
    index_R[rec["customer_id"]].append(pos)

prod_df = normalize_cols(pd.read_csv(PROD_FILE, dtype=str).fillna(""))
product_lookup: dict = prod_df.set_index("product_id").to_dict(orient="index")

print(f"  Customers loaded : {num_R} records")
print(f"  Products loaded  : {len(product_lookup)} records")


# ============================================================
# HYBRIDJOIN DATA STRUCTURES
# ============================================================

stream_buffer    = deque(maxlen=stream_buffer_max)  # Stream Buffer
hash_table       = defaultdict(list)                  # Hash Table H (multi-map)
queue            = deque()                             # FIFO Queue (doubly-linked sim)
active_stream_ids = set()

dw_output = []
dw_lock   = threading.Lock()

producer_done = threading.Event()

w_lock = threading.Lock()
w = hS   # Available hash table slots


# ============================================================
# PRODUCER THREAD — simulates streaming transactional data
# ============================================================

def producer():
    """Read transactional_data.csv and push tuples into the stream buffer."""
    stream_id_counter = 0

    with open(TXN_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        reader.fieldnames = [name.strip().lower() for name in reader.fieldnames]

        for row in reader:
            row = {k.strip().lower(): v.strip() for k, v in row.items()}
            row["customer_id"] = row.get("customer_id", "")
            row["product_id"]  = row.get("product_id", "")
            row["order_id"]    = row.get("orderid", "")
            row["quantity"]    = int(row.get("quantity", 0) or 0)

            sid = f"S{stream_id_counter}"
            stream_id_counter += 1
            stream_buffer.append((sid, row))

    producer_done.set()
    print(f"[Producer] Done — {stream_id_counter} tuples streamed.")


# ============================================================
# DISK PARTITION LOADER
# ============================================================

def load_disk_partition_for_key(key: str) -> list:
    """Load vP records from R starting at the indexed position for key."""
    positions = index_R.get(key, [])
    if positions:
        start = positions[0]
        end   = min(start + vP, num_R)
        return R_records[start:end]

    # Fallback: hash to a pseudo-position
    pseudo = abs(hash(key)) % num_R
    end    = min(pseudo + vP, num_R)
    return R_records[pseudo:end]


# ============================================================
# JOINER THREAD — HYBRIDJOIN algorithm
# ============================================================

def joiner():
    global w

    iteration = 0

    while True:
        # ── Step 2: Load up to w tuples from stream buffer into hash table ──
        with w_lock:
            free_slots = w

        if free_slots > 0 and len(stream_buffer) > 0:
            to_load = min(free_slots, len(stream_buffer))
            for _ in range(to_load):
                sid, tup = stream_buffer.popleft()
                key = tup["customer_id"]
                hash_table[key].append((sid, tup))
                queue.append((sid, key))
                active_stream_ids.add(sid)
                with w_lock:
                    w -= 1

        # ── Termination condition ──
        if producer_done.is_set() and len(hash_table) == 0 and len(stream_buffer) == 0:
            break

        if len(hash_table) == 0:
            time.sleep(0.01)
            continue

        # ── Step 3: Get oldest key from queue and load disk partition ──
        oldest_key = None
        while queue:
            sid, key = queue[0]
            if sid in active_stream_ids:
                oldest_key = key
                break
            else:
                queue.popleft()

        if oldest_key is None:
            time.sleep(0.01)
            continue

        disk_part = load_disk_partition_for_key(oldest_key)

        # ── Step 4: Probe hash table with disk partition ──
        matched_ids = []

        for r in disk_part:
            rkey = r["customer_id"]
            if rkey not in hash_table:
                continue

            for sid, tup in list(hash_table[rkey]):
                # Build enriched output tuple
                enriched = {}

                # Transaction fields
                enriched["order_id"]    = tup["order_id"]
                enriched["customer_id"] = tup["customer_id"]
                enriched["product_id"]  = tup["product_id"]
                enriched["quantity"]    = tup["quantity"]
                enriched["txn_date"]    = tup.get("date", "")

                # Customer fields (from R)
                enriched["cust_gender"]                    = r.get("gender", "")
                enriched["cust_age"]                       = r.get("age", "")
                enriched["cust_occupation"]                = r.get("occupation", "")
                enriched["cust_city_category"]             = r.get("city_category", "")
                enriched["cust_stay_in_current_city_years"] = r.get("stay_in_current_city_years", "")
                enriched["cust_marital_status"]            = r.get("marital_status", "")

                # Product fields (from product_lookup)
                prod = product_lookup.get(tup["product_id"], {})
                enriched["prod_product_category"] = prod.get("product_category", "")
                enriched["prod_price"]             = prod.get("price$", 0)
                enriched["prod_storeid"]           = prod.get("storeid", "")
                enriched["prod_storename"]         = prod.get("storename", "")
                enriched["prod_supplierid"]        = prod.get("supplierid", "")
                enriched["prod_suppliername"]      = prod.get("suppliername", "")

                # Computed sales metric
                try:
                    price = float(prod.get("price$", 0))
                except (ValueError, TypeError):
                    price = 0.0

                enriched["price"]       = price
                enriched["total_sales"] = price * enriched["quantity"]

                with dw_lock:
                    dw_output.append(enriched)

                matched_ids.append(sid)

            del hash_table[rkey]

        # ── Step 4 cont: Free matched slots (increment w) ──
        with w_lock:
            for sid in matched_ids:
                if sid in active_stream_ids:
                    active_stream_ids.remove(sid)
                    w += 1

        iteration += 1
        if iteration % 500 == 0:
            print(f"[Joiner] Iteration {iteration} | dw_output size: {len(dw_output)}")

        time.sleep(0.001)

    # ── Dump enriched results to CSV ──
    df = pd.DataFrame(dw_output)
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    df.to_csv(OUTPUT_FILE, index=False)
    print(f"[Joiner] HYBRIDJOIN complete → {OUTPUT_FILE} ({len(dw_output)} rows)")


# ============================================================
# MYSQL LOADER — load dw_loaded.csv into master_table_sale
# ============================================================

def get_db_credentials() -> dict:
    """Prompt user for MySQL credentials at runtime."""
    print("\n--- MySQL Connection ---")
    host     = input("Host     [localhost]: ").strip() or "localhost"
    user     = input("User     [root]:      ").strip() or "root"
    password = getpass.getpass("Password:             ")
    database = input("Database [dwh_project]: ").strip() or "dwh_project"
    return {"host": host, "user": user, "password": password, "database": database}


def load_dw_to_mysql(db_config: dict):
    """Read dw_loaded.csv and insert into master_table_sale in batches."""
    conn   = mysql.connector.connect(**db_config)
    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO master_table_sale (
            Order_ID, Customer_ID, Gender, Age_Group, Occupation,
            City_Category, Stay_In_Current_City_Years, Marital_Status,
            Product_ID, Product_Category, Price,
            StoreID, StoreName, SupplierID, SupplierName,
            Txn_Date, Quantity, Total_Sales
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """

    batch = []
    total_inserted = 0

    def safe(val, cast, default):
        try:
            return cast(val)
        except (ValueError, TypeError):
            return default

    with open(OUTPUT_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            txn_date = None
            if row.get("txn_date"):
                try:
                    txn_date = datetime.strptime(row["txn_date"], "%Y-%m-%d").date()
                except ValueError:
                    txn_date = None

            batch.append((
                safe(row.get("order_id"), int, 0),
                row.get("customer_id", ""),
                row.get("cust_gender", ""),
                row.get("cust_age", ""),
                row.get("cust_occupation", ""),
                row.get("cust_city_category", ""),
                row.get("cust_stay_in_current_city_years", ""),
                safe(row.get("cust_marital_status"), int, 0),
                row.get("product_id", ""),
                row.get("prod_product_category", ""),
                safe(row.get("prod_price"), float, 0.0),
                safe(row.get("prod_storeid"), int, 0),
                row.get("prod_storename", ""),
                safe(row.get("prod_supplierid"), int, 0),
                row.get("prod_suppliername", ""),
                txn_date,
                safe(row.get("quantity"), int, 0),
                safe(row.get("total_sales"), float, 0.0),
            ))

            if len(batch) >= BATCH_SIZE:
                cursor.executemany(insert_sql, batch)
                conn.commit()
                total_inserted += len(batch)
                print(f"  Inserted {total_inserted} rows...")
                batch = []

    if batch:
        cursor.executemany(insert_sql, batch)
        conn.commit()
        total_inserted += len(batch)

    cursor.close()
    conn.close()
    print(f"[Loader] Done — {total_inserted} rows loaded into master_table_sale.")


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    print("=" * 55)
    print("  Walmart DWH — HYBRIDJOIN ETL Pipeline")
    print("  Author: Ash Al Meeqaat | 23i-2586")
    print("=" * 55)

    # Phase 1 & 2: Run producer + joiner concurrently
    print("\n[Phase 1/2] Starting HYBRIDJOIN (producer + joiner)...")
    t_producer = threading.Thread(target=producer, daemon=True)
    t_joiner   = threading.Thread(target=joiner)
    t_producer.start()
    t_joiner.start()
    t_producer.join()
    t_joiner.join()

    # Phase 3: Load into MySQL
    print("\n[Phase 3] Loading enriched data into MySQL...")
    db_config = get_db_credentials()
    try:
        load_dw_to_mysql(db_config)
    except mysql.connector.Error as e:
        print(f"[ERROR] MySQL connection failed: {e}")
        print("Check your credentials and ensure the schema is created (sql/Create-DW.sql).")
        sys.exit(1)

    print("\n✔ All phases complete.")
