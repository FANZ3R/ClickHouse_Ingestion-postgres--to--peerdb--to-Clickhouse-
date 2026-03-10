"""
sync_all_tables.py

Syncs ALL tables from PostgreSQL → ClickHouse via PeerDB.
Handles every case:
  - Tables with timestamp column  → QRep with timestamp watermark
  - Tables without timestamp but with id → QRep with id watermark
  - Tables without either  → QRep with first available column

Usage:
    python sync_all_tables.py                  # sync everything
    python sync_all_tables.py --dry-run        # show plan without creating anything
    python sync_all_tables.py --resume TABLE   # skip tables until TABLE then continue
    python sync_all_tables.py --table TABLE    # sync one specific table only
    python sync_all_tables.py --status         # show mirror statuses from PeerDB catalog
"""

import re
import sys
import json
import time
import argparse
import requests
import psycopg2
from dotenv import load_dotenv
import os

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
PG_HOST     = os.getenv("PG_HOST",     "34.93.93.62")
PG_PORT     = int(os.getenv("PG_PORT", "5718"))
PG_DB       = os.getenv("PG_DB",       "bluet_devpy_rel_feb26")
PG_USER     = os.getenv("PG_USER",     "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "Y5mnshpDFF44")

CH_URL      = os.getenv("CH_URL",      "http://localhost:8123")
CH_USER     = os.getenv("CH_USER",     "default")
CH_PASS     = os.getenv("CH_PASS",     "admin123")
CH_DB       = os.getenv("CH_DB",       "default")

PEERDB_URL      = os.getenv("PEERDB_API_URL", "http://localhost:8113")
PG_PEER_NAME    = os.getenv("PG_PEER_NAME",   "postgres_source")
CH_PEER_NAME    = os.getenv("CH_PEER_NAME",   "clickhouse_dest")

CATALOG_DSN = "host=localhost port=9901 user=postgres password=postgres dbname=postgres"

SCHEMA_FILE = "schema.sql"

# ── Watermark column priority lists ───────────────────────────────────────────
TIMESTAMP_COLS = [
    "updated_date", "updated_at", "updated",
    "created_date", "created_at", "created",
    "cdate", "mdate",
    "modified_at", "modified_date", "date_modified",
    "date_created", "date_updated",
    "last_modified", "last_updated",
    "last_update", "last_imported",
    "expire_date", "expiry_date",
    "timestamp", "ts",
]

# ── Type mappings ─────────────────────────────────────────────────────────────
def pg_to_ch_type(pg_type: str) -> str:
    t = pg_type.lower().strip()

    # Handle array types first — e.g. "bigint[]", "integer[]", "text[]"
    if t.endswith("[]"):
        base = t[:-2].strip()
        if "bigint" in base or "int8" in base:       return "Array(Int64)"
        if "integer" in base or "int4" in base:      return "Array(Int32)"
        if "smallint" in base or "int2" in base:     return "Array(Int16)"
        if "real" in base or "float4" in base:       return "Array(Float32)"
        if "double" in base or "float8" in base:     return "Array(Float64)"
        if "numeric" in base or "decimal" in base:   return "Array(Float64)"
        if "bool" in base:                           return "Array(UInt8)"
        return "Array(String)"  # text[], varchar[], uuid[] etc

    # numeric(p,s) / decimal(p,s) → Decimal(p,s)
    decimal_match = re.match(r'(numeric|decimal)\s*\((\d+)\s*,\s*(\d+)\)', t)
    if decimal_match:
        p, s = int(decimal_match.group(2)), int(decimal_match.group(3))
        return f"Nullable(Decimal({p}, {s}))"

    if "bigint" in t or "int8" in t:        return "Nullable(Int64)"
    if "integer" in t or "int4" in t:       return "Nullable(Int32)"
    if "smallint" in t or "int2" in t:      return "Nullable(Int16)"
    if "serial" in t:                        return "Nullable(Int32)"
    if "boolean" in t or "bool" in t:       return "Nullable(UInt8)"
    if "double precision" in t:             return "Nullable(Float64)"
    if "real" in t or "float4" in t:        return "Nullable(Float32)"
    if "numeric" in t or "decimal" in t:    return "Nullable(Decimal(18, 6))"  # plain numeric, no precision
    if "timestamp" in t:                    return "Nullable(DateTime64(6, 'UTC'))"
    if t == "date":                         return "Nullable(Date)"
    if "jsonb" in t or "json" in t:        return "Nullable(String)"
    if "uuid" in t:                         return "Nullable(String)"
    if "inet" in t:                         return "Nullable(String)"
    if "bytea" in t:                        return "Nullable(String)"
    if "text" in t:                         return "Nullable(String)"
    if "character" in t or "varchar" in t:  return "Nullable(String)"
    return "Nullable(String)"

# ── Parse schema.sql ──────────────────────────────────────────────────────────
def parse_schema(filepath: str) -> dict:
    """
    Returns: {
        "table_name": [{"name": col, "type": pg_type, "ch_type": ch_type}, ...]
    }
    """
    with open(filepath) as f:
        content = f.read()

    tables = {}
    pattern = r"CREATE TABLE public\.\"?(\w+)\"?\s*\((.*?)\);"
    for m in re.finditer(pattern, content, re.DOTALL):
        table = m.group(1)
        block = m.group(2)
        columns = []
        for line in block.strip().split("\n"):
            line = line.strip().rstrip(",")
            if not line:
                continue
            if line.upper().startswith(("CONSTRAINT", "PRIMARY KEY", "UNIQUE", "CHECK", "FOREIGN KEY")):
                continue
            col_match = re.match(r'^"?(\w+)"?\s+(.+)$', line)
            if not col_match:
                continue
            col_name = col_match.group(1)
            pg_type_raw = col_match.group(2)
            pg_type = re.split(r"\s+(NOT NULL|DEFAULT|REFERENCES|CHECK|GENERATED)", pg_type_raw, flags=re.IGNORECASE)[0].strip()
            columns.append({
                "name":    col_name,
                "type":    pg_type,
                "ch_type": pg_to_ch_type(pg_type),
            })
        if columns:
            tables[table] = columns
    return tables

# ── Determine watermark for a table ──────────────────────────────────────────
def get_watermark(columns: list) -> tuple:
    """
    Returns (watermark_col, strategy) where strategy is:
      'timestamp' - found a timestamp column
      'id'        - using id as integer watermark
      'first'     - using first column (last resort)
    """
    col_names = [c["name"] for c in columns]
    col_map   = {c["name"]: c for c in columns}

    # 1. Prefer timestamp columns
    for ts in TIMESTAMP_COLS:
        if ts in col_names:
            return ts, "timestamp"

    # 2. Fall back to id
    if "id" in col_names:
        return "id", "id"

    # 3. Last resort: first column
    first = col_names[0]
    return first, "first"

# ── Generate ClickHouse DDL ────────────────────────────────────────────────────
def generate_ch_ddl(table: str, columns: list, watermark: str) -> str:
    col_defs = []
    for col in columns:
        col_defs.append(f"    `{col['name']}` {col['ch_type']}")

    # ORDER BY: watermark col if it's not an Array or Nullable, else first non-Nullable non-Array col
    order_col = None
    for col in columns:
        if col["name"] == watermark and not col["ch_type"].startswith("Array") and not col["ch_type"].startswith("Nullable"):
            order_col = watermark
            break
    if not order_col:
        for col in columns:
            if not col["ch_type"].startswith("Array") and not col["ch_type"].startswith("Nullable"):
                order_col = col["name"]
                break
    # If all columns are Nullable/Array, use tuple() — valid ClickHouse fallback
    order_by = f"({order_col})" if order_col else "tuple()"

    return f"""CREATE TABLE IF NOT EXISTS {CH_DB}.{table}
(
{",\n".join(col_defs)}
)
ENGINE = MergeTree()
ORDER BY {order_by}"""

# ── ClickHouse helpers ────────────────────────────────────────────────────────
def ch_query(sql: str):
    r = requests.post(CH_URL, data=sql, auth=(CH_USER, CH_PASS), timeout=30)
    return r.status_code == 200, r.text

def ch_table_exists(table: str) -> bool:
    ok, text = ch_query(f"EXISTS TABLE {CH_DB}.{table}")
    return ok and text.strip() == "1"

def ch_create_table(table: str, ddl: str) -> bool:
    ok, text = ch_query(ddl)
    if not ok:
        print(f"    ✗ ClickHouse DDL failed: {text[:200]}")
    return ok

# ── PeerDB helpers ────────────────────────────────────────────────────────────
def peerdb_get(path):
    r = requests.get(f"{PEERDB_URL}{path}", headers={"Content-Type": "application/json"}, timeout=10)
    return r.json() if r.status_code == 200 else {}

def peerdb_post(path, payload):
    r = requests.post(f"{PEERDB_URL}{path}", headers={"Content-Type": "application/json"}, json=payload, timeout=60)
    return r.status_code, r.json() if r.content else {}

def mirror_exists(name: str) -> bool:
    data = peerdb_get("/v1/mirrors/list")
    return any(m["name"] == name for m in data.get("mirrors", []))

def create_mirror(mirror_name: str, table: str, watermark: str, strategy: str) -> bool:
    if mirror_exists(mirror_name):
        print(f"    ✓ Mirror already exists — skipping")
        return True

    # Quote table name in SQL query if mixed-case (PostgreSQL is case-sensitive)
    needs_quoting = table != table.lower()
    pg_table_ref = f'"{table}"' if needs_quoting else table

    query = f'SELECT * FROM public.{pg_table_ref} WHERE {watermark} BETWEEN {{{{.start}}}} AND {{{{.end}}}}'
    # watermarkTable must NOT be quoted — PeerDB adds its own quoting internally
    watermark_table = f"public.{table}"

    payload = {
        "qrepConfig": {
            "flowJobName":                      mirror_name,
            "sourceName":                       PG_PEER_NAME,
            "destinationName":                  CH_PEER_NAME,
            "destinationTableIdentifier":       table,
            "query":                            query,
            "watermarkTable":                   watermark_table,
            "watermarkColumn":                  watermark,
            "initialCopyOnly":                  True,
            "maxParallelWorkers":               2,
            "numRowsPerPartition":              100000,
            "numPartitionsOverride":            0,
            "writeMode":                        {"writeType": 0},
            "softDeleteColName":                "_PEERDB_IS_DELETED",
            "syncedAtColName":                  "_PEERDB_SYNCED_AT",
            "columns":                          [],
            "exclude":                          [],
            "env":                              {},
            "dstTableFullResync":               False,
            "setupWatermarkTableOnDestination": False,
            "version":                          0,
            "waitBetweenBatchesSeconds":        30,
        }
    }

    status, resp = peerdb_post("/v1/flows/qrep/create", payload)
    if status >= 400:
        msg = resp.get("message", str(resp))
        print(f"    ✗ Mirror creation failed ({status}): {msg[:200]}")
        return False
    return True

# ── Status check ──────────────────────────────────────────────────────────────
def show_status():
    try:
        conn = psycopg2.connect(CATALOG_DSN)
        cur = conn.cursor()
        cur.execute("""
            SELECT name, flow_status, source_table_identifier, created_at
            FROM flows
            ORDER BY created_at DESC
            LIMIT 50
        """)
        rows = cur.fetchall()
        print(f"\n{'Mirror Name':<40} {'Status':<15} {'Table':<30} {'Created'}")
        print("-" * 110)
        for name, status, table, created in rows:
            print(f"{name:<40} {str(status):<15} {str(table):<30} {created}")
        conn.close()
    except Exception as e:
        print(f"Could not connect to PeerDB catalog: {e}")
        print("Try: psql 'host=localhost port=9901 user=postgres password=postgres dbname=postgres'")

# ── Main sync loop ────────────────────────────────────────────────────────────
def sync_all(dry_run=False, resume_from=None, only_table=None):
    print("Parsing schema.sql...")
    all_tables = parse_schema(SCHEMA_FILE)
    print(f"Found {len(all_tables)} tables\n")

    tables = list(all_tables.items())

    # Filter if --table specified
    if only_table:
        tables = [(t, c) for t, c in tables if t == only_table]
        if not tables:
            print(f"Table '{only_table}' not found in schema.sql")
            return

    # Skip until resume point
    if resume_from:
        idx = next((i for i, (t, _) in enumerate(tables) if t == resume_from), None)
        if idx is None:
            print(f"Resume table '{resume_from}' not found")
            return
        tables = tables[idx:]
        print(f"Resuming from '{resume_from}' ({len(tables)} tables remaining)\n")

    results = {"ok": [], "skipped": [], "failed": []}

    for i, (table, columns) in enumerate(tables, 1):
        watermark, strategy = get_watermark(columns)
        mirror_name = f"mirror_{table}"
        ch_ddl = generate_ch_ddl(table, columns, watermark)

        print(f"[{i}/{len(tables)}] {table}")
        print(f"    Watermark: {watermark} ({strategy})")

        if dry_run:
            print(f"    [DRY RUN] Would create CH table + mirror")
            results["ok"].append(table)
            continue

        # Step 1: Create ClickHouse table
        if ch_table_exists(table):
            print(f"    ✓ CH table already exists")
        else:
            ok = ch_create_table(table, ch_ddl)
            if not ok:
                results["failed"].append(table)
                continue
            print(f"    ✓ CH table created")

        # Step 2: Create PeerDB mirror
        ok = create_mirror(mirror_name, table, watermark, strategy)
        if ok:
            print(f"    ✓ Mirror created: {mirror_name}")
            results["ok"].append(table)
        else:
            results["failed"].append(table)

        # Small delay to avoid overwhelming PeerDB
        time.sleep(0.5)

    # Summary
    print(f"\n{'='*50}")
    print(f"  Done:   {len(results['ok'])}")
    print(f"  Failed: {len(results['failed'])}")
    if results["failed"]:
        print(f"\n  Failed tables:")
        for t in results["failed"]:
            print(f"    - {t}")

    # Save results
    with open("sync_results.json", "w") as f:
        json.dump(results, f, indent=2)
    print(f"\nResults saved to sync_results.json")
    print("Monitor mirrors at http://localhost:3000")

# ── Fix broken mirrors ────────────────────────────────────────────────────────
def fix_broken():
    """
    Delete and recreate mirrors that are broken due to:
    1. Mixed-case table names (PeerDB lowercases without quotes)
    2. Array columns (wrong CH type - String instead of Array)
    """
    all_tables = parse_schema(SCHEMA_FILE)

    # Auto-detect array tables from schema
    ARRAY_TABLES = {
        table for table, columns in all_tables.items()
        if any(col["type"].strip().endswith("[]") for col in columns)
    }

    # Tables with numeric(p,s) columns — need Decimal type not Float64
    DECIMAL_TABLES = set()
    for table, columns in all_tables.items():
        for col in columns:
            if re.match(r'(numeric|decimal)\s*\(\d+\s*,\s*\d+\)', col["type"].lower()):
                DECIMAL_TABLES.add(table)
                break

    broken = []
    for table in all_tables:
        is_mixedcase = table != table.lower()
        is_array = table in ARRAY_TABLES
        is_decimal = table in DECIMAL_TABLES
        if is_mixedcase or is_array or is_decimal:
            reasons = []
            if is_mixedcase: reasons.append("mixedcase")
            if is_array:     reasons.append("array")
            if is_decimal:   reasons.append("decimal")
            broken.append((table, "+".join(reasons)))

    print(f"Found {len(broken)} broken mirrors to fix\n")

    for table, reason in broken:
        mirror_name = f"mirror_{table}"
        columns = all_tables[table]
        watermark, strategy = get_watermark(columns)

        # These tables are confirmed empty in PostgreSQL — skip forever
        CONFIRMED_EMPTY = {
            "projectManagementMaster",
            "userApis_approversflowlogs",
            "userApis_user_groups",
            "userApis_user_user_permissions",
            "auction_autobid_notification",
            "django_celery_beat_solarschedule",
            "payment_charges",
            "plans",
            "seller_product_discounts",
        }
        if table in CONFIRMED_EMPTY:
            print(f"  [skip] {table} — confirmed empty in source ✓")
            continue

        # Skip if ClickHouse already has data — mirror worked fine
        ok, count_text = ch_query(f"SELECT count() FROM {CH_DB}.`{table}`")
        if ok and count_text.strip() not in ("", "0"):
            print(f"  [skip] {table} — already has {count_text.strip()} rows in ClickHouse ✓")
            continue

        print(f"  [{reason}] {table}")

        # Step 1: Delete mirror from PeerDB catalog
        try:
            conn = psycopg2.connect(CATALOG_DSN)
            cur = conn.cursor()
            cur.execute("DELETE FROM flows WHERE name = %s", (mirror_name,))
            conn.commit()
            conn.close()
            print(f"    ✓ Deleted mirror from catalog")
        except Exception as e:
            print(f"    ✗ Could not delete from catalog: {e}")
            continue

        # Step 2: For array/decimal tables, drop and recreate CH table with correct types
        if "array" in reason or "decimal" in reason:
            ch_query(f"DROP TABLE IF EXISTS {CH_DB}.{table}")
            ddl = generate_ch_ddl(table, columns, watermark)
            ok = ch_create_table(table, ddl)
            if not ok:
                print(f"    ✗ Failed to recreate CH table")
                continue
            print(f"    ✓ CH table recreated with Array types")

            # Clear MinIO stale Avro files
            print(f"    Clearing MinIO cache for {mirror_name}...")
            import subprocess
            subprocess.run([
                "docker", "exec", "minio",
                "mc", "rm", "--recursive", "--force",
                f"/data/peerdbbucket/{mirror_name}/"
            ], capture_output=True)
            print(f"    ✓ MinIO cache cleared")

        # Step 3: Recreate mirror with fix
        ok = create_mirror(mirror_name, table, watermark, strategy)
        if ok:
            print(f"    ✓ Mirror recreated: {mirror_name}")
        else:
            print(f"    ✗ Mirror recreation failed")
        print()

    print("Done. Monitor at http://localhost:3000")


# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run",    action="store_true", help="Show plan without creating anything")
    parser.add_argument("--resume",     metavar="TABLE",     help="Skip tables until TABLE then continue")
    parser.add_argument("--table",      metavar="TABLE",     help="Sync one specific table only")
    parser.add_argument("--status",     action="store_true", help="Show mirror statuses")
    parser.add_argument("--fix-broken", action="store_true", help="Delete and recreate broken mirrors (mixed-case + array tables)")
    args = parser.parse_args()

    if args.status:
        show_status()
    elif args.fix_broken:
        fix_broken()
    else:
        sync_all(
            dry_run=args.dry_run,
            resume_from=args.resume,
            only_table=args.table,
        )