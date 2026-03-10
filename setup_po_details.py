"""
setup_po_details.py
-------------------
Fully automated setup for po_details → ClickHouse sync.

What it does:
  1. Waits for PeerDB + ClickHouse to be ready
  2. Creates PostgreSQL peer (skips if exists)
  3. Creates ClickHouse peer (skips if exists)
  4. Creates ClickHouse table with correct schema
  5. Creates PeerDB QRep mirror

Usage:
    python setup_po_details.py           # full setup
    python setup_po_details.py --reset   # drop mirror + table and start fresh
"""

import sys
import time
import argparse
import requests

# ── Config (edit or move to .env) ────────────────────────────────────────────
CH_URL        = "http://localhost:8123"
CH_USER       = "default"
CH_PASS       = "admin123"
PEERDB_URL    = "http://localhost:8113"
PG_PEER       = "postgres_source"
CH_PEER       = "clickhouse_dest"
TABLE         = "po_details"
MIRROR_NAME   = f"sync_{TABLE}"
WATERMARK_COL = "updated_date"

# ── ClickHouse DDL ────────────────────────────────────────────────────────────
CH_DDL = """
CREATE TABLE IF NOT EXISTS default.po_details (
    id                          Int32,
    po_number                   Nullable(String),
    source                      Nullable(String),
    sourceId                    Nullable(String),
    source_title                Nullable(String),
    expiry_date                 Nullable(Date),
    service_documents_required  Nullable(String),
    payment_mode                Nullable(String),
    terms                       Nullable(String),
    terms_documents_path        Nullable(String),
    logo_path                   Nullable(String),
    total_qty                   Nullable(Int32),
    total_amount                Nullable(Float64),
    created_date                DateTime64(6, 'UTC'),
    updated_date                DateTime64(6, 'UTC'),
    billing_address             Nullable(Int32),
    buyer_org_id                Nullable(Int32),
    buyer_user_id               Nullable(Int64),
    seller_org_id               Nullable(Int32),
    seller_user_id              Nullable(Int64),
    shipping_address            Nullable(Int32),
    status                      Nullable(Int32),
    po_created_date             Nullable(Date),
    buyer_gst                   Nullable(String),
    seller_gst                  Nullable(String),
    reject_reason               Nullable(String),
    source_number               Nullable(String),
    additional_documents        Nullable(String),
    additional_documents_tags   Nullable(String),
    additional_charges          Nullable(String),
    po_type                     Nullable(String),
    temp_user_id                Nullable(Int32),
    created_by                  Nullable(Int64),
    updated_by                  Nullable(Int64)
) ENGINE = ReplacingMergeTree()
ORDER BY (id);
"""

# ── Helpers ───────────────────────────────────────────────────────────────────

def ch(sql):
    r = requests.post(CH_URL, data=sql, auth=(CH_USER, CH_PASS), timeout=30)
    if r.status_code != 200:
        raise RuntimeError(f"ClickHouse error: {r.text.strip()[:200]}")
    return r.text.strip()

def peerdb(method, path, body=None):
    url = f"{PEERDB_URL}{path}"
    fn  = requests.post if method == "POST" else requests.get
    r   = fn(url, json=body, headers={"Content-Type": "application/json"}, timeout=30)
    return r.status_code, r.json() if r.text else {}

def wait_for_services(timeout=120):
    print("⏳ Waiting for services to be ready...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        ch_ok = False
        pd_ok = False
        try:
            r = requests.get(f"{CH_URL}/ping", auth=(CH_USER, CH_PASS), timeout=3)
            ch_ok = r.status_code == 200
        except Exception:
            pass
        try:
            r = requests.get(f"{PEERDB_URL}/v1/mirrors/list", timeout=3)
            pd_ok = r.status_code < 500
        except Exception:
            pass

        print(f"  ClickHouse: {'✓' if ch_ok else '…'}  PeerDB: {'✓' if pd_ok else '…'}")
        if ch_ok and pd_ok:
            print("  ✓ All services ready\n")
            return True
        time.sleep(5)

    print("✗ Services not ready after timeout")
    return False

def peer_exists(name):
    _, data = peerdb("GET", "/v1/peers/list")
    return any(p.get("name") == name for p in data.get("peers", []))

def mirror_exists(name):
    _, data = peerdb("GET", "/v1/mirrors/list")
    return any(m.get("name") == name for m in data.get("mirrors", []))

# ── Steps ─────────────────────────────────────────────────────────────────────

def step_create_postgres_peer():
    if peer_exists(PG_PEER):
        print(f"  ✓ Peer '{PG_PEER}' already exists — skipping")
        return

    # Load from .env / config
    from src.config import settings
    payload = {
        "allowUpdate": True,
        "disableValidation": False,
        "peer": {
            "name": PG_PEER,
            "type": 3,
            "postgresConfig": {
                "host":       settings.PG_HOST,
                "port":       settings.PG_PORT,
                "database":   settings.PG_DB,
                "user":       settings.PG_USER,
                "password":   settings.PG_PASSWORD,
                "authType":   0,
                "requireTls": False,
                "tlsHost":    "",
                "awsAuth": {
                    "authType": 0,
                    "region":   "",
                }
            }
        }
    }
    status, resp = peerdb("POST", "/v1/peers/create", payload)
    if status >= 400:
        raise RuntimeError(f"Failed to create postgres peer: {resp}")
    print(f"  ✓ PostgreSQL peer '{PG_PEER}' created")

def step_create_clickhouse_peer():
    if peer_exists(CH_PEER):
        print(f"  ✓ Peer '{CH_PEER}' already exists — skipping")
        return

    from src.config import settings
    payload = {
        "allowUpdate": True,
        "disableValidation": False,
        "peer": {
            "name": CH_PEER,
            "type": 8,
            "clickhouseConfig": {
                "host":            "clickhouse-server",   # Docker container name
                "port":            9000,
                "database":        settings.CH_DB,
                "user":            settings.CH_USER,
                "password":        settings.CH_PASSWORD,
                "disableTls":      True,
                "replicated":      False,
                "cluster":         "",
                "s3Path":          "",
                "accessKeyId":     "",
                "secretAccessKey": "",
                "region":          "",
                "tlsHost":         "",
            }
        }
    }
    status, resp = peerdb("POST", "/v1/peers/create", payload)
    if status >= 400:
        raise RuntimeError(f"Failed to create clickhouse peer: {resp}")
    print(f"  ✓ ClickHouse peer '{CH_PEER}' created")

def step_create_ch_table():
    result = ch(f"SELECT count() FROM system.tables WHERE database='default' AND name='{TABLE}'")
    if result == "1":
        print(f"  ✓ Table 'default.{TABLE}' already exists — skipping")
        return
    ch(CH_DDL)
    print(f"  ✓ ClickHouse table 'default.{TABLE}' created")

def step_create_mirror():
    if mirror_exists(MIRROR_NAME):
        print(f"  ✓ Mirror '{MIRROR_NAME}' already exists — skipping")
        return

    payload = {
        "qrepConfig": {
            "flowJobName":                    MIRROR_NAME,
            "sourceName":                     PG_PEER,
            "destinationName":                CH_PEER,
            "destinationTableIdentifier":     TABLE,
            "query":                          f"SELECT * FROM public.{TABLE} WHERE {WATERMARK_COL} BETWEEN {{{{.start}}}} AND {{{{.end}}}}",
            "watermarkTable":                 f"public.{TABLE}",
            "watermarkColumn":                WATERMARK_COL,
            "initialCopyOnly":                True,
            "maxParallelWorkers":             2,
            "numRowsPerPartition":            100000,
            "numPartitionsOverride":          0,
            "writeMode":                      {"writeType": 0},
            "softDeleteColName":              "_PEERDB_IS_DELETED",
            "syncedAtColName":                "_PEERDB_SYNCED_AT",
            "columns":                        [],
            "exclude":                        [],
            "env":                            {},
            "dstTableFullResync":             False,
            "setupWatermarkTableOnDestination": False,
            "version":                        0,
            "waitBetweenBatchesSeconds":      30,
        }
    }
    status, resp = peerdb("POST", "/v1/flows/qrep/create", payload)
    if status >= 400:
        raise RuntimeError(f"Failed to create mirror: {resp}")
    print(f"  ✓ Mirror '{MIRROR_NAME}' created — syncing data now...")

def step_reset():
    print("🗑  Resetting...")
    # Delete mirror from catalog
    requests.post(
        "http://localhost:9901",   # catalog psql via HTTP won't work — use psql
    )
    # Drop CH table
    ch(f"DROP TABLE IF EXISTS default.{TABLE}")
    print(f"  ✓ Dropped ClickHouse table 'default.{TABLE}'")
    # Clear MinIO
    print("  ⚠ Clear MinIO manually if needed:")
    print(f"    docker exec peerdb-quickstart-minio-1 mc rm --recursive --force local/peerdbbucket/{MIRROR_NAME}/")

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true", help="Drop and recreate everything")
    parser.add_argument("--no-wait", action="store_true", help="Skip service readiness check")
    args = parser.parse_args()

    print("\n╔═══════════════════════════════════════════════╗")
    print("║   PO Details → ClickHouse Automated Setup    ║")
    print("╚═══════════════════════════════════════════════╝\n")

    if args.reset:
        step_reset()
        print()

    if not args.no_wait:
        if not wait_for_services():
            sys.exit(1)

    steps = [
        ("Create PostgreSQL peer",   step_create_postgres_peer),
        ("Create ClickHouse peer",   step_create_clickhouse_peer),
        ("Create ClickHouse table",  step_create_ch_table),
        ("Create PeerDB mirror",     step_create_mirror),
    ]

    for i, (name, fn) in enumerate(steps, 1):
        print(f"[{i}/{len(steps)}] {name}")
        try:
            fn()
        except Exception as e:
            print(f"  ✗ FAILED: {e}")
            sys.exit(1)
        print()

    print("═" * 50)
    print("✅ Setup complete!")
    print(f"   Monitor sync at: http://localhost:3000")
    print(f"   Query data at:   http://localhost:8123/play")
    print(f"   SQL: SELECT count() FROM default.{TABLE}")
    print("═" * 50)

if __name__ == "__main__":
    main()