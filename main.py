"""
Main orchestrator — sync any table from PostgreSQL → ClickHouse via PeerDB.

Usage:
  python main.py                        # sync all tables in config
  python main.py --table po_details     # sync one specific table
  python main.py --status               # show mirror statuses
  python main.py --preflight-only       # connectivity checks only
"""

import argparse
import sys
import yaml
from pathlib import Path

from src.config import settings
from src.logger import get_logger
from src.pg_introspector import introspect_table
from src.clickhouse_setup import setup_clickhouse_table, ClickHouseClient
from src.peerdb_client import PeerDBClient
from src.pg_replication_setup import check_and_setup_replication

logger = get_logger("main")
CONFIG_PATH = Path(__file__).parent / "config" / "tables_config.yaml"


def load_table_configs() -> list:
    with open(CONFIG_PATH) as f:
        data = yaml.safe_load(f)
    return data.get("tables", [])


def run_preflight() -> bool:
    logger.info("── Pre-flight checks ──────────────────────────────────────")
    ch = ClickHouseClient()
    if ch.ping():
        logger.info("  ✓ ClickHouse is reachable")
    else:
        logger.error(f"  ✗ ClickHouse not reachable at {settings.CH_HOST}:{settings.CH_PORT}")
        return False

    peerdb = PeerDBClient()
    if peerdb.ping():
        logger.info(f"  ✓ PeerDB API reachable at {settings.PEERDB_API_URL}")
    else:
        logger.error(
            f"  ✗ PeerDB not reachable at {settings.PEERDB_API_URL}\n"
            "    Run: docker compose up -d  and wait ~60s"
        )
        return False
    return True


def run_pipeline(table_filter: str = None):
    print("\n╔══════════════════════════════════════════════════════╗")
    print("║   PostgreSQL → ClickHouse via PeerDB CDC Pipeline   ║")
    print("╚══════════════════════════════════════════════════════╝\n")

    table_configs = load_table_configs()
    if table_filter:
        table_configs = [t for t in table_configs if t["name"] == table_filter]
        if not table_configs:
            logger.error(f"Table '{table_filter}' not found in config/tables_config.yaml")
            sys.exit(1)

    logger.info(f"Tables to sync: {[t['name'] for t in table_configs]}\n")

    if not run_preflight():
        sys.exit(1)

    # ── Create peers (idempotent — skips if already exist) ────────────────────
    logger.info("── Setting up PeerDB peers ──────────────────────────────────")
    peerdb = PeerDBClient()
    try:
        peerdb.create_postgres_peer()
        peerdb.create_clickhouse_peer()
    except RuntimeError as e:
        logger.error(f"Peer creation failed: {e}")
        sys.exit(1)
    print()

    results = []
    for table_cfg in table_configs:
        table_name  = table_cfg["name"]
        pg_schema   = table_cfg.get("pg_schema", "public")
        mirror_name = f"mirror_{table_name}"

        logger.info(f"── Table: {table_name} ──────────────────────────────────────")

        # ── Introspect PostgreSQL schema ───────────────────────────────────────
        try:
            schema_info = introspect_table(table_name, schema=pg_schema)
        except Exception as e:
            logger.error(f"  ✗ Introspection failed: {e}")
            results.append({"table": table_name, "status": "FAILED", "error": str(e)})
            continue

        # Filter columns if specified in config
        if table_cfg.get("columns"):
            allowed = set(table_cfg["columns"])
            schema_info["columns"] = [c for c in schema_info["columns"] if c["name"] in allowed]

        if table_cfg.get("primary_keys"):
            schema_info["primary_keys"] = table_cfg["primary_keys"]

        # Save generated DDL for inspection
        ddl_path = Path("setup") / f"{table_name}_clickhouse.sql"
        ddl_path.parent.mkdir(exist_ok=True)
        ddl_path.write_text(schema_info["ch_ddl"])
        logger.info(f"  ✓ DDL saved → {ddl_path}")

        # ── Create ClickHouse table ────────────────────────────────────────────
        if not setup_clickhouse_table(table_cfg, schema_info):
            results.append({"table": table_name, "status": "FAILED", "error": "ClickHouse setup failed"})
            continue

        # ── Create PeerDB mirror ───────────────────────────────────────────────
        # Config can override watermark column for tables with non-standard names
        watermark_override = table_cfg.get("watermark_column")
        try:
            peerdb.create_snapshot_mirror(
                mirror_name=mirror_name,
                table_name=table_name,
                pg_schema=pg_schema,
                columns=schema_info["columns"],
                watermark_override=watermark_override,
            )
        except RuntimeError as e:
            logger.error(f"  ✗ Mirror creation failed: {e}")
            results.append({"table": table_name, "status": "FAILED", "error": str(e)})
            continue

        results.append({"table": table_name, "status": "OK", "mirror": mirror_name})
        print()

    # ── Summary ───────────────────────────────────────────────────────────────
    logger.info("═" * 60)
    logger.info("SUMMARY")
    logger.info("═" * 60)
    for r in results:
        icon = "✓" if r["status"] == "OK" else "✗"
        detail = r.get("mirror", r.get("error", ""))
        logger.info(f"  {icon} {r['table']:<30} {r['status']}  {detail}")

    ok_count = sum(1 for r in results if r["status"] == "OK")
    logger.info(f"\n{ok_count}/{len(results)} tables synced.")
    if ok_count == len(results):
        logger.info("🎉 Done! Monitor mirrors at http://localhost:3000")


def show_status():
    import psycopg2
    import psycopg2.extras
    try:
        conn = psycopg2.connect(
            host="localhost", port=9901,
            user="postgres", password="postgres", dbname="postgres",
            cursor_factory=psycopg2.extras.RealDictCursor
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT name, flow_status,
                   source_table_identifier,
                   destination_table_identifier,
                   created_at
            FROM flows
            ORDER BY created_at DESC
        """)
        rows = cur.fetchall()
        cur.close()
        conn.close()
    except Exception as e:
        logger.error(f"Could not query catalog: {e}")
        return

    if not rows:
        logger.info("No mirrors found.")
        return

    header = f"{'Mirror':<40} {'Status':<12} {'Source Table':<35} Created"
    logger.info(header)
    logger.info("-" * 110)
    for r in rows:
        name   = r["name"] or ""
        status = r["flow_status"] or "?"
        src    = r["source_table_identifier"] or ""
        ts     = str(r["created_at"])[:19]
        logger.info(f"{name:<40} {status:<12} {src:<35} {ts}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table",          help="Sync a specific table only")
    parser.add_argument("--status",         action="store_true", help="Show mirror statuses")
    parser.add_argument("--preflight-only", action="store_true", help="Connectivity checks only")
    args = parser.parse_args()

    if args.status:
        show_status()
    elif args.preflight_only:
        run_preflight()
    else:
        run_pipeline(table_filter=args.table)