"""
Pre-flight checks for PostgreSQL logical replication.
"""

import psycopg2
import psycopg2.extras
from src.config import settings
from src.logger import get_logger

logger = get_logger(__name__)


def check_and_setup_replication(tables: list, schema: str = "public") -> bool:
    conn = psycopg2.connect(
        host=settings.PG_HOST, port=settings.PG_PORT,
        dbname=settings.PG_DB, user=settings.PG_USER,
        password=settings.PG_PASSWORD,
        cursor_factory=psycopg2.extras.RealDictCursor,
        connect_timeout=15,
    )
    cur = conn.cursor()
    all_ok = True

    logger.info("=== PostgreSQL Replication Pre-flight Check ===")

    cur.execute("SHOW wal_level;")
    wal_level = cur.fetchone()["wal_level"]
    if wal_level != "logical":
        logger.error(
            f"  ✗ wal_level = '{wal_level}' — must be 'logical'\n"
            "    Fix: Cloud SQL → Edit → Database flags → wal_level=logical → Restart"
        )
        all_ok = False
    else:
        logger.info("  ✓ wal_level = logical")

    cur.execute("SHOW max_replication_slots;")
    slots = int(cur.fetchone()["max_replication_slots"])
    if slots < 5:
        logger.warning(f"  ⚠ max_replication_slots = {slots} (recommend >= 5)")
    else:
        logger.info(f"  ✓ max_replication_slots = {slots}")

    cur.execute("SHOW max_wal_senders;")
    senders = int(cur.fetchone()["max_wal_senders"])
    if senders < 5:
        logger.warning(f"  ⚠ max_wal_senders = {senders} (recommend >= 5)")
    else:
        logger.info(f"  ✓ max_wal_senders = {senders}")

    for table in tables:
        cur.execute("""
            SELECT relreplident FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = %s AND n.nspname = %s
        """, (table, schema))
        row = cur.fetchone()
        if not row:
            logger.error(f"  ✗ Table '{schema}.{table}' not found")
            all_ok = False
            continue
        identity = row["relreplident"]
        if identity == "n":
            logger.warning(
                f"  ⚠ '{table}' REPLICA IDENTITY NOTHING — UPDATEs/DELETEs won't stream\n"
                f"    Fix: ALTER TABLE {schema}.{table} REPLICA IDENTITY FULL;"
            )
        elif identity in ("f", "d", "i"):
            label = {"f": "FULL", "d": "DEFAULT", "i": "INDEX"}.get(identity, identity)
            logger.info(f"  ✓ '{table}' REPLICA IDENTITY {label}")

    cur.execute("""
        SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = %s
    """, (settings.PG_USER,))
    role = cur.fetchone()
    if role and not (role["rolsuper"] or role["rolreplication"]):
        logger.error(
            f"  ✗ User '{settings.PG_USER}' lacks REPLICATION privilege\n"
            f"    Fix: ALTER ROLE {settings.PG_USER} REPLICATION;"
        )
        all_ok = False
    else:
        logger.info(f"  ✓ User '{settings.PG_USER}' has replication privileges")

    cur.close()
    conn.close()

    if all_ok:
        logger.info("=== ✓ PostgreSQL is ready for CDC ===\n")
    else:
        logger.error("=== ✗ Fix the issues above before proceeding ===\n")
    return all_ok