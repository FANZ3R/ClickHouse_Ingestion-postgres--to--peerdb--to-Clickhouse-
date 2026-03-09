"""
Connects to PostgreSQL, reads table schema, auto-generates ClickHouse DDL.
"""

import psycopg2
import psycopg2.extras
from src.config import settings
from src.logger import get_logger

logger = get_logger(__name__)

PG_TO_CH_TYPES = {
    "smallint": "Int16", "integer": "Int32", "int": "Int32",
    "int2": "Int16", "int4": "Int32", "int8": "Int64",
    "bigint": "Int64", "serial": "Int32", "bigserial": "Int64",
    "smallserial": "Int16",
    "real": "Float32", "double precision": "Float64",
    "float4": "Float32", "float8": "Float64",
    "numeric": "Decimal(38, 10)", "decimal": "Decimal(38, 10)",
    "money": "Decimal(19, 4)",
    "text": "String", "varchar": "String", "character varying": "String",
    "character": "FixedString(1)", "char": "FixedString(1)",
    "bpchar": "String", "name": "String", "citext": "String",
    "boolean": "UInt8", "bool": "UInt8",
    "date": "Date",
    "timestamp": "DateTime64(6)",
    "timestamp without time zone": "DateTime64(6)",
    "timestamp with time zone": "DateTime64(6, 'UTC')",
    "timestamptz": "DateTime64(6, 'UTC')",
    "time": "String", "interval": "String",
    "uuid": "UUID",
    "json": "String", "jsonb": "String",
    "bytea": "String", "inet": "String", "cidr": "String",
    "macaddr": "String", "xml": "String",
    "tsvector": "String", "tsquery": "String",
    "oid": "UInt32",
}


def _map_type(pg_type: str, is_nullable: bool) -> str:
    base = pg_type.lower().strip()
    is_array = base.endswith("[]") or base.startswith("array")
    if is_array:
        base = base.replace("[]", "").replace("array", "").strip()
        inner = PG_TO_CH_TYPES.get(base, "String")
        ch_type = f"Array({inner})"
    else:
        ch_type = PG_TO_CH_TYPES.get(base, "String")
    if is_nullable:
        ch_type = f"Nullable({ch_type})"
    return ch_type


def get_connection():
    return psycopg2.connect(
        host=settings.PG_HOST,
        port=settings.PG_PORT,
        dbname=settings.PG_DB,
        user=settings.PG_USER,
        password=settings.PG_PASSWORD,
        cursor_factory=psycopg2.extras.RealDictCursor,
        connect_timeout=15,
    )


def introspect_table(table_name: str, schema: str = "public") -> dict:
    logger.info(f"Introspecting {schema}.{table_name}...")
    conn = get_connection()
    cur = conn.cursor()

    cur.execute("""
        SELECT column_name, data_type, udt_name, character_maximum_length,
               numeric_precision, numeric_scale, is_nullable, column_default,
               ordinal_position
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (schema, table_name))
    raw_cols = cur.fetchall()

    if not raw_cols:
        raise ValueError(f"Table '{schema}.{table_name}' not found or has no columns.")

    cur.execute("""
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name
         AND tc.table_schema    = kcu.table_schema
        WHERE tc.table_schema = %s AND tc.table_name = %s
          AND tc.constraint_type = 'PRIMARY KEY'
        ORDER BY kcu.ordinal_position
    """, (schema, table_name))
    primary_keys = [r["column_name"] for r in cur.fetchall()]

    cur.execute("SELECT reltuples::bigint AS estimate FROM pg_class WHERE relname = %s", (table_name,))
    row_est = cur.fetchone()
    row_count = row_est["estimate"] if row_est else 0

    cur.close()
    conn.close()

    columns = []
    for col in raw_cols:
        is_nullable = col["is_nullable"] == "YES"
        pg_type = col["data_type"]
        if pg_type in ("USER-DEFINED", "ARRAY"):
            pg_type = col["udt_name"].lstrip("_")
        ch_type = _map_type(pg_type, is_nullable=is_nullable)
        columns.append({
            "name":     col["column_name"],
            "pg_type":  pg_type,
            "ch_type":  ch_type,
            "nullable": is_nullable,
            "is_pk":    col["column_name"] in primary_keys,
            "default":  col["column_default"],
        })

    ch_ddl = _generate_ch_ddl(table_name, columns, primary_keys)
    logger.info(f"  → {len(columns)} columns | PKs: {primary_keys} | ~{row_count:,} rows")

    return {
        "table_name":   table_name,
        "pg_schema":    schema,
        "columns":      columns,
        "primary_keys": primary_keys,
        "ch_ddl":       ch_ddl,
        "row_count":    row_count,
    }


def _generate_ch_ddl(table_name: str, columns: list, primary_keys: list) -> str:
    col_lines = [f"    `{col['name']}` {col['ch_type']}" for col in columns]
    col_lines.append("    `_peerdb_synced_at` DateTime64(9) DEFAULT now64()")
    col_lines.append("    `_peerdb_is_deleted` Int8 DEFAULT 0")
    col_lines.append("    `_peerdb_version`    Int64 DEFAULT 0")
    cols_sql = ",\n".join(col_lines)

    if primary_keys:
        order_by = ", ".join(f"`{pk}`" for pk in primary_keys)
        pk_sql = f"PRIMARY KEY ({order_by})\nORDER BY ({order_by})"
    else:
        first = columns[0]["name"]
        pk_sql = f"ORDER BY (`{first}`)"

    return f"""-- Auto-generated by pg-clickhouse-peerdb
-- Source: PostgreSQL table '{table_name}'
-- Engine: ReplacingMergeTree (PeerDB CDC compatible)

CREATE TABLE IF NOT EXISTS `{table_name}`
(
{cols_sql}
)
ENGINE = ReplacingMergeTree(`_peerdb_version`)
{pk_sql};
"""