"""
generate_schemas.py

Builds schemas.json by:
1. Fetching actual schema from ClickHouse (for synced tables) — exact types
2. Falling back to schema.sql (for unsynced tables) — approximate types

Usage:
    python generate_schemas.py

Output:
    schemas.json
"""
import re
import json
import requests

# ── Config ────────────────────────────────────────────────────────────────────
CH_URL      = "http://localhost:8123"
CH_USER     = "default"
CH_PASS     = "admin123"
CH_DATABASE = "default"
SCHEMA_FILE = "schema.sql"

# ── Table descriptions — only thing you maintain manually ─────────────────────
TABLE_CONTEXT = {
    "bt_rfq":              "RFQ (Request for Quotation) requests raised by companies",
    "po_details":          "Purchase orders with vendor and amount details",
    "bt_po_activity_logs": "Activity logs for purchase orders",
    # add new tables here as you sync them:
    # "bt_vendor":         "Vendor master data",
}

# ── Step 1: Fetch from ClickHouse (exact types, Nullable included) ─────────────
def fetch_from_clickhouse() -> dict:
    """Gets actual schemas from ClickHouse for all synced tables"""
    # Get list of tables
    r = requests.post(
        CH_URL,
        data=f"SHOW TABLES FROM {CH_DATABASE} FORMAT JSON",
        auth=(CH_USER, CH_PASS),
        timeout=10
    )
    if r.status_code != 200:
        print(f"WARNING: Could not connect to ClickHouse: {r.text}")
        return {}

    tables = [row["name"] for row in r.json()["data"]]
    print(f"Found {len(tables)} tables in ClickHouse: {tables}")

    schemas = {}
    for table in tables:
        r = requests.post(
            CH_URL,
            data=f"DESCRIBE TABLE {CH_DATABASE}.{table} FORMAT JSON",
            auth=(CH_USER, CH_PASS),
            timeout=10
        )
        if r.status_code != 200:
            continue

        columns = [
            {"name": col["name"], "type": col["type"]}
            for col in r.json()["data"]
        ]
        schemas[table] = columns
        print(f"  ✓ {table} ({len(columns)} columns) — from ClickHouse")

    return schemas

# ── Step 2: Parse schema.sql (fallback for unsynced tables) ───────────────────
def pg_to_ch_type(pg_type: str) -> str:
    pg_type = pg_type.lower().strip()
    if "bigint" in pg_type:           return "Nullable(Int64)"
    if "integer" in pg_type or pg_type == "int": return "Nullable(Int32)"
    if "smallint" in pg_type:         return "Nullable(Int16)"
    if "boolean" in pg_type:          return "Nullable(UInt8)"
    if "double precision" in pg_type: return "Nullable(Float64)"
    if "real" in pg_type:             return "Nullable(Float32)"
    if "numeric" in pg_type or "decimal" in pg_type: return "Nullable(Float64)"
    if "timestamp" in pg_type:        return "Nullable(DateTime64(6, 'UTC'))"
    if "date" in pg_type:             return "Nullable(Date)"
    if "jsonb" in pg_type or "json" in pg_type: return "Nullable(String)"
    return "Nullable(String)"

def fetch_from_sql(filepath: str, skip_tables: set) -> dict:
    """Parses schema.sql for tables not already in ClickHouse"""
    try:
        with open(filepath) as f:
            content = f.read()
    except FileNotFoundError:
        print(f"WARNING: {filepath} not found, skipping SQL fallback")
        return {}

    tables = {}
    pattern = r"CREATE TABLE public\.\"?(\w+)\"?\s*\((.*?)\);"
    for match in re.finditer(pattern, content, re.DOTALL):
        table_name = match.group(1)
        if table_name in skip_tables:
            continue  # already loaded from ClickHouse

        columns_block = match.group(2)
        columns = []
        for line in columns_block.strip().split("\n"):
            line = line.strip().rstrip(",")
            if not line:
                continue
            if line.upper().startswith(("CONSTRAINT", "PRIMARY KEY", "UNIQUE", "CHECK", "FOREIGN KEY")):
                continue
            col_match = re.match(r'^"?(\w+)"?\s+(.+)$', line)
            if not col_match:
                continue
            col_name = col_match.group(1)
            col_type_raw = col_match.group(2)
            col_type_clean = re.split(r"\s+(NOT NULL|DEFAULT|REFERENCES|CHECK|GENERATED)", col_type_raw, flags=re.IGNORECASE)[0].strip()
            columns.append({"name": col_name, "type": pg_to_ch_type(col_type_clean)})

        if columns:
            tables[table_name] = columns

    print(f"Loaded {len(tables)} additional tables from {filepath}")
    return tables

# ── Step 3: Build final schemas.json ─────────────────────────────────────────
def build_schema_text(table: str, columns: list, description: str) -> str:
    lines = [f"Table: {CH_DATABASE}.{table}"]
    if description:
        lines.append(f"Description: {description}")
    lines.append("Columns:")
    for col in columns:
        lines.append(f"  - {col['name']} ({col['type']})")
    return "\n".join(lines)

if __name__ == "__main__":
    # 1. Get real schemas from ClickHouse
    ch_schemas = fetch_from_clickhouse()

    # 2. Get remaining tables from schema.sql
    sql_schemas = fetch_from_sql(SCHEMA_FILE, skip_tables=set(ch_schemas.keys()))

    # 3. Merge — ClickHouse takes priority
    all_tables = {**sql_schemas, **ch_schemas}

    # 4. Build final output
    output = {}
    for table, columns in all_tables.items():
        description = TABLE_CONTEXT.get(table, "")
        output[table] = {
            "description": description,
            "columns": columns,
            "schema_text": build_schema_text(table, columns, description),
            "source": "clickhouse" if table in ch_schemas else "schema.sql"
        }

    with open("schemas.json", "w") as f:
        json.dump(output, f, indent=2)

    ch_count  = sum(1 for v in output.values() if v["source"] == "clickhouse")
    sql_count = sum(1 for v in output.values() if v["source"] == "schema.sql")
    print(f"\nDone! schemas.json written:")
    print(f"  {ch_count} tables from ClickHouse (exact types)")
    print(f"  {sql_count} tables from schema.sql (approximate types)")
    print(f"  {len(output)} total tables")