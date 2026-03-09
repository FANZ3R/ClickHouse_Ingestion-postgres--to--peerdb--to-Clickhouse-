"""
sync_all_tables.py
------------------
Reads schema.sql, creates all 269 tables in ClickHouse,
then creates PeerDB mirrors for each table automatically.

Usage:
    pip install requests
    python sync_all_tables.py --schema schema.sql --dry-run   # preview only
    python sync_all_tables.py --schema schema.sql             # run for real
"""
import re, json, time, argparse, requests

# ── Config ────────────────────────────────────────────────────────────────────
CH_URL      = "http://localhost:8123"
CH_USER     = "default"
CH_PASS     = "admin123"
PEERDB_URL  = "http://localhost:8113"
PG_PEER     = "postgres_source"
CH_PEER     = "clickhouse_dest"

# ── Type Map ──────────────────────────────────────────────────────────────────
def pg_to_ch(pg_type: str, nullable: bool) -> str:
    pg = pg_type.lower().strip()
    if "character varying" in pg or "varchar" in pg:
        ch = "String"
    elif "numeric" in pg or "decimal" in pg:
        ch = "Float64"
    elif "timestamp" in pg:
        ch = "DateTime64(6, 'UTC')"
    elif "time " in pg or pg == "time":
        ch = "String"
    elif "interval" in pg:
        ch = "String"
    else:
        mapping = {
            "bigint": "Int64", "bigserial": "Int64",
            "integer": "Int32", "int": "Int32", "serial": "Int32",
            "smallint": "Int16", "smallserial": "Int16",
            "boolean": "Bool",
            "text": "String",
            "real": "Float32", "double precision": "Float64",
            "date": "Date",
            "uuid": "String",
            "jsonb": "String", "json": "String",
            "inet": "String", "cidr": "String",
            "bytea": "String",
        }
        ch = mapping.get(pg, "String")
    return f"Nullable({ch})" if nullable else ch

# ── Parse schema.sql ──────────────────────────────────────────────────────────
def parse_schema(path):
    schema = open(path).read()
    pattern = re.compile(
        r'CREATE TABLE public\."?(\w+)"?\s*\((.*?)\);',
        re.DOTALL
    )
    tables = {}
    for m in pattern.finditer(schema):
        name = m.group(1)
        body = m.group(2)
        columns = []
        for line in body.splitlines():
            line = line.strip().rstrip(",")
            if not line or line.upper().startswith("CONSTRAINT"):
                continue
            parts = line.split()
            if len(parts) < 2:
                continue
            col_name = parts[0].strip('"')
            rest = " ".join(parts[1:])
            not_null = "NOT NULL" in rest.upper()
            type_part = re.split(
                r'\s+NOT NULL|\s+DEFAULT|\s+REFERENCES|\s+CHECK|\s+UNIQUE|\s+PRIMARY',
                rest, flags=re.IGNORECASE
            )[0].strip()
            columns.append({
                "name": col_name,
                "pg_type": type_part,
                "nullable": not not_null
            })
        if columns:
            tables[name] = columns
    return tables

# ── Build ClickHouse DDL ──────────────────────────────────────────────────────
def build_ch_ddl(table_name, columns):
    col_names = [c["name"] for c in columns]
    pk = "id" if "id" in col_names else columns[0]["name"]
    col_defs = [f"    `{c['name']}` {pg_to_ch(c['pg_type'], c['nullable'])}" for c in columns]
    cols_sql = ",\n".join(col_defs)
    return f"CREATE TABLE IF NOT EXISTS default.`{table_name}` (\n{cols_sql}\n) ENGINE = ReplacingMergeTree() ORDER BY (`{pk}`);"

# ── ClickHouse execute ────────────────────────────────────────────────────────
def ch_execute(sql):
    r = requests.post(CH_URL, data=sql, auth=(CH_USER, CH_PASS))
    return r.status_code == 200, r.text.strip()

# ── Create PeerDB QRep Mirror ─────────────────────────────────────────────────
def create_qrep_mirror(table_name, watermark_col, mirror_name):
    payload = {
        "qrepConfig": {
            "flowJobName": mirror_name,
            "sourceName": PG_PEER,
            "destinationName": CH_PEER,
            "destinationTableIdentifier": table_name,
            "query": f'SELECT * FROM public."{table_name}" WHERE {watermark_col} BETWEEN {{{{.start}}}} AND {{{{.end}}}}',
            "watermarkTable": f'public."{table_name}"',
            "watermarkColumn": watermark_col,
            "initialCopyOnly": True,
            "maxParallelWorkers": 2,
            "numRowsPerPartition": 100000,
            "numPartitionsOverride": 0,
            "writeMode": {"writeType": 0},
            "softDeleteColName": "_PEERDB_IS_DELETED",
            "syncedAtColName": "_PEERDB_SYNCED_AT",
            "columns": [],
            "exclude": [],
            "env": {},
            "dstTableFullResync": False,
            "setupWatermarkTableOnDestination": False,
            "version": 0,
            "waitBetweenBatchesSeconds": 30,
        }
    }
    r = requests.post(f"{PEERDB_URL}/v1/flows/qrep/create", json=payload)
    return r.status_code, r.text

# ── Create PeerDB XMin Mirror ─────────────────────────────────────────────────
def create_xmin_mirror(table_name, mirror_name):
    payload = {
        "qrepConfig": {
            "flowJobName": mirror_name,
            "sourceName": PG_PEER,
            "destinationName": CH_PEER,
            "destinationTableIdentifier": table_name,
            "query": f'SELECT * FROM public."{table_name}" WHERE xmin::text::bigint BETWEEN {{{{.start}}}} AND {{{{.end}}}}',
            "watermarkTable": f'public."{table_name}"',
            "watermarkColumn": "xmin",
            "initialCopyOnly": True,
            "maxParallelWorkers": 2,
            "numRowsPerPartition": 100000,
            "numPartitionsOverride": 0,
            "writeMode": {"writeType": 0},
            "softDeleteColName": "_PEERDB_IS_DELETED",
            "syncedAtColName": "_PEERDB_SYNCED_AT",
            "columns": [],
            "exclude": [],
            "env": {},
            "dstTableFullResync": False,
            "setupWatermarkTableOnDestination": False,
            "version": 0,
            "waitBetweenBatchesSeconds": 30,
        }
    }
    r = requests.post(f"{PEERDB_URL}/v1/flows/qrep/create", json=payload)
    return r.status_code, r.text

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", default="schema.sql", help="Path to schema.sql")
    parser.add_argument("--dry-run", action="store_true", help="Preview DDL without executing")
    parser.add_argument("--ch-only", action="store_true", help="Only create CH tables, skip mirrors")
    parser.add_argument("--start-from", default="", help="Start from this table name (resume)")
    args = parser.parse_args()

    print(f"Parsing {args.schema}...")
    tables = parse_schema(args.schema)
    print(f"Found {len(tables)} tables\n")

    results = {"ch_success": [], "ch_failed": [], "mirror_success": [], "mirror_failed": [], "skipped": []}
    started = not args.start_from

    for i, (tname, cols) in enumerate(tables.items(), 1):
        if not started:
            if tname == args.start_from:
                started = True
            else:
                results["skipped"].append(tname)
                continue

        col_names = [c["name"] for c in cols]
        watermark = ("updated_date" if "updated_date" in col_names
                     else "updated_at" if "updated_at" in col_names
                     else "created_date" if "created_date" in col_names
                     else "created_at" if "created_at" in col_names
                     else None)
        mode = "qrep" if watermark else "skip"
        mirror_name = f"sync_{re.sub(r'[^a-z0-9]', '_', tname.lower())[:45]}"

        print(f"[{i}/{len(tables)}] {tname}  [{mode}:{watermark or 'no-watermark'}]")

        ddl = build_ch_ddl(tname, cols)
        if args.dry_run:
            print(ddl)
            print()
            continue

        # Create ClickHouse table
        ok, err = ch_execute(ddl)
        if ok:
            results["ch_success"].append(tname)
        else:
            results["ch_failed"].append({"table": tname, "error": err[:120]})
            print(f"  ✗ CH error: {err[:100]}")
            continue

        if args.ch_only:
            continue

        # Create PeerDB mirror
        if mode == "skip":
            results["mirror_failed"].append({"table": tname, "error": "no watermark column"})
            print(f"  ⚠ Skipped - no watermark column")
            continue
        status, resp = create_qrep_mirror(tname, watermark, mirror_name)

        if status in (200, 201):
            results["mirror_success"].append(tname)
            print(f"  ✓ Mirror created")
        else:
            results["mirror_failed"].append({"table": tname, "status": status, "error": resp[:120]})
            print(f"  ✗ Mirror failed ({status}): {resp[:100]}")

        # Small delay to avoid overwhelming PeerDB
        time.sleep(0.3)

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n" + "="*55)
    print(f"  ClickHouse tables created : {len(results['ch_success'])}")
    print(f"  ClickHouse tables failed  : {len(results['ch_failed'])}")
    print(f"  Mirrors created           : {len(results['mirror_success'])}")
    print(f"  Mirrors failed            : {len(results['mirror_failed'])}")
    print(f"  Skipped (resume)          : {len(results['skipped'])}")
    print("="*55)

    with open("sync_results.json", "w") as f:
        json.dump(results, f, indent=2)
    print("\nDetailed results → sync_results.json")

if __name__ == "__main__":
    main()