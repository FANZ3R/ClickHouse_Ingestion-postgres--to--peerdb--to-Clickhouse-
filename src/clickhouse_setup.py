"""
Creates ClickHouse databases and tables. Verifies connectivity.
"""

import requests
from src.config import settings
from src.logger import get_logger

logger = get_logger(__name__)


class ClickHouseClient:

    def __init__(self):
        self.base_url = f"http://{settings.CH_HOST}:{settings.CH_PORT}"
        self.auth = (settings.CH_USER, settings.CH_PASSWORD) if settings.CH_PASSWORD else None

    def execute(self, sql: str, database: str = None) -> str:
        params = {}
        if database:
            params["database"] = database
        resp = requests.post(self.base_url, data=sql, params=params, auth=self.auth, timeout=30)
        if resp.status_code != 200:
            raise RuntimeError(f"ClickHouse error [{resp.status_code}]: {resp.text.strip()}")
        return resp.text.strip()

    def ping(self) -> bool:
        try:
            resp = requests.get(f"{self.base_url}/ping", timeout=5, auth=self.auth)
            return resp.status_code == 200
        except Exception:
            return False

    def database_exists(self, db_name: str) -> bool:
        result = self.execute(f"SELECT count() FROM system.databases WHERE name = '{db_name}'")
        return result.strip() == "1"

    def table_exists(self, table_name: str, db_name: str) -> bool:
        result = self.execute(
            f"SELECT count() FROM system.tables WHERE database = '{db_name}' AND name = '{table_name}'"
        )
        return result.strip() == "1"

    def create_database(self, db_name: str):
        self.execute(f"CREATE DATABASE IF NOT EXISTS `{db_name}`")

    def create_table(self, ddl: str, database: str):
        self.execute(ddl, database=database)

    def describe_table(self, table_name: str, db_name: str) -> list:
        raw = self.execute(f"DESCRIBE TABLE `{db_name}`.`{table_name}` FORMAT TSVWithNames")
        lines = raw.strip().split("\n")
        if len(lines) < 2:
            return []
        headers = lines[0].split("\t")
        return [dict(zip(headers, line.split("\t"))) for line in lines[1:]]


def setup_clickhouse_table(table_config: dict, schema_info: dict) -> bool:
    ch = ClickHouseClient()
    db = table_config.get("ch_database", settings.CH_DB)
    table_name = schema_info["table_name"]

    logger.info("Checking ClickHouse connectivity...")
    if not ch.ping():
        logger.error(f"Cannot reach ClickHouse at {settings.CH_HOST}:{settings.CH_PORT}. Is Docker running?")
        return False
    logger.info("  ✓ ClickHouse is reachable")

    if not ch.database_exists(db):
        ch.create_database(db)
        logger.info(f"  ✓ Created database '{db}'")
    else:
        logger.info(f"  ✓ Database '{db}' already exists")

    if ch.table_exists(table_name, db):
        logger.info(f"  ✓ Table '{db}.{table_name}' already exists — skipping DDL")
    else:
        logger.info(f"  Creating table '{db}.{table_name}'...")
        try:
            ch.create_table(schema_info["ch_ddl"], database=db)
            logger.info("  ✓ Table created successfully")
        except RuntimeError as e:
            logger.error(f"  ✗ Failed to create table: {e}")
            return False

    cols = ch.describe_table(table_name, db)
    logger.info(f"  Table has {len(cols)} columns in ClickHouse")
    return True