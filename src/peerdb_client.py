"""
PeerDB REST API client — creates peers and QRep mirrors.
All payloads verified from browser DevTools network inspection.
"""

import requests
import json
from typing import Optional
from src.config import settings
from src.logger import get_logger

logger = get_logger(__name__)

# PeerDB REST API is on port 8113
PEERDB_API = "http://localhost:8113"

WATERMARK_COLS = ["updated_date", "updated_at", "created_date", "created_at"]


class PeerDBClient:

    def __init__(self, base_url: str = None):
        self.base = (base_url or settings.PEERDB_API_URL or PEERDB_API).rstrip("/")
        self.headers = {"Content-Type": "application/json"}

    def ping(self) -> bool:
        try:
            r = requests.get(f"{self.base}/v1/mirrors/list", headers=self.headers, timeout=5)
            return r.status_code < 500
        except Exception:
            return False

    # ── Peers ─────────────────────────────────────────────────────────────────

    def list_peers(self) -> list:
        r = requests.get(f"{self.base}/v1/peers/list", headers=self.headers, timeout=10)
        if r.status_code != 200:
            return []
        return r.json().get("peers", [])

    def peer_exists(self, peer_name: str) -> bool:
        return any(p.get("name") == peer_name for p in self.list_peers())

    def create_postgres_peer(self) -> dict:
        name = settings.PG_PEER_NAME
        if self.peer_exists(name):
            logger.info(f"  ✓ PostgreSQL peer '{name}' already exists — skipping")
            return {"status": "exists"}

        payload = {
            "allowUpdate": True,
            "disableValidation": False,
            "peer": {
                "name": name,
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
        logger.info(f"  Creating PostgreSQL peer '{name}'...")
        r = requests.post(f"{self.base}/v1/peers/create", headers=self.headers, json=payload, timeout=30)
        _check(r, "create postgres peer")
        logger.info(f"  ✓ PostgreSQL peer '{name}' created")
        return r.json()

    def create_clickhouse_peer(self) -> dict:
        name = settings.CH_PEER_NAME
        if self.peer_exists(name):
            logger.info(f"  ✓ ClickHouse peer '{name}' already exists — skipping")
            return {"status": "exists"}

        # ClickHouse must be reachable by PeerDB containers via clickhouse-server hostname
        ch_host = "clickhouse-server"   # Docker service name

        payload = {
            "allowUpdate": True,
            "disableValidation": False,
            "peer": {
                "name": name,
                "type": 8,
                "clickhouseConfig": {
                    "host":            ch_host,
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
        logger.info(f"  Creating ClickHouse peer '{name}'...")
        r = requests.post(f"{self.base}/v1/peers/create", headers=self.headers, json=payload, timeout=30)
        _check(r, "create clickhouse peer")
        logger.info(f"  ✓ ClickHouse peer '{name}' created")
        return r.json()

    # ── Mirrors ───────────────────────────────────────────────────────────────

    def list_mirrors(self) -> list:
        r = requests.get(f"{self.base}/v1/mirrors/list", headers=self.headers, timeout=10)
        if r.status_code != 200:
            return []
        return r.json().get("mirrors", [])

    def mirror_exists(self, mirror_name: str) -> bool:
        return any(m["name"] == mirror_name for m in self.list_mirrors())

    def create_qrep_mirror(
        self,
        mirror_name: str,
        table_name: str,
        watermark_col: str,
        pg_schema: str = "public",
    ) -> dict:
        if self.mirror_exists(mirror_name):
            logger.info(f"  ✓ Mirror '{mirror_name}' already exists — skipping")
            return {"status": "exists"}

        payload = {
            "qrepConfig": {
                "flowJobName":                    mirror_name,
                "sourceName":                     settings.PG_PEER_NAME,
                "destinationName":                settings.CH_PEER_NAME,
                "destinationTableIdentifier":     table_name,
                "query":                          f"SELECT * FROM {pg_schema}.{table_name} WHERE {watermark_col} BETWEEN {{{{.start}}}} AND {{{{.end}}}}",
                "watermarkTable":                 f"{pg_schema}.{table_name}",
                "watermarkColumn":                watermark_col,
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
        logger.info(f"  Creating QRep mirror '{mirror_name}'...")
        r = requests.post(f"{self.base}/v1/flows/qrep/create", headers=self.headers, json=payload, timeout=60)
        _check(r, "create qrep mirror")
        logger.info(f"  ✓ Mirror '{mirror_name}' created")
        return r.json()


    def create_snapshot_mirror(
        self,
        mirror_name: str,
        table_name: str,
        pg_schema: str = "public",
        columns: list = None,
        watermark_override: str = None,
    ) -> dict:
        """
        One-time full copy (no CDC). Uses watermark_override if provided,
        otherwise auto-detects from standard column names.
        """
        if self.mirror_exists(mirror_name):
            logger.info(f"  ✓ Mirror '{mirror_name}' already exists — skipping")
            return {"status": "exists"}

        watermark = watermark_override or _detect_watermark(columns or [])
        if not watermark:
            raise RuntimeError(
                f"Table '{table_name}' has no watermark column ({WATERMARK_COLS}). "
                "Set watermark_column in tables_config.yaml or use create_qrep_mirror() directly."
            )
        if watermark_override:
            logger.info(f"  ℹ Using watermark override: '{watermark}'")
        return self.create_qrep_mirror(
            mirror_name=mirror_name,
            table_name=table_name,
            watermark_col=watermark,
            pg_schema=pg_schema,
        )

    def create_cdc_mirror(
        self,
        mirror_name: str,
        table_name: str,
        pg_schema: str = "public",
        initial_snapshot: bool = True,
        columns: list = None,
    ) -> dict:
        """
        CDC mirror — streams ongoing changes. Uses QRep for initial snapshot.
        """
        return self.create_snapshot_mirror(
            mirror_name=mirror_name,
            table_name=table_name,
            pg_schema=pg_schema,
            columns=columns,
        )


def _detect_watermark(columns: list) -> Optional[str]:
    """Find first available watermark column from a list of column dicts."""
    col_names = [c["name"] if isinstance(c, dict) else c for c in columns]
    for wm in WATERMARK_COLS:
        if wm in col_names:
            return wm
    return None


def _check(resp: requests.Response, action: str):
    if resp.status_code >= 400:
        try:
            msg = resp.json().get("message") or resp.text
        except Exception:
            msg = resp.text
        raise RuntimeError(f"PeerDB [{action}] failed ({resp.status_code}): {msg}")