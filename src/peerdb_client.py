"""
Wraps the PeerDB REST API — creates peers and CDC mirrors.
"""

import requests
import json
from typing import Optional
from src.config import settings
from src.logger import get_logger

logger = get_logger(__name__)


class PeerDBClient:

    def __init__(self):
        self.base = settings.PEERDB_API_URL.rstrip("/")
        self.headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if settings.PEERDB_API_KEY:
            self.headers["Authorization"] = f"Bearer {settings.PEERDB_API_KEY}"

    def ping(self) -> bool:
        try:
            r = requests.get(f"{self.base}/v1/peers/list", headers=self.headers, timeout=5)
            return r.status_code < 500
        except Exception:
            return False

    def list_peers(self) -> list:
        r = requests.get(f"{self.base}/v1/peers/list", headers=self.headers, timeout=10)
        r.raise_for_status()
        return r.json().get("items", [])

    def peer_exists(self, peer_name: str) -> bool:
        peers = self.list_peers()
        return any(p.get("name") == peer_name for p in peers)

    def create_postgres_peer(self, peer_name: Optional[str] = None) -> dict:
        name = peer_name or settings.PG_PEER_NAME
        if self.peer_exists(name):
            logger.info(f"  ✓ PostgreSQL peer '{name}' already exists")
            return {"status": "exists"}

        payload = {
            "peer": {
                "name": name,
                "type": "POSTGRES",
                "postgres_config": {
                    "host":     settings.PG_HOST,
                    "port":     settings.PG_PORT,
                    "database": settings.PG_DB,
                    "user":     settings.PG_USER,
                    "password": settings.PG_PASSWORD,
                    "transaction_snapshot": "",
                }
            }
        }
        logger.info(f"Creating PostgreSQL peer '{name}'...")
        r = requests.post(f"{self.base}/v1/peers/create", headers=self.headers, json=payload, timeout=30)
        _raise_for_peerdb(r)
        logger.info(f"  ✓ PostgreSQL peer '{name}' created")
        return r.json()

    def create_clickhouse_peer(self, peer_name: Optional[str] = None) -> dict:
        name = peer_name or settings.CH_PEER_NAME
        if self.peer_exists(name):
            logger.info(f"  ✓ ClickHouse peer '{name}' already exists")
            return {"status": "exists"}

        ch_host = settings.CH_HOST
        if ch_host in ("localhost", "127.0.0.1"):
            ch_host = "host.docker.internal"
            logger.info(f"  ℹ ClickHouse host remapped to '{ch_host}' for Docker access")

        payload = {
            "peer": {
                "name": name,
                "type": "CLICKHOUSE",
                "clickhouse_config": {
                    "host":     ch_host,
                    "port":     settings.CH_NATIVE_PORT,
                    "database": settings.CH_DB,
                    "user":     settings.CH_USER,
                    "password": settings.CH_PASSWORD,
                    "s3_path":  "",
                }
            }
        }
        logger.info(f"Creating ClickHouse peer '{name}'...")
        r = requests.post(f"{self.base}/v1/peers/create", headers=self.headers, json=payload, timeout=30)
        _raise_for_peerdb(r)
        logger.info(f"  ✓ ClickHouse peer '{name}' created")
        return r.json()

    def list_mirrors(self) -> list:
        r = requests.get(f"{self.base}/v1/mirrors/list", headers=self.headers, timeout=10)
        r.raise_for_status()
        return r.json().get("mirrors", [])

    def mirror_exists(self, mirror_name: str) -> bool:
        return any(m["name"] == mirror_name for m in self.list_mirrors())

    def create_cdc_mirror(
        self,
        mirror_name: str,
        table_name: str,
        pg_schema: str = "public",
        initial_snapshot: bool = True,
    ) -> dict:
        if self.mirror_exists(mirror_name):
            logger.info(f"  ✓ Mirror '{mirror_name}' already exists")
            return {"status": "exists"}

        payload = {
            "connection_configs": {
                "flow_job_name":         mirror_name,
                "source":                {"name": settings.PG_PEER_NAME},
                "destination":           {"name": settings.CH_PEER_NAME},
                "initial_snapshot_only": False,
                "do_initial_snapshot":   initial_snapshot,
                "table_mappings": [
                    {
                        "source_table_identifier":      f"{pg_schema}.{table_name}",
                        "destination_table_identifier": table_name,
                    }
                ],
                "max_batch_size":            100000,
                "idle_timeout_seconds":      10,
                "publication_name":          f"peerdb_pub_{table_name}",
                "replication_slot_name":     f"peerdb_slot_{mirror_name}",
                "soft_delete":               True,
                "sync_soft_delete_col_name": "_peerdb_is_deleted",
                "version_col_name":          "_peerdb_version",
                "synced_at_col_name":        "_peerdb_synced_at",
            }
        }

        logger.info(f"Creating CDC mirror '{mirror_name}' ({pg_schema}.{table_name} → ClickHouse)...")
        r = requests.post(f"{self.base}/api/v1/flows/cdc", headers=self.headers, json=payload, timeout=60)
        _raise_for_peerdb(r)
        logger.info(f"  ✓ Mirror '{mirror_name}' created — initial_snapshot={initial_snapshot}")
        return r.json()
    
    
    
    def create_snapshot_mirror(
        self,
        mirror_name: str,
        table_name: str,
        pg_schema: str = "public",
    ) -> dict:
        """
        Create a snapshot-only mirror (no CDC, no WAL required).
        Does a one-time full copy of the table into ClickHouse.
        """
        if self.mirror_exists(mirror_name):
            logger.info(f"  ✓ Mirror '{mirror_name}' already exists")
            return {"status": "exists"}

        payload = {
            "connection_configs": {
                "flow_job_name":         mirror_name,
                "source":                {"name": settings.PG_PEER_NAME},
                "destination":           {"name": settings.CH_PEER_NAME},
                "initial_snapshot_only": True,       # ← key flag
                "do_initial_snapshot":   True,
                "table_mappings": [
                    {
                        "source_table_identifier":      f"{pg_schema}.{table_name}",
                        "destination_table_identifier": table_name,
                    }
                ],
                "max_batch_size":            100000,
                "snapshot_num_rows_per_partition": 100000,
                "soft_delete":               False,
                "synced_at_col_name":        "_peerdb_synced_at",
                "version_col_name":          "_peerdb_version",
            }
        }

        logger.info(f"Creating SNAPSHOT mirror '{mirror_name}' ({pg_schema}.{table_name} → ClickHouse)...")
        r = requests.post(
            f"{self.base}/api/v1/flows/cdc",
            headers=self.headers,
            json=payload,
            timeout=60,
        )
        _raise_for_peerdb(r)
        logger.info(f"  ✓ Snapshot mirror '{mirror_name}' created — copying all rows now")
        return r.json()
    
    

    def get_mirror_status(self, mirror_name: str) -> dict:
        r = requests.get(f"{self.base}/api/v1/flows/{mirror_name}/status", headers=self.headers, timeout=10)
        if r.status_code == 404:
            return {"status": "not_found"}
        r.raise_for_status()
        return r.json()


def _raise_for_peerdb(resp: requests.Response):
    if resp.status_code >= 400:
        try:
            body = resp.json()
            msg = body.get("message") or body.get("error") or json.dumps(body)
        except Exception:
            msg = resp.text
        raise RuntimeError(f"PeerDB API error [{resp.status_code}]: {msg}")