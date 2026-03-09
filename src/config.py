import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

class Settings:
    PG_HOST:     str = os.getenv("PG_HOST", "localhost")
    PG_PORT:     int = int(os.getenv("PG_PORT", 5432))
    PG_DB:       str = os.getenv("PG_DB", "postgres")
    PG_USER:     str = os.getenv("PG_USER", "postgres")
    PG_PASSWORD: str = os.getenv("PG_PASSWORD", "")

    CH_HOST:         str = os.getenv("CH_HOST", "localhost")
    CH_PORT:         int = int(os.getenv("CH_PORT", 8123))
    CH_NATIVE_PORT:  int = int(os.getenv("CH_NATIVE_PORT", 9000))
    CH_DB:           str = os.getenv("CH_DB", "default")
    CH_USER:         str = os.getenv("CH_USER", "default")
    CH_PASSWORD:     str = os.getenv("CH_PASSWORD", "")

    PEERDB_API_URL:  str = os.getenv("PEERDB_API_URL", "http://localhost:8085")
    PEERDB_API_KEY:  str = os.getenv("PEERDB_API_KEY", "")

    PG_PEER_NAME:   str = os.getenv("PG_PEER_NAME", "postgres_source")
    CH_PEER_NAME:   str = os.getenv("CH_PEER_NAME", "clickhouse_dest")

    @property
    def pg_dsn(self) -> str:
        return (
            f"postgresql://{self.PG_USER}:{self.PG_PASSWORD}"
            f"@{self.PG_HOST}:{self.PG_PORT}/{self.PG_DB}"
        )

settings = Settings()