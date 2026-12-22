"""Central settings, read from environment variables.

Locally the values come from `.env`; in Airflow/Docker they come from the container
environment. Nothing secret is hard-coded here, and the code never prints credentials.
"""
import os
import re
from dataclasses import dataclass
from functools import lru_cache

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # python-dotenv is optional (containers pass real env vars)
    pass


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _optional(name: str, default: str) -> str:
    # `or` (not the getenv default) so an empty `NAME=` line in .env also falls back.
    return os.getenv(name) or default


def _sheet_ids(raw: str) -> tuple[str, ...]:
    """Accepts a comma-separated mix of sheet IDs and full URLs; returns the bare IDs."""
    ids = []
    for item in raw.split(","):
        item = item.strip()
        if item:
            match = re.search(r"/d/([\w-]+)", item)
            ids.append(match.group(1) if match else item)
    return tuple(ids)


@dataclass(frozen=True)
class Settings:
    aws_region: str
    raw_bucket: str
    source_bucket: str
    source_prefix: str
    supabase_ssm_param: str
    pg_schema: str
    s3_lookback_days: int = 2  # how many earlier source days to re-read for late-arriving data
    google_sheet_ids: tuple[str, ...] = ()

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            aws_region=_optional("AWS_REGION", "eu-central-1"),
            raw_bucket=_required("RAW_BUCKET"),
            source_bucket=_optional("S3_BUCKET", "cde-capstone-project"),
            source_prefix=_optional("S3_PREFIX", "cdebite/"),
            supabase_ssm_param=_optional("SSM_SUPABASE_PARAM", "/production/supabase/database/credentials"),
            pg_schema=_optional("PG_SCHEMA", "cde_capstone_project"),
            s3_lookback_days=int(_optional("S3_LOOKBACK_DAYS", "2")),
            google_sheet_ids=_sheet_ids(os.getenv("GOOGLE_SHEET_IDS", "")),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings.from_env()


@dataclass(frozen=True)
class SnowflakeSettings:
    """Connection settings for the Airflow/dbt service user (key-pair auth, no password)."""

    account: str  # <org>-<account>
    user: str
    private_key_path: str | None
    private_key_pem: str | None  # key text (Docker/Airflow); takes precedence over the path
    warehouse: str = "CDEBITE_WH"
    database: str = "CDEBITE"
    schema: str = "RAW"
    role: str = "CDEBITE_LOADER"

    @classmethod
    def from_env(cls) -> "SnowflakeSettings":
        path, pem = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH"), os.getenv("SNOWFLAKE_PRIVATE_KEY")
        if not (path or pem):
            raise RuntimeError("Set SNOWFLAKE_PRIVATE_KEY_PATH (file) or SNOWFLAKE_PRIVATE_KEY (key text)")
        return cls(
            account=_required("SNOWFLAKE_ACCOUNT"),
            user=_required("SNOWFLAKE_USER"),
            private_key_path=path or None,
            private_key_pem=pem or None,
            warehouse=_optional("SNOWFLAKE_WAREHOUSE", "CDEBITE_WH"),
            database=_optional("SNOWFLAKE_DATABASE", "CDEBITE"),
            schema=_optional("SNOWFLAKE_SCHEMA", "RAW"),
            role=_optional("SNOWFLAKE_ROLE", "CDEBITE_LOADER"),
        )


@lru_cache(maxsize=1)
def get_snowflake_settings() -> SnowflakeSettings:
    return SnowflakeSettings.from_env()