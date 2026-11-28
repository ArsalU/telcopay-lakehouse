"""
TelcoPay Lakehouse - Ledger Configuration & Database Engine Factory
Enforces Guardrail G-03 (Environment-resolved hostnames/ports with local defaults)
and Driver Standardization (psycopg2-binary + SQLAlchemy 2.0).
"""

from __future__ import annotations

import os
from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker


def _require_or_local_default(var_name: str, local_default: str) -> str:
    """Return env var value, falling back to local default strictly when TELCOPAY_ENV == 'local'."""
    val = os.getenv(var_name)
    if val:
        return val
    if os.getenv("TELCOPAY_ENV", "local") == "local":
        return local_default
    raise RuntimeError(f"Missing required secret {var_name} when TELCOPAY_ENV != 'local'")


DEFAULT_LEDGER_DB_URL = "postgresql+psycopg2://oltp_admin:oltp_secret@127.0.0.1:5434/telcopay_oltp"
DEFAULT_TEST_LEDGER_DB_URL = "postgresql+psycopg2://oltp_admin:oltp_secret@127.0.0.1:5436/telcopay_ledger_test"

GENESIS_PREV_HASH = "GENESIS_0000000000000000000000000000000000000000000000000000000000000000"

# Deterministic 32-byte Ed25519 seed for local/CI reproducibility when ED25519_PRIVATE_KEY_HEX is not set
DEFAULT_ED25519_SEED_HEX = "9f4b2c8e1a7d3f6b5c0e9a2d4f8b1c3e5a7d9f2b4c6e8a0d1f3b5c7e9a1b3c5d"
DEFAULT_ED25519_SEED_HEX_GENERATOR = "8e3a1b5c7d9f0e2a4b6c8d0e1f3a5b7c9d1e3f5a7b9c1d3e5f7a9b1c3d5e7f9a"


def get_ledger_db_url(use_test_db: bool = False) -> str:
    """Resolves the SQLAlchemy PostgreSQL connection URL from environment variables."""
    if use_test_db:
        url = os.getenv("TEST_LEDGER_DB_URL") or os.getenv("LEDGER_TEST_DSN")
        if not url:
            if os.getenv("TELCOPAY_ENV", "local") != "local":
                raise RuntimeError("TEST_LEDGER_DB_URL must be set when TELCOPAY_ENV != 'local'")
            url = DEFAULT_TEST_LEDGER_DB_URL
    else:
        url = os.getenv("LEDGER_DB_URL") or os.getenv("DATABASE_URL")
        if not url:
            pg_host = os.getenv("POSTGRES_HOST", "127.0.0.1")
            pg_port = os.getenv("POSTGRES_PORT", "5434")
            pg_user = os.getenv("POSTGRES_USER", "oltp_admin")
            pg_pass = _require_or_local_default("POSTGRES_PASSWORD", "oltp_secret")
            pg_db = os.getenv("POSTGRES_DB", "telcopay_oltp")
            url = f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"

    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return url


@lru_cache(maxsize=8)
def get_engine(db_url: str | None = None, use_test_db: bool = False) -> Engine:
    """Creates or returns a cached SQLAlchemy 2.0 Engine."""
    resolved_url = db_url or get_ledger_db_url(use_test_db=use_test_db)
    if resolved_url.startswith("postgresql://"):
        resolved_url = resolved_url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return create_engine(resolved_url, pool_pre_ping=True, future=True)


def get_session_factory(db_url: str | None = None, use_test_db: bool = False) -> sessionmaker:
    """Returns a SQLAlchemy 2.0 sessionmaker bound to the target ledger engine."""
    engine = get_engine(db_url=db_url, use_test_db=use_test_db)
    return sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
