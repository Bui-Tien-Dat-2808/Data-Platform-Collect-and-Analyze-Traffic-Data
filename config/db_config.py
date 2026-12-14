"""Unified PostgreSQL connection helper supporting DATABASE_URL and POSTGRES_* env vars."""

import os
from pathlib import Path
from typing import Any, Dict
from urllib.parse import parse_qs, urlparse

import psycopg2
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def get_postgres_connect_kwargs() -> Dict[str, Any]:
    """Build psycopg2.connect keyword arguments from DATABASE_URL or POSTGRES_* vars."""
    database_url = (os.getenv("DATABASE_URL") or "").strip()
    sslmode = (os.getenv("POSTGRES_SSLMODE") or "").strip()

    if database_url:
        kwargs: Dict[str, Any] = {
            "dsn": database_url,
            "connect_timeout": 10,
        }
        query_params = parse_qs(urlparse(database_url).query)
        if "sslmode" not in query_params and sslmode:
            kwargs["sslmode"] = sslmode
        return kwargs

    return {
        "host": (os.getenv("POSTGRES_HOST") or "localhost").strip(),
        "port": int((os.getenv("POSTGRES_PORT") or "5433").strip()),
        "dbname": (os.getenv("POSTGRES_DB") or "traffic_dw").strip(),
        "user": (os.getenv("POSTGRES_USER") or "postgres").strip(),
        "password": os.getenv("POSTGRES_PASSWORD") or "",
        "sslmode": sslmode or "prefer",
        "connect_timeout": 10,
    }


def connect_postgres():
    """Open a psycopg2 connection using the resolved PostgreSQL configuration."""
    return psycopg2.connect(**get_postgres_connect_kwargs())
