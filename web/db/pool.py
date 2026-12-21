"""PostgreSQL connection pool, retry wrapper, health probe, and city catalog loader."""

import functools
import json
import logging
import os
import sys
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar
from urllib.parse import parse_qs, urlparse

import psycopg2
from dotenv import load_dotenv
from psycopg2 import pool

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CITIES_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = int(os.getenv("POSTGRES_PORT", "5433"))
DB_NAME = os.getenv("POSTGRES_DB", "traffic_dw")
DB_USER = os.getenv("POSTGRES_USER", "postgres")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "")
DB_SSLMODE = os.getenv("POSTGRES_SSLMODE", "prefer").strip() or "prefer"

logger = logging.getLogger("TrafficDB")

db_pool: Optional[pool.ThreadedConnectionPool] = None
_pool_lock = threading.Lock()
T = TypeVar("T")


def _resolve_facade(name: str, local_val: Any) -> Any:
    """Allow unit tests patching `web.database.<name>` to intercept `web.db.*` calls."""
    facade = sys.modules.get("web.database")
    if facade is not None and hasattr(facade, name):
        attr = getattr(facade, name)
        if attr is not local_val:
            return attr
    return local_val


def _get_pool_kwargs() -> Dict[str, Any]:
    """Build psycopg2 connection pool keyword arguments supporting DATABASE_URL and POSTGRES_*."""
    database_url = os.getenv("DATABASE_URL", DATABASE_URL).strip()
    sslmode_env = os.getenv("POSTGRES_SSLMODE", "").strip()
    keepalive_kwargs: Dict[str, Any] = {
        "connect_timeout": 10,
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 5,
    }

    if database_url:
        kwargs: Dict[str, Any] = {"dsn": database_url, **keepalive_kwargs}
        has_url_ssl = "sslmode" in parse_qs(urlparse(database_url).query)
        if sslmode_env:
            kwargs["sslmode"] = sslmode_env
        elif not has_url_ssl:
            kwargs["sslmode"] = DB_SSLMODE
        return kwargs

    return {
        "host": DB_HOST,
        "port": DB_PORT,
        "dbname": DB_NAME,
        "user": DB_USER,
        "password": DB_PASS,
        "sslmode": sslmode_env or DB_SSLMODE,
        **keepalive_kwargs,
    }


def _init_db_pool() -> Optional[pool.ThreadedConnectionPool]:
    """Initialize the PostgreSQL threaded connection pool if not already created."""
    global db_pool
    with _pool_lock:
        if db_pool is not None:
            return db_pool
        try:
            db_pool = pool.ThreadedConnectionPool(
                minconn=2,
                maxconn=10,
                **_get_pool_kwargs(),
            )
            logger.info("Database connection pool initialized successfully.")
        except Exception as e:
            logger.error("Failed to initialize database pool: %s", e)
            db_pool = None
        return db_pool


_init_db_pool()


def get_db_connection():
    """Acquire a pooled PostgreSQL connection, lazily initializing the pool if needed."""
    active_pool = _resolve_facade("db_pool", db_pool)
    if active_pool is None:
        active_pool = _init_db_pool()
    if active_pool is None:
        raise ConnectionError("Database connection pool is not available.")
    return active_pool.getconn()


def release_db_connection(conn, close: bool = False):
    """Return a connection to the pool, closing it if requested or already closed."""
    active_pool = _resolve_facade("db_pool", db_pool)
    if active_pool and conn:
        active_pool.putconn(conn, close=close or bool(getattr(conn, "closed", 0)))


def _safe_rollback_and_close(conn) -> None:
    """Safely rollback and discard a broken or errored pooled connection."""
    if conn is None:
        return
    try:
        conn.rollback()
    except Exception:
        pass
    try:
        rel_fn = _resolve_facade("release_db_connection", release_db_connection)
        rel_fn(conn, close=True)
    except Exception:
        pass


def _run_query(query_fn: Callable[[Any], T]) -> T:
    """Execute a query with pooled connection cleanup and 1x retry on stale connections."""
    get_conn_fn = _resolve_facade("get_db_connection", get_db_connection)
    rel_conn_fn = _resolve_facade("release_db_connection", release_db_connection)
    for attempt in range(2):
        conn = None
        try:
            conn = get_conn_fn()
            result = query_fn(conn)
            rel_conn_fn(conn, close=False)
            return result
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
                try:
                    rel_conn_fn(conn, close=True)
                except Exception:
                    pass
            if attempt == 0:
                logger.warning("Transient DB connection error, retrying once: %s", exc)
                continue
            raise
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
                try:
                    rel_conn_fn(conn, close=True)
                except Exception:
                    pass
            raise


def run_facade_query(query_fn: Callable[[Any], T]) -> T:
    """Dispatch query through `web.database._run_query` if patched by unit tests."""
    fn = _resolve_facade("_run_query", _run_query)
    return fn(query_fn)


def dispatch_query(local_run_query: Callable[[Any], T], query_fn: Callable[[Any], T]) -> T:
    """Support patching `_run_query` on either `web.database` or a `web.db.*` submodule."""
    if local_run_query is not _run_query:
        return local_run_query(query_fn)
    return run_facade_query(query_fn)


def check_db_health() -> bool:
    """Execute a lightweight SELECT 1 probe against PostgreSQL with 1x retry. Never raises."""
    def _probe(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return True

    try:
        return bool(run_facade_query(_probe))
    except Exception as e:
        logger.warning("Database health check failed: %s", e)
        return False


@functools.lru_cache(maxsize=1)
def load_raw_cities_config() -> Tuple[Dict[str, Any], ...]:
    """Load and cache raw province/city entries from config/cities_config.json."""
    cfg_path = _resolve_facade("CITIES_CONFIG_PATH", CITIES_CONFIG_PATH)
    if not cfg_path.exists():
        return ()
    try:
        with open(cfg_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        return tuple(entry for entry in raw if isinstance(entry, dict) and entry.get("city_id"))
    except Exception as exc:
        logger.warning("Failed to load cities config from %s: %s", cfg_path, exc)
        return ()


@functools.lru_cache(maxsize=1)
def _load_cities_catalog() -> List[Dict[str, Any]]:
    """Load normalized province catalog from cached config/cities_config.json entries."""
    raw_loader = _resolve_facade("load_raw_cities_config", load_raw_cities_config)
    catalog: List[Dict[str, Any]] = []
    for entry in raw_loader():
        cid = str(entry.get("city_id", "")).strip().upper()
        center = entry.get("center") or [21.0285, 105.8542]
        if not cid or len(center) < 2:
            continue
        catalog.append({
            "city_id": cid,
            "city_name": str(entry.get("city_name") or cid),
            "center_latitude": float(center[0]),
            "center_longitude": float(center[1]),
            "default_zoom": int(entry.get("zoom", 12)),
            "tier": int(entry.get("tier", 2)),
            "region": str(entry.get("region") or "Miền Bắc"),
        })
    return catalog
