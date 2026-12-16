"""
FastAPI Server for Urban Traffic Intelligence Web App.
Provides RESTful APIs for cities, live incidents, KPIs, and status.
Includes Google Maps-like traffic severity color tagging and Auto-refresh support.
"""

import base64
from collections import OrderedDict
import logging
import math
import os
import threading
import time
from typing import Optional
from fastapi import FastAPI, HTTPException, Path as ApiPath, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse, Response
from pathlib import Path
import requests

from web.database import (
    check_db_health,
    get_monitored_cities,
    get_live_city_incidents,
    get_live_city_kpi,
    get_incident_type_distribution,
    get_city_hourly_trends,
    get_multi_city_comparison,
    get_severity_breakdown,
    get_top_congested_roads,
)
from web.on_demand import ensure_city_fresh

logger = logging.getLogger("TrafficAPI")

BASE_DIR = Path(__file__).resolve().parent

TRANSPARENT_1X1_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
)
TILE_CACHE_MAX_ENTRIES = 512
TILE_CACHE_TTL_SECONDS = 120.0
_tile_cache: "OrderedDict[tuple[int, int, int], tuple[float, bytes]]" = OrderedDict()
_tile_cache_lock = threading.Lock()


def _tile_to_bbox(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Convert Web Mercator slippy tile (z, x, y) to (min_lat, max_lat, min_lon, max_lon)."""
    n = 2.0 ** z
    min_lon = x / n * 360.0 - 180.0
    max_lon = (x + 1) / n * 360.0 - 180.0
    max_lat = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    min_lat = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return min_lat, max_lat, min_lon, max_lon


def _tile_intersects_vietnam(z: int, x: int, y: int) -> bool:
    """Return True if tile overlaps Vietnam broad bbox (7.0..24.5N, 101.5..118.0E)."""
    min_lat, max_lat, min_lon, max_lon = _tile_to_bbox(z, x, y)
    return not (max_lat < 7.0 or min_lat > 24.5 or max_lon < 101.5 or min_lon > 118.0)

app = FastAPI(
    title="Urban Traffic Intelligence API",
    description="Backend API serving real-time urban traffic congestion and road incident metrics across monitored Vietnamese cities.",
    version="1.0.0"
)

cors_allow_origins = [
    origin.strip()
    for origin in os.getenv("CORS_ALLOW_ORIGINS", "").split(",")
    if origin.strip()
]
if "*" in cors_allow_origins:
    raise ValueError("CORS_ALLOW_ORIGINS must contain explicit origins, not '*'.")

app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_allow_origins,
    allow_credentials=False,
    allow_methods=["GET", "HEAD", "OPTIONS"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1000)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """Attach baseline browser security headers to all HTTP responses."""
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    return response

# Mount static files (Frontend HTML/CSS/JS)
STATIC_DIR = BASE_DIR / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

@app.get("/")
def serve_index():
    """Serve Frontend Single Page Application."""
    index_file = BASE_DIR / "templates" / "index.html"
    if index_file.exists():
        return FileResponse(index_file)
    return {
        "message": "Urban Traffic Intelligence API is running.",
        "documentation": "/docs",
        "api_endpoints": {
            "cities": "/api/cities",
            "live_incidents": "/api/incidents?city_id=HAN",
            "kpi_metrics": "/api/kpi?city_id=HAN",
            "type_distribution": "/api/distribution?city_id=HAN"
        }
    }

@app.get("/api/cities")
def api_get_cities():
    """Retrieve list of monitored cities with geographical centers."""
    try:
        cities = get_monitored_cities()
        return {"status": "success", "data": cities}
    except Exception:
        logger.exception("Failed to fetch monitored cities")
        raise HTTPException(status_code=500, detail="Internal server error")

CITY_ID_PATTERN = r"^[A-Za-z0-9_-]+$"


@app.get("/api/dashboard")
def api_get_dashboard(
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description="City identifier (e.g., HAN, SGN, DAD, HPH, CTO)",
    )
):
    """Retrieve live KPIs, incidents, map-wide incidents, and type distribution in one request."""
    city_id = city_id.upper()
    try:
        ensure_city_fresh(city_id)
        kpi = get_live_city_kpi(city_id)
        incidents = get_live_city_incidents(city_id)
        map_incidents = incidents if city_id == "ALL" else get_live_city_incidents("ALL")
        distribution = get_incident_type_distribution(city_id)
        return {
            "status": "success",
            "city_id": city_id,
            "data": {
                "kpi": kpi,
                "incidents": incidents,
                "map_incidents": map_incidents,
                "distribution": distribution,
            },
        }
    except Exception:
        logger.exception("Failed to fetch dashboard data for city_id=%s", city_id)
        raise HTTPException(status_code=500, detail="Internal server error")


@app.get("/api/incidents")
def api_get_incidents(
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description="City identifier (e.g., HAN, SGN, DAD, HPH, CTO)",
    )
):
    """
    Retrieve live traffic congestion points and road incidents for the selected city.
    Includes Google Maps-like severity categorization (severe: red, moderate: yellow, light: green).
    """
    city_id = city_id.upper()
    try:
        ensure_city_fresh(city_id)
        incidents = get_live_city_incidents(city_id)
        return {
            "status": "success",
            "city_id": city_id,
            "count": len(incidents),
            "data": incidents
        }
    except Exception:
        logger.exception("Failed to fetch incidents for city_id=%s", city_id)
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/api/kpi")
def api_get_kpi(
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description="City identifier (e.g., HAN, SGN, DAD, HPH, CTO)",
    )
):
    """Retrieve live aggregated KPI metrics (total spots, queue length, delay)."""
    city_id = city_id.upper()
    try:
        ensure_city_fresh(city_id)
        kpi = get_live_city_kpi(city_id)
        return {
            "status": "success",
            "city_id": city_id,
            "data": kpi
        }
    except Exception:
        logger.exception("Failed to fetch KPI metrics for city_id=%s", city_id)
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/api/distribution")
def api_get_distribution(
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description="City identifier (e.g., HAN, SGN, DAD, HPH, CTO)",
    )
):
    """Retrieve distribution breakdown of incident categories for charting."""
    city_id = city_id.upper()
    try:
        ensure_city_fresh(city_id)
        distribution = get_incident_type_distribution(city_id)
        return {
            "status": "success",
            "city_id": city_id,
            "data": distribution
        }
    except Exception:
        logger.exception("Failed to fetch incident distribution for city_id=%s", city_id)
        raise HTTPException(status_code=500, detail="Internal server error")


@app.get("/api/trends")
def api_get_trends(
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description="City identifier (e.g., HAN, SGN, DAD, HPH, CTO)",
    ),
    hours: int = Query(24, ge=6, le=168, description="Lookback window in hours (6 to 168)"),
):
    """Retrieve 24h hourly trends, city comparison, severity breakdown, and top congested roads."""
    city_id = city_id.upper()
    try:
        hourly = get_city_hourly_trends(city_id, hours=hours)
        city_comparison = get_multi_city_comparison()
        severity_breakdown = get_severity_breakdown(city_id)
        top_roads = get_top_congested_roads(city_id, limit=5)
        return {
            "status": "success",
            "city_id": city_id,
            "hours": hours,
            "data": {
                "hourly": hourly,
                "city_comparison": city_comparison,
                "severity_breakdown": severity_breakdown,
                "top_roads": top_roads,
            },
        }
    except Exception:
        logger.exception("Failed to fetch trends for city_id=%s hours=%s", city_id, hours)
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/api/health")
def api_health():
    """Fast zero-DB liveness probe for Render/load balancers without waking Postgres."""
    return {"status": "healthy", "service": "traffic-web-backend"}


@app.get("/api/health/db")
def api_health_db():
    """Readiness probe verifying PostgreSQL connectivity."""
    if check_db_health():
        return {"status": "healthy", "service": "traffic-web-backend", "database": "connected"}
    return JSONResponse(
        status_code=503,
        content={"status": "unhealthy", "service": "traffic-web-backend", "database": "disconnected"},
    )

@app.get("/api/map-config")
def api_get_map_config():
    """Return public Map4D browser configuration. Restrict this key by domain in Map4D."""
    api_key = os.getenv("MAP4D_API_KEY", "").strip()
    return JSONResponse({
        "status": "success" if api_key else "missing",
        "api_key": api_key,
        "version": os.getenv("MAP4D_SDK_VERSION", "2.4").strip() or "2.4"
    })


@app.get("/api/traffic-tiles/{z}/{x}/{y}.png")
def api_get_traffic_tile(
    z: int = ApiPath(..., ge=5, le=18, description="Tile zoom level (5-18)"),
    x: int = ApiPath(..., ge=0, description="Tile X coordinate"),
    y: int = ApiPath(..., ge=0, description="Tile Y coordinate"),
):
    """Proxy TomTom Traffic Flow tiles for Vietnam with bounding-box guard and 120s LRU cache."""
    max_coord = 1 << z
    if x >= max_coord or y >= max_coord:
        raise HTTPException(status_code=400, detail="Tile coordinates out of range")

    if not _tile_intersects_vietnam(z, x, y):
        return Response(
            content=TRANSPARENT_1X1_PNG,
            media_type="image/png",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    cache_key = (z, x, y)
    now_mono = time.monotonic()
    with _tile_cache_lock:
        cached = _tile_cache.get(cache_key)
        if cached is not None:
            expires_at, payload = cached
            if now_mono < expires_at:
                _tile_cache.move_to_end(cache_key)
                return Response(
                    content=payload,
                    media_type="image/png",
                    headers={"Cache-Control": "public, max-age=120"},
                )
            _tile_cache.pop(cache_key, None)

    api_key = os.getenv("TOMTOM_API_KEY", "").strip()
    if not api_key:
        return Response(
            content=TRANSPARENT_1X1_PNG,
            media_type="image/png",
            headers={"Cache-Control": "public, max-age=30"},
        )

    tile_url = f"https://api.tomtom.com/maps/orbis/traffic/tile/flow/{z}/{x}/{y}.png"
    try:
        resp = requests.get(tile_url, params={"apiVersion": "1", "key": api_key}, timeout=8)
        if resp.status_code == 200 and resp.content:
            with _tile_cache_lock:
                _tile_cache[cache_key] = (time.monotonic() + TILE_CACHE_TTL_SECONDS, resp.content)
                _tile_cache.move_to_end(cache_key)
                while len(_tile_cache) > TILE_CACHE_MAX_ENTRIES:
                    _tile_cache.popitem(last=False)
            return Response(
                content=resp.content,
                media_type="image/png",
                headers={"Cache-Control": "public, max-age=120"},
            )
    except Exception as exc:
        logger.debug("Traffic tile proxy fallback for %s/%s/%s: %s", z, x, y, exc)

    return Response(
        content=TRANSPARENT_1X1_PNG,
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=30"},
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("web.server:app", host="0.0.0.0", port=8000, reload=True)

