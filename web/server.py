"""
FastAPI Server for Urban Traffic Intelligence Web App.
Provides RESTful APIs for cities, live incidents, KPIs, and status.
Includes Google Maps-like traffic severity color tagging and Auto-refresh support.
"""

from collections import defaultdict, deque
import logging
import os
import threading
import time
from typing import Dict, Optional
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from pathlib import Path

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
    get_incident_lifecycle_summary,
    get_weather_traffic_correlation,
    get_city_weather,
    get_city_ml_forecast,
    get_forecast_backtest_summary,
    get_corridor_forecast,
)
from web.on_demand import ensure_city_fresh, ensure_weather_fresh

logger = logging.getLogger("TrafficAPI")

BASE_DIR = Path(__file__).resolve().parent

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


_rate_lock = threading.Lock()
_rate_buckets: Dict[str, deque] = defaultdict(deque)
_LOCAL_EXEMPT_HOSTS = {"", "127.0.0.1", "::1", "localhost", "testclient"}


def _get_rate_limit_per_min() -> int:
    raw = os.getenv("API_RATE_LIMIT_PER_MIN", "60").strip()
    try:
        return int(raw)
    except ValueError:
        return 60


def _get_client_ip(request: Optional[Request]) -> str:
    if request is None:
        return ""
    forwarded = request.headers.get("x-forwarded-for", "").strip()
    if forwarded:
        return forwarded.split(",")[0].strip()
    return str(request.client.host if request.client else "").strip()


def _enforce_rate_limit(request: Optional[Request]) -> None:
    limit = _get_rate_limit_per_min()
    if limit <= 0:
        return
    client_ip = _get_client_ip(request)
    if client_ip in _LOCAL_EXEMPT_HOSTS:
        return

    now = time.monotonic()
    cutoff = now - 60.0
    with _rate_lock:
        bucket = _rate_buckets[client_ip]
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= limit:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded. Please try again later.",
            )
        bucket.append(now)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """Attach baseline browser security headers and CSP to all HTTP responses."""
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://api.map4d.vn https://*.map4d.vn; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com https://api.map4d.vn https://*.map4d.vn; "
        "img-src 'self' data: blob: https://api.map4d.vn https://*.map4d.vn https://*.fptcloud.com; "
        "font-src 'self' data: https://fonts.gstatic.com https://api.map4d.vn https://*.map4d.vn; "
        "connect-src 'self' https://api.map4d.vn https://*.map4d.vn https://*.fptcloud.com https://cdn.jsdelivr.net; "
        "worker-src 'self' blob:; "
        "object-src 'none'; "
        "base-uri 'self'; "
        "frame-ancestors 'self'",
    )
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
CITY_ID_DESC = "City identifier across 63 Vietnam provinces or 'ALL' nationwide (e.g., HAN, SGN, DAD, HPH, ALL)"


@app.get("/api/dashboard")
def api_get_dashboard(
    request: Request,
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description=CITY_ID_DESC,
    )
):
    """Retrieve live KPIs, incidents, map-wide incidents, and type distribution in one request."""
    _enforce_rate_limit(request)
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
        description=CITY_ID_DESC,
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
        description=CITY_ID_DESC,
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
        description=CITY_ID_DESC,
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
        description=CITY_ID_DESC,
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
        lifecycle = get_incident_lifecycle_summary(city_id, hours=hours)
        weather_correlation = get_weather_traffic_correlation(city_id, hours=max(hours, 168))
        return {
            "status": "success",
            "city_id": city_id,
            "hours": hours,
            "data": {
                "hourly": hourly,
                "city_comparison": city_comparison,
                "severity_breakdown": severity_breakdown,
                "top_roads": top_roads,
                "lifecycle": lifecycle,
                "weather_correlation": weather_correlation,
            },
        }
    except Exception:
        logger.exception("Failed to fetch trends for city_id=%s hours=%s", city_id, hours)
        raise HTTPException(status_code=500, detail="Internal server error")


@app.get("/api/weather-forecast")
def api_get_weather_forecast(
    request: Request,
    city_id: str = Query(
        "HAN",
        min_length=2,
        max_length=16,
        pattern=CITY_ID_PATTERN,
        description=CITY_ID_DESC,
    ),
):
    """Retrieve latest OpenWeatherMap observation and +1h..+3h ML congestion forecast."""
    _enforce_rate_limit(request)
    city_id = city_id.upper()
    try:
        ensure_weather_fresh(city_id)
        weather = get_city_weather(city_id)
        forecast = get_city_ml_forecast(city_id)
        backtest = get_forecast_backtest_summary(city_id)
        corridor_forecasts = get_corridor_forecast(city_id, (forecast or {}).get("points") or [], weather)
        return {
            "status": "success",
            "city_id": city_id,
            "data": {
                "weather": weather,
                "forecast": forecast,
                "backtest": backtest,
                "corridor_forecasts": corridor_forecasts,
            },
        }
    except Exception:
        logger.exception("Failed to fetch weather/forecast for city_id=%s", city_id)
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

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("web.server:app", host="0.0.0.0", port=8000, reload=True)

