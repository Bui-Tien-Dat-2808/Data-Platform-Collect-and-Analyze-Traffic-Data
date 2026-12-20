---
title: Urban Traffic Intelligence
sdk: docker
app_port: 8000
pinned: false
---

# Urban Traffic Intelligence Dashboard

FastAPI + Map4D web dashboard for real-time urban traffic monitoring across Vietnamese cities.

## Space Configuration

1. In Hugging Face Spaces, create a **Docker** Space and upload/sync this repository (with `web/Dockerfile` copied or referenced as the Space `Dockerfile`).
2. Configure the following **Space Secrets & Variables** under **Settings -> Variables and secrets**:
   - `DATABASE_URL`: Neon / Supabase PostgreSQL connection string (`postgresql://...?sslmode=require`)
   - `POSTGRES_SSLMODE`: `require`
   - `MAP4D_API_KEY`: Public Map4D browser key (restrict allowed domains in Map4D Console to `*.hf.space`)
   - `MAP4D_SDK_VERSION`: `2.4`
   - `TOMTOM_API_KEY`: TomTom Traffic API key (used for on-demand Tier 2 province polling)
   - `OPENWEATHER_API_KEY`: OpenWeatherMap 2.5 API key (used for current weather + 3h forecast)
   - `CORS_ALLOW_ORIGINS`: Optional comma-separated allowed origins (leave empty for same-origin)
   - `ON_DEMAND_CACHE_TTL_MINUTES`: `10`
   - `ON_DEMAND_DAILY_LIMIT`: `300`
   - `TIER1_STALE_FALLBACK_MINUTES`: `15`
   - `WEATHER_CACHE_TTL_MINUTES`: `30`
