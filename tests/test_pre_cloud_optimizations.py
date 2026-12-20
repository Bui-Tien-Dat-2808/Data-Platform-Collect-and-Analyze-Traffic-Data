from collections import Counter
import hashlib
import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import psycopg2

from config.sync_cities import MAX_TOMTOM_BBOX_KM2, bbox_area_km2, load_and_validate_cities
from spark.jobs import prune_old_snapshots
from web import on_demand

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class CitiesCatalogTests(unittest.TestCase):
    def test_all_cities_have_valid_tiers_and_bboxes_under_tomtom_limit(self):
        cities = load_and_validate_cities(PROJECT_ROOT / "config" / "cities_config.json")
        self.assertEqual(len(cities), 63)

        tier1 = [c["city_id"] for c in cities if c["tier"] == 1]
        tier2 = [c["city_id"] for c in cities if c["tier"] == 2]
        self.assertEqual(set(tier1), {"HAN", "SGN", "DAD"})
        self.assertEqual(len(tier2), 60)
        self.assertIn("HPH", tier2)
        self.assertIn("CTO", tier2)
        self.assertIn("HGI", tier2)
        self.assertIn("HGA", tier2)

        region_counts = dict(Counter(c["region"] for c in cities))
        self.assertEqual(
            region_counts,
            {"Miền Bắc": 25, "Miền Trung": 19, "Miền Nam": 19},
        )

        raw = json.loads((PROJECT_ROOT / "config" / "cities_config.json").read_text(encoding="utf-8"))
        for entry in raw:
            area = bbox_area_km2(entry["bbox"])
            self.assertGreater(area, 0)
            self.assertLessEqual(area, MAX_TOMTOM_BBOX_KM2)


class OnDemandCacheTests(unittest.TestCase):
    def setUp(self):
        on_demand._last_checked_utc.clear()
        on_demand._cities_cache = None

    def test_unknown_city_is_skipped(self):
        res_unknown = on_demand.ensure_city_fresh("XYZ")
        self.assertEqual(res_unknown["action"], "skip")
        self.assertEqual(res_unknown["reason"], "unknown_city")

    def test_tier1_fresh_uses_db_cache_without_tomtom(self):
        recent = datetime.now(timezone.utc) - timedelta(minutes=5)
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=recent), \
                patch.object(on_demand, "_fetch_tomtom_incidents") as mock_fetch, \
                patch.dict("os.environ", {"TIER1_STALE_FALLBACK_MINUTES": "15"}):
            res = on_demand.ensure_city_fresh("han")

        self.assertEqual(res["action"], "cache_hit")
        self.assertEqual(res["source"], "db")
        self.assertEqual(res["city_id"], "HAN")
        mock_fetch.assert_not_called()

    def test_tier1_stale_falls_back_to_live_fetch_without_tier2_quota(self):
        stale = datetime.now(timezone.utc) - timedelta(minutes=20)
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=stale), \
                patch.object(on_demand, "_consume_daily_quota") as mock_quota, \
                patch.object(on_demand, "_fetch_tomtom_incidents", return_value=[]) as mock_fetch, \
                patch.object(on_demand, "_persist_snapshot", return_value=0) as mock_persist, \
                patch.dict("os.environ", {"TOMTOM_API_KEY": "dummy-key", "TIER1_STALE_FALLBACK_MINUTES": "15"}):
            res = on_demand.ensure_city_fresh("HAN")

        self.assertEqual(res["action"], "fetched")
        self.assertEqual(res["city_id"], "HAN")
        mock_quota.assert_not_called()
        mock_fetch.assert_called_once()
        mock_persist.assert_called_once_with([])

    def test_ensure_city_fresh_all_checks_tier1_cities(self):
        recent = datetime.now(timezone.utc) - timedelta(minutes=3)
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=recent), \
                patch.object(on_demand, "_fetch_tomtom_incidents") as mock_fetch:
            res = on_demand.ensure_city_fresh("all")

        self.assertEqual(res["action"], "checked_all")
        self.assertEqual(res["city_id"], "ALL")
        self.assertEqual({item["city_id"] for item in res["results"]}, {"HAN", "DAD", "SGN"})
        self.assertTrue(all(item["action"] == "cache_hit" for item in res["results"]))
        mock_fetch.assert_not_called()

    def test_tier2_fetches_once_and_hits_memory_cache_for_0_incidents(self):
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=None), \
                patch.object(on_demand, "_fetch_tomtom_incidents", return_value=[]) as mock_fetch, \
                patch.object(on_demand, "_persist_snapshot", return_value=0) as mock_persist, \
                patch.dict("os.environ", {"TOMTOM_API_KEY": "dummy-key", "ON_DEMAND_CACHE_TTL_MINUTES": "10"}):
            first = on_demand.ensure_city_fresh("HPH")
            second = on_demand.ensure_city_fresh("HPH")

        self.assertEqual(first["action"], "fetched")
        self.assertEqual(first["count"], 0)
        self.assertEqual(second["action"], "cache_hit")
        self.assertEqual(second["source"], "memory")
        mock_fetch.assert_called_once()
        mock_persist.assert_called_once_with([])

    def test_tier2_hits_db_cache_when_recent_snapshot_exists(self):
        recent = datetime.now(timezone.utc) - timedelta(minutes=3)
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=recent), \
                patch.object(on_demand, "_fetch_tomtom_incidents") as mock_fetch:
            res = on_demand.ensure_city_fresh("CTO")

        self.assertEqual(res["action"], "cache_hit")
        self.assertEqual(res["source"], "db")
        mock_fetch.assert_not_called()

    def test_tier2_gracefully_handles_fetch_errors(self):
        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=None), \
                patch.object(on_demand, "_fetch_tomtom_incidents", side_effect=RuntimeError("network down")), \
                patch.dict("os.environ", {"TOMTOM_API_KEY": "dummy-key"}):
            res = on_demand.ensure_city_fresh("HPH")

        self.assertEqual(res["action"], "error")
        self.assertNotIn("HPH", on_demand._last_checked_utc)

    def test_tier2_daily_quota_limit_skips_tomtom_fetch(self):
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = None  # ON CONFLICT ... WHERE request_count < limit returned 0 rows
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with patch.object(on_demand, "_get_latest_db_snapshot_utc", return_value=None), \
                patch.object(on_demand, "get_db_connection", return_value=mock_conn), \
                patch.object(on_demand, "release_db_connection") as mock_release, \
                patch.object(on_demand, "_fetch_tomtom_incidents") as mock_fetch, \
                patch.dict("os.environ", {"TOMTOM_API_KEY": "dummy-key", "ON_DEMAND_DAILY_LIMIT": "300"}):
            res = on_demand.ensure_city_fresh("HPH")

        self.assertEqual(res["action"], "skip")
        self.assertEqual(res["reason"], "daily_limit_reached")
        mock_fetch.assert_not_called()
        mock_conn.commit.assert_called_once()
        mock_release.assert_called_once_with(mock_conn, close=False)

    def test_run_db_with_retry_retries_operational_error_and_closes_conn(self):
        stale_conn = MagicMock()
        fresh_conn = MagicMock()
        attempts = {"count": 0}

        def flaky_op(conn):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise psycopg2.OperationalError("SSL SYSCALL error: EOF detected")
            return 42

        with patch.object(on_demand, "get_db_connection", side_effect=[stale_conn, fresh_conn]), \
                patch.object(on_demand, "release_db_connection") as mock_release:
            result = on_demand._run_db_with_retry(flaky_op)

        self.assertEqual(result, 42)
        self.assertEqual(attempts["count"], 2)
        stale_conn.rollback.assert_called_once()
        fresh_conn.rollback.assert_not_called()
        self.assertEqual(
            mock_release.call_args_list,
            [
                ((stale_conn,), {"close": True}),
                ((fresh_conn,), {"close": False}),
            ],
        )

    def test_normalize_records_produces_dbt_compatible_fact_id(self):
        fetched_utc = datetime(2026, 12, 20, 4, 30, 15, 123456, tzinfo=timezone.utc)
        city = {"city_id": "HPH", "city_name": "Hải Phòng"}
        raw_incidents = [
            {
                "geometry": {"type": "Point", "coordinates": [106.6881, 20.8449]},
                "properties": {
                    "id": "INC-999",
                    "iconCategory": 6,
                    "magnitudeOfDelay": 3,
                    "delay": 420,
                    "length": 1500,
                    "from": "Lạch Tray",
                    "to": "Cầu Rào",
                    "events": [{"description": "Slow traffic"}],
                },
            }
        ]
        records = on_demand._normalize_records(raw_incidents, city, fetched_utc)
        self.assertEqual(len(records), 1)
        expected_ts = fetched_utc.strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")
        expected_fact_id = hashlib.md5(f"HPH_INC-999_{expected_ts}".encode("utf-8")).hexdigest()
        self.assertEqual(records[0]["fact_id"], expected_fact_id)


class PruneSnapshotsTests(unittest.TestCase):
    def test_dry_run_only_queries_counts_and_never_commits(self):
        mock_cur = MagicMock()
        mock_cur.fetchone.side_effect = [
            ("stg_traffic_incidents",), (120,),
            ("fact_traffic_incidents",), (120,),
            ("stg_traffic_flow",), (10,),
            ("fact_traffic_flow_15min",), (10,),
            ("stg_weather_observations",), (63,),
            ("pred_traffic_forecast",), (9,),
        ]
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with patch("spark.jobs.prune_old_snapshots.connect_postgres", return_value=mock_conn):
            counts = prune_old_snapshots.prune_old_snapshots(retention_days=7, dry_run=True)

        self.assertEqual(
            counts,
            {
                "stg_traffic_incidents": 120,
                "fact_traffic_incidents": 120,
                "stg_traffic_flow": 10,
                "fact_traffic_flow_15min": 10,
                "stg_weather_observations": 63,
                "pred_traffic_forecast": 9,
            },
        )
        mock_conn.commit.assert_not_called()

    def test_delete_mode_preserves_latest_snapshot_clause_and_commits(self):
        mock_cur = MagicMock()
        mock_cur.fetchone.side_effect = [
            ("stg_traffic_incidents",),
            ("fact_traffic_incidents",),
            None,
            None,
            ("stg_weather_observations",),
            ("pred_traffic_forecast",),
        ]
        mock_cur.rowcount = 50
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with patch("spark.jobs.prune_old_snapshots.connect_postgres", return_value=mock_conn):
            counts = prune_old_snapshots.prune_old_snapshots(retention_days=7, dry_run=False)

        self.assertEqual(counts["stg_traffic_incidents"], 50)
        self.assertEqual(counts["fact_traffic_incidents"], 50)
        self.assertEqual(counts["stg_traffic_flow"], 0)
        self.assertEqual(counts["fact_traffic_flow_15min"], 0)
        self.assertEqual(counts["stg_weather_observations"], 50)
        self.assertEqual(counts["pred_traffic_forecast"], 50)
        mock_conn.commit.assert_called_once()

        executed_sql = "\n".join(str(call.args[0]) for call in mock_cur.execute.call_args_list)
        self.assertIn("fetched_at_utc < l.max_utc", executed_sql)
        self.assertNotIn("agg_hourly_incident_summary", executed_sql)
        self.assertNotIn("fact_hourly_traffic_summary", executed_sql)
        self.assertNotIn("fact_weather_hourly", executed_sql)
        self.assertNotIn("fact_incident_lifecycle", executed_sql)
        self.assertNotIn("ml_model_metrics", executed_sql)


if __name__ == "__main__":
    unittest.main()
