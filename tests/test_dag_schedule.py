import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

from airflow.dags.schedule_utils import (
    should_collect_incidents,
    should_collect_traffic_flow,
    should_run_daily_retention,
)
from collector.tomtom_collector import save_json_atomic

PROJECT_ROOT = Path(__file__).resolve().parents[1]
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


class DagScheduleTests(unittest.TestCase):
    def test_daytime_incidents_run_every_5_minutes_and_night_every_30(self):
        scheduled_run = SimpleNamespace(run_type="scheduled")

        for minute in range(0, 60, 5):
            with self.subTest(period="day", minute=minute):
                dt = datetime(2026, 12, 7, 8, minute, tzinfo=VN_TZ)
                self.assertTrue(should_collect_incidents(logical_date=dt, dag_run=scheduled_run))

        for minute in range(0, 60, 5):
            with self.subTest(period="night", minute=minute):
                dt = datetime(2026, 12, 7, 2, minute, tzinfo=VN_TZ)
                self.assertEqual(
                    should_collect_incidents(logical_date=dt, dag_run=scheduled_run),
                    minute in (0, 30),
                )

    def test_daytime_flow_runs_every_15_minutes_and_night_every_30(self):
        scheduled_run = SimpleNamespace(run_type="scheduled")

        for minute in range(0, 60, 5):
            with self.subTest(period="day", minute=minute):
                dt = datetime(2026, 12, 7, 14, minute, tzinfo=VN_TZ)
                self.assertEqual(
                    should_collect_traffic_flow(logical_date=dt, dag_run=scheduled_run),
                    minute in (0, 15, 30, 45),
                )

        for minute in range(0, 60, 5):
            with self.subTest(period="night", minute=minute):
                dt = datetime(2026, 12, 7, 1, minute, tzinfo=VN_TZ)
                self.assertEqual(
                    should_collect_traffic_flow(logical_date=dt, dag_run=scheduled_run),
                    minute in (0, 30),
                )

    def test_manual_and_missing_date_behavior(self):
        manual_run = SimpleNamespace(run_type="manual")
        night_off_tick = datetime(2026, 12, 7, 2, 5, tzinfo=VN_TZ)
        self.assertTrue(should_collect_incidents(logical_date=night_off_tick, dag_run=manual_run))
        self.assertTrue(should_collect_traffic_flow(logical_date=night_off_tick, dag_run=manual_run))
        self.assertTrue(should_collect_incidents(logical_date=None, dag_run=None))
        self.assertTrue(should_collect_traffic_flow(logical_date=None, dag_run=None))

    def test_should_run_daily_retention_only_at_0300_vn_scheduled(self):
        scheduled_run = SimpleNamespace(run_type="scheduled")
        manual_run = SimpleNamespace(run_type="manual")

        # 03:00 VN = 20:00 UTC previous day
        at_0300_vn_naive_utc = datetime(2026, 12, 6, 20, 0)
        at_0305_vn = datetime(2026, 12, 7, 3, 5, tzinfo=VN_TZ)
        at_0400_vn = datetime(2026, 12, 7, 4, 0, tzinfo=VN_TZ)

        self.assertTrue(should_run_daily_retention(logical_date=at_0300_vn_naive_utc, dag_run=scheduled_run))
        self.assertFalse(should_run_daily_retention(logical_date=at_0305_vn, dag_run=scheduled_run))
        self.assertFalse(should_run_daily_retention(logical_date=at_0400_vn, dag_run=scheduled_run))
        self.assertFalse(should_run_daily_retention(logical_date=at_0300_vn_naive_utc, dag_run=manual_run))
        self.assertFalse(should_run_daily_retention(logical_date=None, dag_run=scheduled_run))

    def test_daily_tomtom_request_budget_with_adaptive_schedule(self):
        cities = json.loads((PROJECT_ROOT / "config" / "cities_config.json").read_text(encoding="utf-8"))
        tier1_cities = [c for c in cities if int(c.get("tier", 1)) == 1]
        corridors_cfg = json.loads(
            (PROJECT_ROOT / "config" / "hanoi_corridors.json").read_text(encoding="utf-8")
        )
        flow_points = sum(
            len(corridor.get("monitoring_points", []))
            for corridor in corridors_cfg.get("corridors", [])
        )

        self.assertEqual(len(tier1_cities), 3)
        self.assertEqual(flow_points, 12)

        scheduled = SimpleNamespace(run_type="scheduled")
        incident_runs_per_day = sum(
            1
            for hour in range(24)
            for minute in range(0, 60, 5)
            if should_collect_incidents(
                logical_date=datetime(2026, 12, 7, hour, minute, tzinfo=VN_TZ),
                dag_run=scheduled,
            )
        )
        flow_runs_per_day = sum(
            1
            for hour in range(24)
            for minute in range(0, 60, 5)
            if should_collect_traffic_flow(
                logical_date=datetime(2026, 12, 7, hour, minute, tzinfo=VN_TZ),
                dag_run=scheduled,
            )
        )
        self.assertEqual(incident_runs_per_day, 238)
        self.assertEqual(flow_runs_per_day, 86)

        daily_requests = (len(tier1_cities) * incident_runs_per_day) + (flow_points * flow_runs_per_day)
        self.assertEqual(daily_requests, 1746)
        self.assertLessEqual(daily_requests, 2500)


class SaveJsonAtomicTests(unittest.TestCase):
    def test_save_json_atomic_writes_and_overwrites_cleanly(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            target = Path(tmp_dir) / "nested" / "sample_batch.json"

            save_json_atomic(target, [{"point_id": "NT_01", "speed": 32}])
            self.assertTrue(target.exists())
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), [{"point_id": "NT_01", "speed": 32}])
            self.assertEqual(list(target.parent.glob("*.tmp")), [])

            save_json_atomic(target, [{"point_id": "NT_01", "speed": 45}])
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), [{"point_id": "NT_01", "speed": 45}])
            self.assertEqual(list(target.parent.glob("*.tmp")), [])

    def test_save_json_atomic_retries_on_transient_os_error(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            target = Path(tmp_dir) / "sample_batch.json"
            real_replace = os.replace
            attempts = {"count": 0}

            def flaky_replace(src, dst):
                attempts["count"] += 1
                if attempts["count"] == 1:
                    raise PermissionError("file temporarily locked")
                return real_replace(src, dst)

            with patch("collector.tomtom_collector.os.replace", side_effect=flaky_replace):
                with patch("collector.tomtom_collector.time.sleep") as sleep_mock:
                    save_json_atomic(target, {"ok": True}, max_retries=3)

            self.assertEqual(attempts["count"], 2)
            sleep_mock.assert_called_once_with(1)
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"ok": True})


if __name__ == "__main__":
    unittest.main()
