import json
import os
import re
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

from collector import multi_city_collector, tomtom_collector
from config import db_config
from scripts import run_cloud_pipeline
from spark.jobs import load_incidents_to_postgres, load_to_postgres
from web import database as web_database

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class DatabaseConfigTests(unittest.TestCase):
    def test_db_config_uses_database_url_and_appends_sslmode(self):
        env = {
            "DATABASE_URL": "postgresql://user:pass@ep-demo.neon.tech/traffic_dw",
            "POSTGRES_SSLMODE": "require",
        }
        with patch.dict(os.environ, env, clear=True):
            kwargs = db_config.get_postgres_connect_kwargs()

        self.assertEqual(
            kwargs,
            {
                "dsn": "postgresql://user:pass@ep-demo.neon.tech/traffic_dw",
                "connect_timeout": 10,
                "sslmode": "require",
            },
        )

    def test_db_config_preserves_url_sslmode_and_supports_postgres_fallback(self):
        with patch.dict(
            os.environ,
            {
                "DATABASE_URL": "postgresql://user:pass@host/db?sslmode=verify-full",
                "POSTGRES_SSLMODE": "require",
            },
            clear=True,
        ):
            url_kwargs = db_config.get_postgres_connect_kwargs()

        self.assertNotIn("sslmode", url_kwargs)

        with patch.dict(
            os.environ,
            {
                "POSTGRES_HOST": "postgres",
                "POSTGRES_PORT": "5432",
                "POSTGRES_DB": "traffic_dw",
                "POSTGRES_USER": "airflow",
                "POSTGRES_PASSWORD": "secret-password",
                "POSTGRES_SSLMODE": "disable",
            },
            clear=True,
        ):
            pg_kwargs = db_config.get_postgres_connect_kwargs()

        self.assertEqual(
            pg_kwargs,
            {
                "host": "postgres",
                "port": 5432,
                "dbname": "traffic_dw",
                "user": "airflow",
                "password": "secret-password",
                "sslmode": "disable",
                "connect_timeout": 10,
            },
        )

    def test_web_database_get_pool_kwargs_supports_database_url_and_sslmode(self):
        with patch.dict(
            os.environ,
            {
                "DATABASE_URL": "postgresql://user:pass@ep-demo.neon.tech/traffic_dw",
                "POSTGRES_SSLMODE": "require",
            },
            clear=True,
        ):
            kwargs = web_database._get_pool_kwargs()

        self.assertEqual(
            kwargs,
            {
                "dsn": "postgresql://user:pass@ep-demo.neon.tech/traffic_dw",
                "connect_timeout": 10,
                "keepalives": 1,
                "keepalives_idle": 30,
                "keepalives_interval": 10,
                "keepalives_count": 5,
                "sslmode": "require",
            },
        )


class DirectS3CollectorTests(unittest.TestCase):
    def test_multi_city_collector_direct_s3_without_confluent_kafka(self):
        fake_client = MagicMock()
        put_calls = []

        def record_put(client, bucket, key, data, content_type="application/octet-stream"):
            put_calls.append((bucket, key, json.loads(data.decode("utf-8")), content_type))

        with patch.dict(sys.modules, {"confluent_kafka": None}), \
                patch.object(multi_city_collector, "TOMTOM_API_KEY", "dummy-key"), \
                patch.object(multi_city_collector, "fetch_incidents", return_value={"incidents": []}), \
                patch.object(multi_city_collector, "save_json_atomic"), \
                patch.object(multi_city_collector.time, "sleep"), \
                patch("config.storage.get_s3_config", return_value={"bucket_bronze": "lakehouse-bronze"}), \
                patch("config.storage.get_s3_client", return_value=fake_client), \
                patch("config.storage.ensure_bucket_exists") as mock_ensure, \
                patch("config.storage.put_bytes", side_effect=record_put):
            results = multi_city_collector.run_multi_city_collector(direct_s3=True)

        self.assertEqual(set(results), {"HAN", "SGN", "DAD"})
        mock_ensure.assert_called_once_with(fake_client, "lakehouse-bronze")
        self.assertEqual(len(put_calls), 3)
        for bucket, key, payload, content_type in put_calls:
            self.assertEqual(bucket, "lakehouse-bronze")
            self.assertEqual(content_type, "application/json")
            self.assertRegex(
                key,
                r"^tomtom/incidents/city=(HAN|SGN|DAD)/\d{4}/\d{2}/\d{2}/incidents_\1_\d{8}_\d{6}\.json$",
            )
            self.assertIn("metadata", payload)

    def test_tomtom_flow_collector_direct_s3_without_confluent_kafka(self):
        fake_client = MagicMock()
        put_calls = []

        def record_put(client, bucket, key, data, content_type="application/octet-stream"):
            put_calls.append((bucket, key, json.loads(data.decode("utf-8")), content_type))

        fake_flow = {"status": "SUCCESS", "elapsed_ms": 12.5, "data": {"flowSegmentData": {"currentSpeed": 35}}}
        with patch.dict(sys.modules, {"confluent_kafka": None}), \
                patch.object(tomtom_collector, "TOMTOM_API_KEY", "dummy-key"), \
                patch.object(tomtom_collector, "fetch_traffic_flow", return_value=fake_flow), \
                patch.object(tomtom_collector, "save_json_atomic"), \
                patch.object(tomtom_collector.time, "sleep"), \
                patch("config.storage.get_s3_config", return_value={"bucket_bronze": "lakehouse-bronze"}), \
                patch("config.storage.get_s3_client", return_value=fake_client), \
                patch("config.storage.ensure_bucket_exists") as mock_ensure, \
                patch("config.storage.put_bytes", side_effect=record_put):
            records = tomtom_collector.run_collector(direct_s3=True)

        self.assertEqual(len(records), 12)
        mock_ensure.assert_called_once_with(fake_client, "lakehouse-bronze")
        self.assertEqual(len(put_calls), 1)
        bucket, key, payload, content_type = put_calls[0]
        self.assertEqual(bucket, "lakehouse-bronze")
        self.assertEqual(content_type, "application/json")
        self.assertRegex(key, r"^tomtom/flow/\d{4}/\d{2}/\d{2}/traffic_raw_\d{8}_\d{6}\.json$")
        self.assertEqual(len(payload), 12)

    def test_multi_city_collector_isolates_single_city_failure(self):
        fake_client = MagicMock()
        put_calls = []

        def flaky_fetch(bbox_str, api_key, max_retries=3):
            if "106.55" in bbox_str:
                raise RuntimeError("SGN temporary timeout")
            return {"incidents": []}

        def record_put(client, bucket, key, data, content_type="application/octet-stream"):
            put_calls.append(key)

        with patch.dict(sys.modules, {"confluent_kafka": None}), \
                patch.object(multi_city_collector, "TOMTOM_API_KEY", "dummy-key"), \
                patch.object(multi_city_collector, "fetch_incidents", side_effect=flaky_fetch), \
                patch.object(multi_city_collector, "save_json_atomic"), \
                patch.object(multi_city_collector.time, "sleep"), \
                patch("config.storage.get_s3_config", return_value={"bucket_bronze": "lakehouse-bronze"}), \
                patch("config.storage.get_s3_client", return_value=fake_client), \
                patch("config.storage.ensure_bucket_exists"), \
                patch("config.storage.put_bytes", side_effect=record_put):
            results = multi_city_collector.run_multi_city_collector(direct_s3=True)

        self.assertEqual(set(results), {"HAN", "DAD"})
        self.assertEqual(len(put_calls), 2)

        with patch.dict(sys.modules, {"confluent_kafka": None}), \
                patch.object(multi_city_collector, "TOMTOM_API_KEY", "dummy-key"), \
                patch.object(multi_city_collector, "fetch_incidents", side_effect=RuntimeError("all down")), \
                patch.object(multi_city_collector, "save_json_atomic"), \
                patch.object(multi_city_collector.time, "sleep"), \
                patch("config.storage.get_s3_config", return_value={"bucket_bronze": "lakehouse-bronze"}), \
                patch("config.storage.get_s3_client", return_value=fake_client), \
                patch("config.storage.ensure_bucket_exists"):
            with self.assertRaisesRegex(RuntimeError, "All cities failed"):
                multi_city_collector.run_multi_city_collector(direct_s3=True)


class CloudOrchestratorTests(unittest.TestCase):
    def test_populate_postgres_env_from_database_url(self):
        env = {
            "DATABASE_URL": "postgresql://neon_user:p%40ssword@ep-cool.neon.tech:5432/traffic_dw?sslmode=require"
        }
        run_cloud_pipeline.populate_postgres_env_from_database_url(env)

        self.assertEqual(env["POSTGRES_HOST"], "ep-cool.neon.tech")
        self.assertEqual(env["POSTGRES_PORT"], "5432")
        self.assertEqual(env["POSTGRES_DB"], "traffic_dw")
        self.assertEqual(env["POSTGRES_USER"], "neon_user")
        self.assertEqual(env["POSTGRES_PASSWORD"], "p@ssword")
        self.assertEqual(env["POSTGRES_SSLMODE"], "require")

    def test_resolve_execution_plan_day_and_night_adaptive_schedule(self):
        # 14:05 VN = 07:05 UTC -> incidents only
        day_5min = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            reference_utc=datetime(2026, 12, 7, 7, 6, 40, tzinfo=timezone.utc),
        )
        self.assertTrue(day_5min["incidents"])
        self.assertFalse(day_5min["flow"])
        self.assertFalse(day_5min["prune"])

        # 14:15 VN = 07:15 UTC -> incidents + flow
        day_15min = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            reference_utc=datetime(2026, 12, 7, 7, 17, 0, tzinfo=timezone.utc),
        )
        self.assertTrue(day_15min["incidents"])
        self.assertTrue(day_15min["flow"])
        self.assertFalse(day_15min["prune"])

        # 03:00 VN = 20:00 UTC -> incidents + flow + daily prune
        night_0300 = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            reference_utc=datetime(2026, 12, 6, 20, 3, 0, tzinfo=timezone.utc),
        )
        self.assertTrue(night_0300["incidents"])
        self.assertTrue(night_0300["flow"])
        self.assertTrue(night_0300["prune"])

        # 03:05 VN = 20:05 UTC -> night off-tick skips all collection
        night_0305 = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            reference_utc=datetime(2026, 12, 6, 20, 7, 0, tzinfo=timezone.utc),
        )
        self.assertFalse(night_0305["incidents"])
        self.assertFalse(night_0305["flow"])
        self.assertFalse(night_0305["prune"])

    def test_run_cloud_pipeline_dry_run_skips_subprocess(self):
        with patch("scripts.run_cloud_pipeline.subprocess.run") as mock_subproc:
            plan = run_cloud_pipeline.run_cloud_pipeline(mode="full", dry_run=True)

        self.assertEqual(
            plan,
            {
                "incidents": True,
                "flow": True,
                "weather": True,
                "ml_forecast": True,
                "ml_retrain": False,
                "prune": False,
            },
        )
        mock_subproc.assert_not_called()

        weather_plan = run_cloud_pipeline.resolve_execution_plan("weather")
        self.assertTrue(weather_plan["weather"])
        self.assertTrue(weather_plan["ml_forecast"])
        self.assertFalse(weather_plan["incidents"])

        ml_plan = run_cloud_pipeline.resolve_execution_plan("ml")
        self.assertTrue(ml_plan["ml_forecast"])
        self.assertTrue(ml_plan["ml_retrain"])
        self.assertFalse(ml_plan["weather"])

    def test_watermark_execution_plan_handles_cron_jitter(self):
        # 03:17 VN = 20:17 UTC (previous day): jittered past 03:00 -> prune still triggers if not yet run today
        vn_0317_utc = datetime(2026, 12, 6, 20, 17, 0, tzinfo=timezone.utc)
        plan_prune = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            now_utc=vn_0317_utc,
            watermarks={
                "last_incident_utc": vn_0317_utc - timedelta(minutes=10),
                "last_flow_vn": vn_0317_utc.astimezone(run_cloud_pipeline.VN_TZ) - timedelta(minutes=10),
                "last_prune_date_vn": date(2026, 12, 6),
            },
        )
        self.assertFalse(plan_prune["incidents"])
        self.assertFalse(plan_prune["flow"])
        self.assertTrue(plan_prune["prune"])

        # Same day already pruned -> prune is False; >=25m overnight triggers incidents + flow
        plan_after_prune = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            now_utc=vn_0317_utc,
            watermarks={
                "last_incident_utc": vn_0317_utc - timedelta(minutes=26),
                "last_flow_vn": vn_0317_utc.astimezone(run_cloud_pipeline.VN_TZ) - timedelta(minutes=26),
                "last_prune_date_vn": date(2026, 12, 7),
            },
        )
        self.assertTrue(plan_after_prune["incidents"])
        self.assertTrue(plan_after_prune["flow"])
        self.assertFalse(plan_after_prune["prune"])

        # Daytime 14:09 VN = 07:09 UTC: flow runs at >=13m, skips at <13m
        vn_1409_utc = datetime(2026, 12, 7, 7, 9, 0, tzinfo=timezone.utc)
        vn_1409_local = vn_1409_utc.astimezone(run_cloud_pipeline.VN_TZ)
        plan_day_due = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            now_utc=vn_1409_utc,
            watermarks={
                "last_incident_utc": vn_1409_utc - timedelta(minutes=5),
                "last_flow_vn": vn_1409_local - timedelta(minutes=14),
                "last_prune_date_vn": date(2026, 12, 7),
            },
        )
        self.assertTrue(plan_day_due["incidents"])
        self.assertTrue(plan_day_due["flow"])
        self.assertFalse(plan_day_due["prune"])

        plan_day_skip = run_cloud_pipeline.resolve_execution_plan(
            "auto",
            now_utc=vn_1409_utc,
            watermarks={
                "last_incident_utc": vn_1409_utc - timedelta(minutes=5),
                "last_flow_vn": vn_1409_local - timedelta(minutes=8),
                "last_prune_date_vn": date(2026, 12, 7),
            },
        )
        self.assertTrue(plan_day_skip["incidents"])
        self.assertFalse(plan_day_skip["flow"])

    def test_build_dbt_run_command_scopes_by_executed_branches(self):
        self.assertIn("fact_incident_lifecycle", run_cloud_pipeline.INCIDENT_DBT_MODELS)
        inc_cmd = run_cloud_pipeline._build_dbt_run_command(
            "auto", {"incidents": True, "flow": False, "prune": False}
        )
        self.assertEqual(
            inc_cmd,
            ["dbt", "run", "--profiles-dir", "dbt", "--project-dir", "dbt", "--select", *run_cloud_pipeline.INCIDENT_DBT_MODELS],
        )
        self.assertIn("fact_incident_lifecycle", inc_cmd)

        flow_cmd = run_cloud_pipeline._build_dbt_run_command(
            "flow", {"incidents": False, "flow": True, "prune": False}
        )
        self.assertEqual(
            flow_cmd,
            ["dbt", "run", "--profiles-dir", "dbt", "--project-dir", "dbt", "--select", *run_cloud_pipeline.FLOW_DBT_MODELS],
        )

        full_cmd = run_cloud_pipeline._build_dbt_run_command(
            "full", {"incidents": True, "flow": True, "prune": False}
        )
        self.assertEqual(full_cmd, ["dbt", "run", "--profiles-dir", "dbt", "--project-dir", "dbt"])

    def test_get_db_watermarks_filters_incidents_by_tier1_cities(self):
        last_inc = datetime(2026, 12, 20, 4, 0, tzinfo=timezone.utc)
        last_flow = datetime(2026, 12, 20, 11, 0)
        last_weather = datetime(2026, 12, 20, 3, 45, tzinfo=timezone.utc)
        last_forecast = datetime(2026, 12, 20, 3, 50, tzinfo=timezone.utc)
        prune_date = date(2026, 12, 20)
        ml_date = date(2026, 12, 20)

        mock_cur = MagicMock()
        mock_cur.fetchone.side_effect = [
            ("stg_traffic_incidents",),
            (last_inc,),
            ("stg_traffic_flow",),
            (last_flow,),
            ("stg_weather_observations",),
            (last_weather,),
            ("pred_traffic_forecast",),
            (last_forecast,),
            ("pipeline_maintenance_log",),
        ]
        mock_cur.fetchall.return_value = [
            ("prune_old_snapshots", prune_date),
            ("ml_retrain", ml_date),
        ]
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with patch.object(run_cloud_pipeline, "connect_postgres", return_value=mock_conn):
            watermarks = run_cloud_pipeline._get_db_watermarks()

        self.assertEqual(watermarks["last_incident_utc"], last_inc)
        self.assertEqual(watermarks["last_weather_utc"], last_weather)
        self.assertEqual(watermarks["last_forecast_utc"], last_forecast)
        self.assertEqual(watermarks["last_prune_date_vn"], prune_date)
        self.assertEqual(watermarks["last_ml_retrain_date_vn"], ml_date)
        self.assertTrue(watermarks["has_flow_table"])
        tier1_query_calls = [
            call for call in mock_cur.execute.call_args_list
            if "stg_traffic_incidents" in str(call.args[0]) and "WHERE city_id = ANY(%s)" in str(call.args[0])
        ]
        self.assertEqual(len(tier1_query_calls), 1)
        self.assertEqual(set(tier1_query_calls[0].args[1][0]), {"HAN", "DAD", "SGN"})
        mock_conn.close.assert_called_once()

    def test_watermark_execution_plan_handles_weather_and_ml_schedules(self):
        vn_1400_utc = datetime(2026, 12, 20, 7, 0, 0, tzinfo=timezone.utc)
        with patch.dict(os.environ, {"OPENWEATHER_API_KEY": "dummy-owm-key"}):
            plan_due = run_cloud_pipeline.resolve_execution_plan(
                "auto",
                now_utc=vn_1400_utc,
                watermarks={
                    "last_incident_utc": vn_1400_utc - timedelta(minutes=5),
                    "last_flow_vn": vn_1400_utc.astimezone(run_cloud_pipeline.VN_TZ) - timedelta(minutes=5),
                    "last_weather_utc": vn_1400_utc - timedelta(minutes=30),
                    "last_forecast_utc": vn_1400_utc - timedelta(minutes=30),
                    "last_prune_date_vn": date(2026, 12, 20),
                    "last_ml_retrain_date_vn": date(2026, 12, 20),
                },
            )
            plan_fresh = run_cloud_pipeline.resolve_execution_plan(
                "auto",
                now_utc=vn_1400_utc,
                watermarks={
                    "last_incident_utc": vn_1400_utc - timedelta(minutes=5),
                    "last_flow_vn": vn_1400_utc.astimezone(run_cloud_pipeline.VN_TZ) - timedelta(minutes=5),
                    "last_weather_utc": vn_1400_utc - timedelta(minutes=10),
                    "last_forecast_utc": vn_1400_utc - timedelta(minutes=10),
                    "last_prune_date_vn": date(2026, 12, 20),
                    "last_ml_retrain_date_vn": date(2026, 12, 19),
                },
            )

        self.assertTrue(plan_due["weather"])
        self.assertTrue(plan_due["ml_forecast"])
        self.assertFalse(plan_due["ml_retrain"])

        self.assertFalse(plan_fresh["weather"])
        self.assertFalse(plan_fresh["ml_forecast"])
        self.assertTrue(plan_fresh["ml_retrain"])


class EmptySilverLoaderTests(unittest.TestCase):
    def test_loaders_skip_cleanly_when_silver_directory_missing_or_empty(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            missing_dir = Path(tmp_dir) / "does_not_exist"
            with patch.object(load_incidents_to_postgres, "SILVER_DIR", missing_dir), \
                    patch.object(load_incidents_to_postgres, "load_to_postgres") as mock_inc_load:
                load_incidents_to_postgres.main(lookback_days=1)
            mock_inc_load.assert_not_called()

            empty_flow_dir = Path(tmp_dir) / "empty_flow"
            empty_flow_dir.mkdir()
            with patch.object(load_to_postgres, "connect_postgres") as mock_flow_conn:
                load_to_postgres.load_silver_to_postgres(str(empty_flow_dir), cleanup_after_load=False)
            mock_flow_conn.assert_not_called()


class DeploymentTemplateTests(unittest.TestCase):
    def test_github_workflow_is_valid_and_secret_safe(self):
        workflow_path = PROJECT_ROOT / ".github" / "workflows" / "cloud_pipeline.yml"
        raw = workflow_path.read_text(encoding="utf-8")
        data = yaml.safe_load(raw)

        # PyYAML parses bare `on` as boolean True
        triggers = data.get("on", data.get(True, {}))
        self.assertIn("schedule", triggers)
        self.assertIn("workflow_dispatch", triggers)

        job = data["jobs"]["run-pipeline"]
        self.assertEqual(job["env"]["S3_AUTO_CREATE_BUCKET"], "false")
        self.assertEqual(job["env"]["STRICT_OBJECT_STORAGE"], "true")
        for secret_key in (
            "TOMTOM_API_KEY",
            "DATABASE_URL",
            "POSTGRES_PASSWORD",
            "S3_ACCESS_KEY_ID",
            "S3_SECRET_ACCESS_KEY",
        ):
            self.assertIn("secrets.", str(job["env"][secret_key]))

        steps_text = "\n".join(str(step.get("run", "")) for step in job["steps"])
        self.assertIn("requirements-cloud.txt", steps_text)
        self.assertIn("scripts/run_cloud_pipeline.py", steps_text)

    def test_render_yaml_and_huggingface_readme_structure(self):
        render_path = PROJECT_ROOT / "render.yaml"
        render_data = yaml.safe_load(render_path.read_text(encoding="utf-8"))
        service = render_data["services"][0]
        self.assertEqual(service["runtime"], "docker")
        self.assertEqual(service["dockerfilePath"], "./web/Dockerfile")
        self.assertEqual(service["healthCheckPath"], "/api/health")
        self.assertEqual(service["plan"], "free")
        env_map = {item["key"]: item for item in service["envVars"]}
        for secret_key in ("DATABASE_URL", "MAP4D_API_KEY", "TOMTOM_API_KEY"):
            self.assertFalse(env_map[secret_key]["sync"])

        hf_text = (PROJECT_ROOT / "deploy" / "huggingface" / "README.md").read_text(encoding="utf-8")
        match = re.match(r"^---\s*\n(.*?)\n---\s*\n", hf_text, flags=re.DOTALL)
        self.assertIsNotNone(match)
        hf_meta = yaml.safe_load(match.group(1))
        self.assertEqual(hf_meta["sdk"], "docker")
        self.assertEqual(hf_meta["app_port"], 8000)


if __name__ == "__main__":
    unittest.main()
