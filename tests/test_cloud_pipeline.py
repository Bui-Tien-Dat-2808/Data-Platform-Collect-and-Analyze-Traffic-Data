import json
import os
import re
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

from collector import multi_city_collector, tomtom_collector
from config import db_config
from scripts import run_cloud_pipeline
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

        self.assertEqual(plan, {"incidents": True, "flow": True, "prune": False})
        mock_subproc.assert_not_called()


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
