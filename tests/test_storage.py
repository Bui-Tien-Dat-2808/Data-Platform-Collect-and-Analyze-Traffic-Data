import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError

from config import storage


def _client_error(code: str, http_status: int) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": http_status},
        },
        "S3Op",
    )


class StorageConfigAndClientTests(unittest.TestCase):
    def test_s3_env_vars_take_precedence(self):
        env = {
            "S3_ENDPOINT_URL": "https://acct.r2.cloudflarestorage.com",
            "S3_ACCESS_KEY_ID": "r2-key",
            "S3_SECRET_ACCESS_KEY": "r2-secret",
            "S3_REGION": "auto",
            "S3_BUCKET_BRONZE": "custom-bronze",
            "S3_BUCKET_SILVER": "custom-silver",
            "S3_AUTO_CREATE_BUCKET": "false",
            "MINIO_ENDPOINT": "minio:9000",
            "MINIO_ACCESS_KEY": "minio-key",
            "MINIO_SECRET_KEY": "minio-secret",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = storage.get_s3_config()

        self.assertEqual(cfg["endpoint_url"], "https://acct.r2.cloudflarestorage.com")
        self.assertEqual(cfg["access_key_id"], "r2-key")
        self.assertEqual(cfg["secret_access_key"], "r2-secret")
        self.assertEqual(cfg["region"], "auto")
        self.assertEqual(cfg["bucket_bronze"], "custom-bronze")
        self.assertEqual(cfg["bucket_silver"], "custom-silver")
        self.assertFalse(cfg["auto_create_bucket"])

    def test_minio_fallback_prefixes_http_when_scheme_missing(self):
        env = {
            "MINIO_ENDPOINT": "rustfs:9000",
            "MINIO_ACCESS_KEY": "legacy-user",
            "MINIO_SECRET_KEY": "legacy-pass",
            "MINIO_BUCKET_BRONZE": "legacy-bronze",
            "MINIO_BUCKET_SILVER": "legacy-silver",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = storage.get_s3_config()

        self.assertEqual(cfg["endpoint_url"], "http://rustfs:9000")
        self.assertEqual(cfg["access_key_id"], "legacy-user")
        self.assertEqual(cfg["secret_access_key"], "legacy-pass")
        self.assertEqual(cfg["region"], "auto")
        self.assertEqual(cfg["bucket_bronze"], "legacy-bronze")
        self.assertEqual(cfg["bucket_silver"], "legacy-silver")
        self.assertTrue(cfg["auto_create_bucket"])

    def test_get_s3_client_uses_s3v4_and_path_style(self):
        cfg = {
            "endpoint_url": "http://127.0.0.1:9000",
            "access_key_id": "test-key",
            "secret_access_key": "test-secret",
            "region": "",
        }
        with patch("config.storage.boto3.client") as mock_boto_client:
            storage.get_s3_client(cfg)

        mock_boto_client.assert_called_once()
        args, kwargs = mock_boto_client.call_args
        self.assertEqual(args[0], "s3")
        self.assertEqual(kwargs["endpoint_url"], "http://127.0.0.1:9000")
        self.assertEqual(kwargs["region_name"], "auto")
        self.assertEqual(kwargs["config"].signature_version, "s3v4")
        self.assertEqual(kwargs["config"].s3, {"addressing_style": "path"})

    def test_get_s3_client_requires_credentials(self):
        with self.assertRaisesRegex(ValueError, "must be configured"):
            storage.get_s3_client({
                "endpoint_url": "http://127.0.0.1:9000",
                "access_key_id": "",
                "secret_access_key": "",
                "region": "auto",
            })


class StorageBucketAndObjectTests(unittest.TestCase):
    def test_ensure_bucket_exists_skips_when_auto_create_false(self):
        client = MagicMock()
        with patch.dict(os.environ, {"S3_AUTO_CREATE_BUCKET": "false"}):
            storage.ensure_bucket_exists(client, "lakehouse-bronze")

        client.head_bucket.assert_not_called()
        client.create_bucket.assert_not_called()

    def test_ensure_bucket_exists_treats_r2_403_as_non_fatal(self):
        client = MagicMock()
        client.head_bucket.side_effect = _client_error("AccessDenied", 403)
        with patch.dict(os.environ, {"S3_AUTO_CREATE_BUCKET": "true"}):
            storage.ensure_bucket_exists(client, "lakehouse-bronze")

        client.head_bucket.assert_called_once_with(Bucket="lakehouse-bronze")
        client.create_bucket.assert_not_called()

    def test_ensure_bucket_exists_creates_on_404_and_handles_create_403(self):
        client = MagicMock()
        client.head_bucket.side_effect = _client_error("NoSuchBucket", 404)
        with patch.dict(os.environ, {"S3_AUTO_CREATE_BUCKET": "true", "S3_REGION": "auto"}):
            storage.ensure_bucket_exists(client, "lakehouse-bronze")

        client.create_bucket.assert_called_once_with(Bucket="lakehouse-bronze")

        client_403 = MagicMock()
        client_403.head_bucket.side_effect = _client_error("404", 404)
        client_403.create_bucket.side_effect = _client_error("AccessDenied", 403)
        with patch.dict(os.environ, {"S3_AUTO_CREATE_BUCKET": "true", "S3_REGION": "auto"}):
            storage.ensure_bucket_exists(client_403, "lakehouse-silver")

    def test_put_get_upload_and_paginated_list_keys(self):
        body = MagicMock()
        body.read.return_value = b'{"ok":true}'
        paginator = MagicMock()
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "a/1.json"}, {"Key": "a/2.json"}]},
            {"Contents": [{"Key": "a/3.json"}]},
        ]
        client = MagicMock()
        client.get_object.return_value = {"Body": body}
        client.get_paginator.return_value = paginator

        storage.put_bytes(client, "bronze", "a/1.json", b'{"ok":true}', content_type="application/json")
        client.put_object.assert_called_once_with(
            Bucket="bronze",
            Key="a/1.json",
            Body=b'{"ok":true}',
            ContentType="application/json",
        )

        fetched = storage.get_bytes(client, "bronze", "a/1.json")
        self.assertEqual(fetched, b'{"ok":true}')
        body.close.assert_called_once()

        with tempfile.TemporaryDirectory() as tmp_dir:
            sample = Path(tmp_dir) / "sample.parquet"
            sample.write_bytes(b"PAR1")
            storage.upload_file(client, "silver", "incidents/sample.parquet", sample)
            client.upload_file.assert_called_once_with(str(sample), "silver", "incidents/sample.parquet")

        keys = storage.list_keys(client, "bronze", prefix="a/")
        self.assertEqual(keys, ["a/1.json", "a/2.json", "a/3.json"])
        paginator.paginate.assert_called_once_with(Bucket="bronze", Prefix="a/")


if __name__ == "__main__":
    unittest.main()
