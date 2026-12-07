
import os
import sys
import json
import math
import logging
import argparse
import re

from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import pandas as pd
from minio import Minio
from dotenv import load_dotenv


# =====================================================
# 1. CONFIGURATION
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

MINIO_ENDPOINT_RAW = os.getenv(
    "MINIO_ENDPOINT",
    "http://localhost:9000"
)

# Hỗ trợ cả endpoint có và không có http:// hoặc https://
if "://" in MINIO_ENDPOINT_RAW:
    parsed_endpoint = urlparse(MINIO_ENDPOINT_RAW)
    MINIO_ENDPOINT = parsed_endpoint.netloc
    MINIO_SECURE = parsed_endpoint.scheme == "https"
else:
    MINIO_ENDPOINT = MINIO_ENDPOINT_RAW
    MINIO_SECURE = False

MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY"
)

MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY"
)

MINIO_BUCKET_BRONZE = os.getenv(
    "MINIO_BUCKET_BRONZE",
    "lakehouse-bronze"
)

MINIO_BUCKET_SILVER = os.getenv(
    "MINIO_BUCKET_SILVER",
    "lakehouse-silver"
)

LOCAL_INPUT = (
    PROJECT_ROOT
    / "collector"
    / "sample_incidents.json"
)

LOCAL_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "silver_incidents"
)

LOCAL_CITIES_CONFIG = PROJECT_ROOT / "config" / "cities_config.json"

TIMEZONE_VN = "Asia/Ho_Chi_Minh"


# =====================================================
# 2. INCIDENT TYPE MAPPING
# =====================================================

from config.constants import INCIDENT_TYPE_MAP as TYPE_MAP


# Thứ tự và tên các trường trong Silver
SILVER_COLUMNS = [
    "city_id",
    "city_name",
    "incident_id",
    "incident_type",
    "type_label",
    "magnitude",
    "delay_seconds",
    "delay_minutes",
    "length_m",
    "length_km",
    "road_from",
    "road_to",
    "description",
    "longitude",
    "latitude",
    "geometry_type",
    "geometry_coordinates",
    "fetched_at_utc",
    "fetched_at_vn",
    "dt"
]


# =====================================================
# 3. LOGGING
# =====================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# =====================================================
# 4. MINIO CLIENT
# =====================================================

def get_minio_client():
    if not MINIO_ACCESS_KEY or not MINIO_SECRET_KEY:
        raise ValueError("MINIO_ACCESS_KEY and MINIO_SECRET_KEY must be configured.")

    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE
    )


# =====================================================
# 5. READ BRONZE JSON
# =====================================================

def read_local_json(input_path):

    input_path = Path(input_path)

    if not input_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy file Bronze: {input_path}"
        )

    with open(input_path, "r", encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError(
            "Cấu trúc Bronze không hợp lệ: dữ liệu gốc phải là JSON object."
        )

    logger.info(
        "Đã đọc Bronze local: %s",
        input_path
    )

    return data


def read_minio_json(object_name):

    client = get_minio_client()

    response = client.get_object(
        MINIO_BUCKET_BRONZE,
        object_name
    )

    try:
        raw_data = response.read()

        data = json.loads(
            raw_data.decode("utf-8")
        )

    finally:
        response.close()
        response.release_conn()

    if not isinstance(data, dict):
        raise ValueError(
            "Cấu trúc Bronze trên MinIO không phải JSON object."
        )

    logger.info(
        "Đã đọc Bronze từ MinIO: %s/%s",
        MINIO_BUCKET_BRONZE,
        object_name
    )

    return data


def read_latest_minio_batch():
    client = get_minio_client()
    utc_today = datetime.now(timezone.utc).date()
    object_pattern = re.compile(r"incidents_([A-Z0-9]+)_(\d{8}_\d{6})\.json$")
    available_objects = {}

    with open(LOCAL_CITIES_CONFIG, "r", encoding="utf-8") as file:
        expected_city_ids = [
            city["city_id"]
            for city in json.load(file)
            if int(city.get("tier", 1)) == 1
        ]

    for city_id in expected_city_ids:
        for day_offset in (1, 0):
            batch_date = utc_today - timedelta(days=day_offset)
            prefix = f"tomtom/incidents/city={city_id}/{batch_date:%Y/%m/%d}/"
            for item in client.list_objects(
                MINIO_BUCKET_BRONZE,
                prefix=prefix,
                recursive=True
            ):
                match = object_pattern.search(item.object_name)
                if match and match.group(1) == city_id:
                    available_objects.setdefault(match.group(2), {})[city_id] = item.object_name

    if not available_objects:
        raise FileNotFoundError(
            f"No MinIO incident batches found for {utc_today} or the previous day "
            f"in {MINIO_BUCKET_BRONZE}."
        )

    latest_batch = max(available_objects)
    selected_objects = available_objects[latest_batch]
    missing_cities = sorted(set(expected_city_ids) - set(selected_objects))
    if missing_cities:
        raise FileNotFoundError(
            f"Latest MinIO incident batch {latest_batch} is missing cities: "
            f"{', '.join(missing_cities)}"
        )

    logger.info(
        "Reading latest MinIO incident batch %s for cities %s",
        latest_batch,
        ", ".join(expected_city_ids)
    )
    return {
        city_id: read_minio_json(selected_objects[city_id])
        for city_id in expected_city_ids
    }


# =====================================================
# 6. DATA CONVERSION HELPERS
# =====================================================

def to_numeric(value):

    if value is None:
        return None

    result = pd.to_numeric(
        value,
        errors="coerce"
    )

    if pd.isna(result):
        return None

    result = float(result)

    if not math.isfinite(result):
        return None

    return result


def to_integer(value):

    numeric_value = to_numeric(value)

    if numeric_value is None:
        return None

    return int(numeric_value)


def get_coordinates(incident):

    # Ưu tiên tọa độ đã được chuẩn hóa từ Collector.
    longitude = incident.get("longitude")
    latitude = incident.get("latitude")

    if longitude is not None and latitude is not None:
        return longitude, latitude

    # Nếu chưa có, đọc từ geometry gốc.
    geometry = incident.get("geometry") or {}

    coordinates = (
        incident.get("geometry_coordinates")
        or geometry.get("coordinates")
    )

    geometry_type = (
        incident.get("geometry_type")
        or geometry.get("type")
    )

    if not coordinates:
        return None, None

    try:

        if geometry_type == "Point":
            return coordinates[0], coordinates[1]

        if geometry_type == "LineString":
            return coordinates[0][0], coordinates[0][1]

    except (TypeError, IndexError, KeyError):
        logger.warning(
            "Không thể đọc tọa độ của incident: %s",
            incident.get("incident_id")
        )

    return None, None


# =====================================================
# 7. TRANSFORM BRONZE TO SILVER
# =====================================================

def process_incidents(data):
    if not isinstance(data, dict):
        raise ValueError("Cấu trúc Bronze không hợp lệ.")

    # Hỗ trợ cả file đơn thành phố hoặc file tổng hợp đa thành phố
    if "metadata" in data and "incidents" in data:
        city_payloads = [data]
    else:
        city_payloads = [v for v in data.values() if isinstance(v, dict) and "incidents" in v]

    all_records = []

    for payload in city_payloads:
        metadata = payload.get("metadata") or {}
        incidents = payload.get("incidents") or []

        if not isinstance(incidents, list):
            raise ValueError("Trường incidents phải là danh sách.")

        if not incidents:
            logger.warning("Không có incident trong payload này.")
            continue

        fetched_at = metadata.get("ingestion_timestamp_utc")
        if not fetched_at:
            logger.warning("Thiếu ingestion_timestamp_utc.")
            continue

        fetched_at_utc = pd.to_datetime(fetched_at, utc=True, errors="coerce")
        if pd.isna(fetched_at_utc):
            logger.warning("Thời gian thu thập không hợp lệ: %s", fetched_at)
            continue

        fetched_at_vn = fetched_at_utc.tz_convert(TIMEZONE_VN)
        dt_value = fetched_at_vn.strftime("%Y-%m-%d")

        city_id = metadata.get("city_id") or "HAN"
        city_name = metadata.get("city_name") or "Hà Nội"

        for incident in incidents:
            if not isinstance(incident, dict):
                continue

            incident_id = incident.get("incident_id")
            if incident_id is None or str(incident_id).strip() == "":
                continue
            incident_id = str(incident_id).strip()

            delay_seconds = to_integer(incident.get("delay_seconds"))
            length_m = to_numeric(incident.get("length_m"))
            incident_type = to_integer(incident.get("incident_type"))
            magnitude = to_integer(incident.get("magnitude"))

            if delay_seconds is not None and delay_seconds < 0:
                continue

            type_label = TYPE_MAP.get(incident_type, "Unknown") if incident_type is not None else "Unknown"
            delay_minutes = delay_seconds / 60 if delay_seconds is not None else None
            length_km = length_m / 1000 if length_m is not None else None

            longitude, latitude = get_coordinates(incident)
            longitude = to_numeric(longitude)
            latitude = to_numeric(latitude)

            geometry_coordinates = incident.get("geometry_coordinates")

            all_records.append({
                "city_id": incident.get("city_id") or city_id,
                "city_name": incident.get("city_name") or city_name,
                "incident_id": incident_id,
                "incident_type": incident_type,
                "type_label": type_label,
                "magnitude": magnitude,
                "delay_seconds": delay_seconds,
                "delay_minutes": delay_minutes,
                "length_m": length_m,
                "length_km": length_km,
                "road_from": incident.get("road_from"),
                "road_to": incident.get("road_to"),
                "description": incident.get("description"),
                "longitude": longitude,
                "latitude": latitude,
                "geometry_type": incident.get("geometry_type"),
                "geometry_coordinates": json.dumps(geometry_coordinates) if geometry_coordinates is not None else None,
                "fetched_at_utc": fetched_at_utc,
                "fetched_at_vn": fetched_at_vn,
                "dt": dt_value
            })

    if not all_records:
        logger.warning("Không có incident hợp lệ sau khi xử lý.")
        return pd.DataFrame(columns=SILVER_COLUMNS)

    df = pd.DataFrame(all_records)

    before_dedup = len(df)
    df = df.drop_duplicates(subset=["city_id", "incident_id", "fetched_at_utc"], keep="last")
    logger.info("Số bản ghi trùng đã loại bỏ: %s", before_dedup - len(df))

    integer_columns = [
        "incident_type",
        "magnitude",
        "delay_seconds"
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("Int64")

    double_columns = [
        "delay_minutes",
        "length_m",
        "length_km",
        "longitude",
        "latitude"
    ]
    for column in double_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("float64")

    string_columns = [
        "city_id",
        "city_name",
        "incident_id",
        "type_label",
        "road_from",
        "road_to",
        "description",
        "geometry_type",
        "geometry_coordinates",
        "dt"
    ]
    for column in string_columns:
        df[column] = df[column].astype("string")

    logger.info(f"Số incident hợp lệ sau xử lý: {len(df)}")
    return df[SILVER_COLUMNS]
# =====================================================
# 8. SAVE SILVER PARQUET
# =====================================================

def save_silver_parquet(
    df,
    output_dir=LOCAL_OUTPUT
):

    output_dir = Path(output_dir)

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    if df.empty:

        logger.warning(
            "Không có dữ liệu. Không tạo Parquet."
        )

        return []

    batch_timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d_%H%M%S_%f")

    generated_files = []

    # Ghi Parquet theo partition dt.
    for dt_value, partition_df in df.groupby(
        "dt",
        dropna=False
    ):

        if pd.isna(dt_value):
            continue

        partition_dir = (
            output_dir
            / f"dt={dt_value}"
        )

        partition_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        file_path = (
            partition_dir
            / f"incidents_{dt_value}.parquet"
        )

        # Merge deduplicate nếu đã có file Parquet của partition trong ngày
        if file_path.exists():
            try:
                existing_df = pd.read_parquet(file_path)
                combined_df = pd.concat([existing_df, partition_df], ignore_index=True)
                partition_df = combined_df.drop_duplicates(
                    subset=["city_id", "incident_id", "fetched_at_utc"],
                    keep="last"
                )
            except Exception as e:
                logger.warning("Không thể đọc file Parquet hiện có để merge (%s): %s", file_path, e)

        partition_df.to_parquet(
            file_path,
            engine="pyarrow",
            compression="snappy",
            index=False
        )

        generated_files.append(file_path)

        logger.info(
            "Đã tạo Parquet: %s",
            file_path
        )

    return generated_files


# =====================================================
# 9. UPLOAD SILVER TO MINIO
# =====================================================

def upload_silver_to_minio(
    generated_files,
    output_dir=LOCAL_OUTPUT
):

    if not generated_files:

        logger.warning(
            "Không có file Parquet để upload."
        )

        return

    client = get_minio_client()

    if not client.bucket_exists(MINIO_BUCKET_SILVER):

        client.make_bucket(
            MINIO_BUCKET_SILVER
        )

        logger.info(
            "Đã tạo bucket: %s",
            MINIO_BUCKET_SILVER
        )

    output_dir = Path(output_dir)

    uploaded_count = 0

    for file_path in generated_files:

        file_path = Path(file_path)

        if not file_path.exists():
            raise FileNotFoundError(
                f"Không tìm thấy file Parquet: {file_path}"
            )

        relative_path = file_path.relative_to(
            output_dir
        )

        object_name = (
            "incidents/"
            + relative_path.as_posix()
        )

        client.fput_object(
            MINIO_BUCKET_SILVER,
            object_name,
            str(file_path),
            content_type="application/octet-stream"
        )

        uploaded_count += 1

        logger.info(
            "Đã upload Silver: %s/%s",
            MINIO_BUCKET_SILVER,
            object_name
        )

    logger.info(
        "Tổng số file Parquet đã upload: %s",
        uploaded_count
    )


# =====================================================
# 10. MAIN PIPELINE
# =====================================================

def run_silver_pipeline(
    input_path=LOCAL_INPUT,
    minio_object=None,
    latest_minio_batch=False,
    output_dir=LOCAL_OUTPUT,
    upload=True
):

    logger.info(
        "========== BRONZE TO SILVER INCIDENT =========="
    )

    # -------------------------------------------------
    # 1. Read Bronze
    # -------------------------------------------------

    if minio_object and latest_minio_batch:
        raise ValueError("Use either minio_object or latest_minio_batch, not both.")

    if latest_minio_batch:
        bronze_data = read_latest_minio_batch()

    elif minio_object:

        bronze_data = read_minio_json(
            minio_object
        )

    else:

        bronze_data = read_local_json(
            input_path
        )

    # -------------------------------------------------
    # 2. Transform Bronze to Silver
    # -------------------------------------------------

    silver_df = process_incidents(
        bronze_data
    )

    if silver_df.empty:

        logger.warning(
            "Pipeline kết thúc: không có dữ liệu hợp lệ."
        )

        return silver_df

    # -------------------------------------------------
    # 3. Save local Parquet
    # -------------------------------------------------

    generated_files = save_silver_parquet(
        silver_df,
        output_dir
    )

    # -------------------------------------------------
    # 4. Upload to MinIO
    # -------------------------------------------------

    if upload:

        upload_silver_to_minio(
            generated_files,
            output_dir
        )

    logger.info(
        "Bronze to Silver Incident hoàn tất."
    )

    logger.info(
        "Tổng số dòng Silver: %s",
        len(silver_df)
    )

    logger.info(
        "Tổng số file Parquet: %s",
        len(generated_files)
    )

    return silver_df


# =====================================================
# 11. COMMAND LINE
# =====================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Bronze to Silver Incident Pipeline"
    )

    parser.add_argument(
        "--input",
        default=str(LOCAL_INPUT),
        help="Đường dẫn JSON Bronze local"
    )

    parser.add_argument(
        "--minio-object",
        default=None,
        help="Đọc trực tiếp JSON object từ MinIO Bronze"
    )

    parser.add_argument(
        "--latest-minio-batch",
        action="store_true",
        help="Đọc batch incidents mới nhất hôm nay hoặc ngày UTC trước đó từ MinIO cho mọi thành phố"
    )

    parser.add_argument(
        "--output",
        default=str(LOCAL_OUTPUT),
        help="Thư mục lưu Parquet Silver"
    )

    parser.add_argument(
        "--no-upload",
        action="store_true",
        help="Chỉ lưu Parquet local, không upload MinIO"
    )

    args = parser.parse_args()

    run_silver_pipeline(
        input_path=args.input,
        minio_object=args.minio_object,
        latest_minio_batch=args.latest_minio_batch,
        output_dir=args.output,
        upload=not args.no_upload
    )
