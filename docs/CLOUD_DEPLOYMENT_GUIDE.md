# Hướng dẫn Vận hành Local (RustFS) & Triển khai Cloud 24/7 (0 đồng)

Tài liệu này hướng dẫn từng bước cách chạy **Vietnam Urban Traffic Data Platform** ở 2 chế độ:
1. **Chế độ 1 — Local Docker với RustFS:** Giữ nguyên kiến trúc Enterprise Lakehouse (`Kafka + Airflow + RustFS S3 + PostgreSQL + dbt + FastAPI/Map4D`) để phát triển và demo bảo vệ đồ án.
2. **Chế độ 2 — Cloud 24/7 Serverless (0 đồng, không cần thẻ tín dụng):** Chạy pipeline thu thập, xử lý và phục vụ bản đồ 24/7 bằng **GitHub Actions + Cloudflare R2 + Neon/Supabase Postgres + Hugging Face Spaces (hoặc Render)**.

---

## Phần 1: Chế độ 1 — Chạy Local Docker với RustFS (Thay thế MinIO đã Archived)

Từ Phase 2, dự án thay thế image `alpine/minio` bằng **RustFS** (`rustfs/rustfs`) và chuẩn hóa toàn bộ code sang thư viện `boto3` (S3 API chuẩn).

### 1.1. Chuẩn bị file `.env` ở thư mục gốc

- Đảm bảo bạn chỉ dùng **1 file `.env` duy nhất tại thư mục gốc** (tham khảo mẫu trong `.env.example`, tuyệt đối không commit `.env` lên Git).
- **Tương thích ngược `MINIO_*` → `S3_*`:**
  - Nếu file `.env` hiện tại của bạn đang dùng các biến `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET_BRONZE`, `MINIO_BUCKET_SILVER`, hệ thống **vẫn tự động fallback** nên bạn không bắt buộc phải sửa ngay khi chạy Local.
  - Khuyến nghị cập nhật dần sang bộ biến chuẩn S3 mới trong `.env`:
    ```env
    S3_ENDPOINT_URL=http://localhost:9000
    S3_ACCESS_KEY_ID=<tên_đăng_nhập_rustfs_của_bạn>
    S3_SECRET_ACCESS_KEY=<mật_khẩu_mạnh_của_bạn>
    S3_REGION=us-east-1
    S3_BUCKET_BRONZE=lakehouse-bronze
    S3_BUCKET_SILVER=lakehouse-silver
    S3_AUTO_CREATE_BUCKET=true
    ```

### 1.2. Khởi chạy toàn bộ stack Docker

Chạy lệnh sau tại thư mục gốc của dự án:

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d --build
```

Sau khi các container ở trạng thái `healthy` / `running`, bạn truy cập các giao diện tại:

| Dịch vụ | Địa chỉ Local | Mục đích |
| :--- | :--- | :--- |
| **Traffic GIS Dashboard (FastAPI + Map4D)** | `http://localhost:8000` | Xem bản đồ kẹt xe 63 tỉnh/thành, kiểm tra `/api/health` (liveness) & `/api/health/db` (readiness) |
| **Apache Airflow Web UI** | `http://localhost:8080` | Giám sát DAG `traffic_data_platform_pipeline` |
| **RustFS Web Console** | `http://localhost:9001` | Xem bucket `lakehouse-bronze` (JSON) và `lakehouse-silver` (Parquet) |
| **RustFS S3 API & Healthcheck** | `http://localhost:9000` (`/health/ready`) | Endpoint S3 cho `boto3` (`http://rustfs:9000` bên trong Docker) |

---

## Phần 2: Chế độ 2 — Triển khai Cloud 24/7 (0 đồng, Không cần Thẻ Tín Dụng)

### Bước 1: Tạo Cloudflare R2 (Object Storage 10 GB Free, 0đ Egress)

1. Đăng ký/đăng nhập tài khoản **Cloudflare** (gói R2 Free cung cấp **10 GB lưu trữ/tháng**, **1 triệu Class A operations/tháng**, **10 triệu Class B operations/tháng** và **0đ băng thông egress**).
2. Vào menu **R2 Object Storage → Create bucket**, tạo sẵn 2 bucket:
   - `lakehouse-bronze`
   - `lakehouse-silver`
3. Vào **R2 → Overview → Manage R2 API Tokens → Create API token**:
   - **Permissions:** chọn **Object Read & Write**.
   - **Specify bucket(s):** chọn áp dụng cho `lakehouse-bronze` và `lakehouse-silver` (hoặc toàn bộ R2 buckets).
   - Lưu lại **Access Key ID**, **Secret Access Key** và **Jurisdiction-specific Endpoint** dạng:
     ```text
     https://<ACCOUNT_ID>.r2.cloudflarestorage.com
     ```
   - Giá trị Region dùng cho R2 là `auto` (`S3_REGION=auto`).
4. **Cài đặt Object Lifecycle Rule (tránh tràn 10 GB sau nhiều tháng):**
   - Mở bucket `lakehouse-bronze` → tab **Settings** → mục **Object lifecycle rules → Add rule**.
   - Đặt quy tắc **Delete objects** sau **90 days** (dữ liệu Silver Parquet ở `lakehouse-silver` vẫn được giữ dài hạn vì kích thước rất nhỏ).

---

### Bước 2: Tạo Neon Postgres (hoặc Supabase — 500 MB Free)

1. Đăng nhập **Neon** (`neon.tech` — khuyên dùng vì không tự pause vĩnh viễn như một số free tier khác, hỗ trợ scale-to-zero tự đánh thức) hoặc **Supabase** bằng tài khoản GitHub.
2. Tạo Project mới (chọn region gần Việt Nam nhất, ví dụ **Singapore `aws-ap-southeast-1`**).
3. Copy chuỗi kết nối **Connection String** (`DATABASE_URL`), đảm bảo có tham số `?sslmode=require`, dạng:
   ```text
   postgresql://<user>:<password>@<host>/<dbname>?sslmode=require
   ```
4. **Hiểu cơ chế Retention 7 ngày (`RETENTION_DAYS=7`) & Bảng Lifecycle / Thời tiết / ML Vĩnh viễn:**
   - Dữ liệu snapshot chi tiết (`stg_traffic_incidents`, `fact_traffic_incidents`, `stg_traffic_flow`, `fact_traffic_flow_15min`, `stg_weather_observations`) tăng nhanh theo chu kỳ 5–30 phút, nếu lưu vô hạn sẽ chạm ngưỡng 500 MB Free trong vài tuần.
   - Script `spark/jobs/prune_old_snapshots.py` (kết hợp `VACUUM ANALYZE`) sẽ tự động xóa bản ghi chi tiết cũ hơn `RETENTION_DAYS=7` ngày (luôn giữ lại snapshot mới nhất của mỗi tỉnh/điểm đo) và giữ `pred_traffic_forecast` trong `2 ngày` gần nhất.
   - Các bảng tổng hợp Gold vĩnh viễn gồm `fact_incident_lifecycle` (mô hình SCD Type 2 theo dõi `first_seen_utc`, `last_seen_utc`, `duration_minutes`, chỉ số **MTTC**), `agg_hourly_incident_summary`, `fact_hourly_traffic_summary`, `fact_weather_hourly`, `mart_traffic_weather_features` và `ml_model_metrics` **không bao giờ bị xóa**, giúp giữ nguyên dữ liệu lịch sử dài hạn và huấn luyện ML mà tổng dung lượng DB luôn duy trì an toàn `< 250 MB`.

---

### Bước 3: Cấu hình GitHub Actions Chạy Pipeline 24/7

1. **Kiểm tra `.gitignore` trước khi đẩy code lên GitHub:**
   - Đảm bảo `.gitignore` đã loại trừ `.env`, `docker/.env`, `data/`, `airflow/logs/`, `dbt/target/`, `dbt/logs/`, `__pycache__/`.
   - Tuyệt đối không commit file `.env` chứa API key thật lên repository.
2. **Khai báo Repository Secrets:**
   - Trên GitHub, vào **Settings → Secrets and variables → Actions → New repository secret** và thêm các biến sau:

| Tên Secret | Bắt buộc | Giá trị / Nguồn lấy |
| :--- | :--- | :--- |
| `TOMTOM_API_KEY` | Có | API key từ TomTom Developer Portal |
| `OPENWEATHER_API_KEY` | Khuyên dùng | API key từ OpenWeatherMap (gói 2.5 Free: 60 calls/phút, 1M calls/tháng — dùng cho Weather 63 tỉnh & ML Forecast) |
| `DATABASE_URL` | Có | Connection string Neon/Supabase (`postgresql://...?sslmode=require`) |
| `S3_ENDPOINT_URL` | Có | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` từ Cloudflare R2 |
| `S3_ACCESS_KEY_ID` | Có | Access Key ID của R2 API Token |
| `S3_SECRET_ACCESS_KEY` | Có | Secret Access Key của R2 API Token |

   **Cách thêm `OPENWEATHER_API_KEY` trên GitHub Actions:** Vào **Settings → Secrets and variables → Actions → New repository secret**, nhập Name = `OPENWEATHER_API_KEY`, Secret = khóa OpenWeatherMap của bạn (tạo khóa mới nếu cần) rồi bấm **Add secret**. *(Nếu chưa cấu hình `OPENWEATHER_API_KEY`, pipeline giao thông vẫn chạy bình thường và tự bỏ qua bước thời tiết mà không báo lỗi.)*

   *(Các biến khác như `S3_REGION=auto`, `S3_BUCKET_BRONZE=lakehouse-bronze`, `S3_BUCKET_SILVER=lakehouse-silver`, `S3_AUTO_CREATE_BUCKET=false`, `POSTGRES_SSLMODE=require`, `RETENTION_DAYS=7` đã có giá trị mặc định trong `.github/workflows/cloud_pipeline.yml`.)*

3. **Chọn lịch chạy phù hợp với Public Repo vs Private Repo:**

| Loại Repository | Giới hạn GitHub Actions Free | Cấu hình `cron` trong `.github/workflows/cloud_pipeline.yml` | Nhịp chạy & Quota |
| :--- | :--- | :--- | :--- |
| **Public Repo** *(Khuyến nghị)* | **Không giới hạn** phút miễn phí | Giữ nguyên mặc định: `3,8,13,18,23,28,33,38,43,48,53,58 * * * *` | Incidents 5 phút ban ngày / 30 phút ban đêm; Flow 15 phút ban ngày / 30 phút ban đêm → **1,746 TomTom req/ngày** (< 2,500) |
| **Private Repo** | Giới hạn **2,000 phút/tháng** | Đổi sang: `3,18,33,48 * * * *` (chạy mỗi 15 phút) | `96 lần/ngày × 30 ngày × ~0.5 phút ≈ 1,440 phút/tháng` (**nằm an toàn dưới 2,000 phút**) |

   *(Mẹo: Nếu giữ Private repo nhưng chạy mỗi 5 phút (`288 lần/ngày`), tổng thời gian có thể lên ~4,320 phút/tháng và làm hết quota giữa tháng — vì vậy bắt buộc phải chọn **Public Repo + Secrets** hoặc giảm cron về **15 phút** trên Private Repo.)*

4. **Chạy thử lần đầu (`mode: full`) — Khởi tạo Giao thông + Thời tiết + Dự báo ML:**
   - Vào tab **Actions** trên GitHub → chọn workflow **Cloud Traffic Data Pipeline** → bấm **Run workflow**.
   - Tại mục `mode`, chọn **`full`** (workflow dùng `requirements-cloud.txt` có `scikit-learn`/`joblib` và gọi `scripts/run_cloud_pipeline.py --mode full`; hỗ trợ các mode `auto`, `full`, `incidents`, `flow`, `weather`, `ml`, `prune` cùng tùy chọn `--skip-dbt`, `--dry-run`) rồi bấm **Run workflow**.
   - Chế độ `full` sẽ đồng bộ đủ **63 tỉnh/thành** (`3` Tier 1 + `60` Tier 2) vào `dim_city`, thu thập Incidents + Flow + **Weather 63 tỉnh** lên R2/Neon, chạy `dbt run` khởi tạo đầy đủ bảng Gold (gồm `fact_incident_lifecycle`, `fact_weather_hourly`, `mart_traffic_weather_features`), và chạy `ml/train_and_forecast.py` tạo dự báo `+1h..+3h` đầu tiên trong `pred_traffic_forecast`.
   - Ở chế độ `auto`, `scripts/run_cloud_pipeline.py` dùng **DB watermark** (`pipeline_maintenance_log` + timestamp của 3 đô thị Tier 1 + `last_weather_utc`) thay vì khớp cứng phút đồng hồ, giúp không bao giờ bỏ lỡ lượt Flow 15 phút, Weather/ML 30 phút, ML Retrain 1 lần/ngày (`>= 03:00 VN`) hay lượt Prune hằng ngày dù GitHub Actions bị cron jitter. Ngoài ra, backend Web còn có `TIER1_STALE_FALLBACK_MINUTES=15` và `WEATHER_CACHE_TTL_MINUTES=30` để tự lấy dữ liệu live khi cần.

---

### Bước 4: Deploy Web Dashboard (FastAPI + Map4D)

#### Phương án 1 (Khuyến nghị): Hugging Face Spaces (Docker SDK — 2 vCPU / 16 GB RAM, 48h mới sleep)

1. Đăng nhập **Hugging Face** (`huggingface.co`) → bấm **New Space**:
   - **Space name:** ví dụ `urban-traffic-intelligence`
   - **Space SDK:** chọn **Docker** (chọn template **Blank**).
   - **Hardware:** `CPU basic` (2 vCPU, 16 GB RAM — Miễn phí).
2. Chuẩn bị file chạy trên Space:
   - Sử dụng `README.md` mẫu tại `deploy/huggingface/README.md` (chứa YAML frontmatter `title: Urban Traffic Intelligence`, `sdk: docker`, `app_port: 8000`, `pinned: false`) đặt ở root của Space repository.
   - Đẩy mã nguồn gồm `web/`, `config/` và `web/Dockerfile` (đã cấu hình bind `${PORT:-8000}`, đổi tên hoặc trỏ Dockerfile về root `Dockerfile` nếu push trực tiếp lên repo HF Space).
3. Vào tab **Settings → Variables and secrets** trên Space, thêm các **Secrets / Variables** sau:
   - `DATABASE_URL`: chuỗi kết nối Neon/Supabase (`postgresql://...?sslmode=require`)
   - `POSTGRES_SSLMODE`: `require`
   - `MAP4D_API_KEY`: API key Map4D của bạn
   - `MAP4D_SDK_VERSION`: `2.4`
   - `TOMTOM_API_KEY`: TomTom API key (dùng cho tra cứu On-Demand 60 tỉnh Tier 2 & fallback Tier 1)
   - `OPENWEATHER_API_KEY`: OpenWeatherMap API key (tùy chọn — dùng cho cache thời tiết On-Demand 30 phút ở chip bản đồ)
   - `WEATHER_CACHE_TTL_MINUTES`: `30`
   - `ON_DEMAND_CACHE_TTL_MINUTES`: `10`
   - `ON_DEMAND_DAILY_LIMIT`: `300` (giới hạn số lượt gọi TomTom On-Demand/ngày lưu trong Postgres để bảo vệ hạn mức 2,500 req/ngày)
   - `TIER1_STALE_FALLBACK_MINUTES`: `15` (tự động fetch live cho `HAN`/`DAD`/`SGN` nếu snapshot DB cũ hơn 15 phút)
   - `CORS_ALLOW_ORIGINS`: URL của Space (ví dụ `https://<username>-urban-traffic-intelligence.hf.space`), hoặc để trống nếu chỉ dùng same-origin.
4. Sau khi build xong, kiểm tra:
   - `https://<space-url>/api/health` → trả về `{"status": "healthy", "service": "traffic-web-backend"}` (liveness không chạm DB, giúp Neon auto-suspend đúng hạn sau 5 phút không đốt quá 100 CU-hours/tháng).
   - `https://<space-url>/api/health/db` → trả về `{"status": "healthy", "service": "traffic-web-backend", "database": "connected"}` (kiểm tra kết nối Neon thật).
   - `https://<space-url>/api/weather-forecast?city_id=HAN` → trả về thời tiết hiện tại + dự báo ML `+1h..+3h`.
   - `https://<space-url>/` → hiển thị bản đồ Map4D 63 tỉnh/thành + Weather Chip + Tab Phân tích 2×2 & MTTC + đường dự báo ML từ Neon Postgres.

#### Phương án 2 (Dự phòng): Render Web Service (Free Plan)

1. Đăng nhập **Render** (`render.com`), kết nối với GitHub repo của bạn.
2. Chọn **New → Blueprint** và trỏ tới file `render.yaml` ở thư mục gốc (hoặc tạo **Web Service** chọn Runtime **Docker**, Dockerfile Path `./web/Dockerfile`, Health Check Path `/api/health`).
3. **Thêm biến môi trường & `OPENWEATHER_API_KEY` trên Render:** Vào **Render Dashboard → Service (`urban-traffic-intelligence`) → Environment → Add Environment Variable** để điền các Secrets (`sync: false`) và kiểm tra biến cấu hình:
   - Secrets (`sync: false`): `DATABASE_URL`, `MAP4D_API_KEY`, `TOMTOM_API_KEY`, `OPENWEATHER_API_KEY`, `CORS_ALLOW_ORIGINS`.
   - Config mặc định: `POSTGRES_SSLMODE=require`, `MAP4D_SDK_VERSION=2.4`, `ON_DEMAND_CACHE_TTL_MINUTES=10`, `ON_DEMAND_DAILY_LIMIT=300`, `TIER1_STALE_FALLBACK_MINUTES=15`, `WEATHER_CACHE_TTL_MINUTES=30`.
   - Lưu ý: Render Web App **không cài `scikit-learn`**, chỉ đọc kết quả đã dự báo sẵn từ Postgres để luôn vừa gọn trong 512 MB RAM miễn phí.
4. **Chống sleep sau 15 phút (tùy chọn cho tuần bảo vệ):**
   - Tạo tài khoản miễn phí tại **UptimeRobot** (`uptimerobot.com`).
   - Thêm monitor HTTP(s) trỏ tới `https://<app-name>.onrender.com/api/health` (chỉ dùng `/api/health` không dùng `/api/health/db` để tránh đánh thức Neon liên tục!) với chu kỳ **10 phút**.

---

### Bước 5: Bảo mật Map4D API Key (Domain Restriction)

Vì `MAP4D_API_KEY` được trình duyệt tải qua `/api/map-config` để render SDK bản đồ phía client, bạn **bắt buộc phải giới hạn domain sử dụng key**:

1. Đăng nhập trang quản trị **Map4D Developer Console**.
2. Mở phần quản lý **API Key / Security / Domain Restriction**.
3. Chỉ cho phép các origin/domain hợp lệ của dự án:
   - Local development: `http://localhost:8000/*`, `http://127.0.0.1:8000/*`
   - Cloud production: `https://<ten-space-cua-ban>.hf.space/*` và/hoặc `https://<ten-app-cua-ban>.onrender.com/*`
4. Lưu cấu hình và mở tab Incognito kiểm tra bản đồ vẫn load bình thường trên domain thật.

---

## Phần 3: Checklist Kiểm tra & Xử lý Lỗi Thường gặp

### Checklist Xác nhận Hoàn tất
- [ ] Local Docker (`docker compose --env-file .env -f docker/docker-compose.yml up -d --build`) lên đủ container, RustFS console mở được ở `http://localhost:9001`.
- [ ] Cloudflare R2 đã có 2 bucket `lakehouse-bronze`, `lakehouse-silver` và Lifecycle Rule 90 ngày.
- [ ] GitHub Actions chạy `Run workflow (mode: full)` thành công xanh toàn bộ bước (collect → R2 → Postgres → dbt).
- [ ] Dung lượng Neon/Supabase Postgres duy trì ổn định `< 250 MB` nhờ `RETENTION_DAYS=7`.
- [ ] Web Dashboard trên Hugging Face Spaces (hoặc Render) trả `/api/health` HTTP `200` (liveness) & `/api/health/db` HTTP `200` (`connected`), và render bản đồ Map4D 63 tỉnh/thành chuẩn chủ quyền Việt Nam.

### Xử lý Sự cố Thường gặp (Troubleshooting)

| Lỗi / Hiện tượng | Nguyên nhân gốc | Cách khắc phục |
| :--- | :--- | :--- |
| **`403 AccessDenied` khi gọi R2 (`head_bucket` / `create_bucket`)** | `S3_AUTO_CREATE_BUCKET=true` nhưng R2 API Token chỉ cấp quyền **Object Read & Write** (không có quyền tạo/quản trị bucket). | Đặt `S3_AUTO_CREATE_BUCKET=false` trên GitHub Actions/Cloud và tạo sẵn 2 bucket `lakehouse-bronze`, `lakehouse-silver` trên giao diện Cloudflare R2. |
| **Lỗi kết nối SSL hoặc timeout lần đầu với Neon Postgres** | Thiếu `?sslmode=require` hoặc Neon compute đang ở trạng thái ngủ (scale-to-zero) cần 1–3 giây để khởi động lại. | Đảm bảo `DATABASE_URL` có `?sslmode=require` và set `POSTGRES_SSLMODE=require`. Thử refresh lại sau 3 giây khi wake up. |
| **GitHub Actions không chạy đúng phút `:03`, `:08`...** | **GitHub Actions cron jitter:** Vào giờ cao điểm UTC, GitHub queue có thể trễ từ 3–15 phút. | Đây là hành vi bình thường của GitHub Free runner; workflow đã đặt lệch phút (`3,8,13...`) để giảm trùng giờ cao điểm. Nếu cần trigger thủ công ngay lập tức, dùng **Run workflow**. |
| **Web báo lỗi thiếu bảng `dim_city` hoặc `fact_traffic_incidents` khi mới deploy** | Web App đã chạy nhưng database Neon trống vì pipeline chưa chạy lần đầu. | Chạy GitHub Actions **Run workflow** với `mode: full` ít nhất 1 lần trước khi truy cập dashboard để tạo bảng dimension, staging và Gold marts. |
