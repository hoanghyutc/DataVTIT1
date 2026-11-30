# 🔐 Data Pipeline Có Mã Hóa Dữ Liệu (Polars · AES-256-GCM · MinIO · ClickHouse · Superset)

Dự án xây dựng một luồng xử lý dữ liệu hoàn chỉnh (**End-to-End Data Pipeline**) từ khâu sinh dữ liệu thương mại điện tử giả lập, mã hóa bảo mật các trường số nguyên nhạy cảm bằng **AES-256-GCM**, lưu trữ dạng **Parquet** trên Data Lake (**MinIO**), nạp vào Data Warehouse (**ClickHouse**) qua hàm `s3()`, giải mã tăng trưởng (**Delta Load**) và trực quan hóa trên **Apache Superset**.

---

## 🎯 1. Mục tiêu & Yêu cầu đáp ứng

- **Mock dữ liệu:** Sinh tập dữ liệu giả lập bằng **Polars + Faker** gồm **20 trường**, trong đó có các trường số nguyên (`Int64`).
- **Mã hóa dữ liệu:** Áp dụng thuật toán **AES-256-GCM** (`pycryptodome`) để mã hóa **3 trường kiểu `int`** (`customer_age`, `postal_code`, `reward_points`) thành chuỗi Base64 trước khi lưu trữ.
- **Lưu trữ Data Lake:** Ghi dữ liệu đã mã hóa ra định dạng **Apache Parquet** và đẩy lên **MinIO** (S3-compatible Object Storage).
- **Nạp dữ liệu OLAP:** Load trực tiếp file Parquet từ MinIO vào **ClickHouse** thông qua hàm bảng `s3()`.
- **Giải mã & Trực quan hóa:** Giải mã có xác thực toàn vẹn dữ liệu để phục vụ phân tích (Sum, Avg, Group By) và dựng **Dashboard trên Apache Superset** khai thác các trường dữ liệu đã mã hóa.

---

## 🏗️ 2. Kiến trúc hệ thống (Architecture)

```mermaid
flowchart LR
    A["1. Polars + Faker<br/>(Mock 20 trường)"] --> B["2. AES-256-GCM<br/>(Mã hóa 3 trường int)"]
    B --> C["3. File Parquet<br/>(Data/Data_mock.parquet)"]
    C -->|boto3 S3 API| D["4. MinIO Data Lake<br/>(bucket: data-pipeline)"]
    D -->|"ClickHouse s3()"| E["5. ClickHouse Raw Table<br/>(Customer.customer_data - Đã mã hóa)"]
    E -->|Delta Decrypt ThreadPool| F["6. ClickHouse Analytics Table<br/>(Customer.customer_data_giai)"]
    F -->|clickhousedb+connect| G["7. Apache Superset<br/>(BI Dashboard)"]
```

### Luồng xử lý chi tiết
1. **Ingestion & Encryption (`mock_data_encryption.py` + `crypto_utils.py`):** Sinh dữ liệu đơn hàng/khách hàng (mặc định `50,000` dòng, tùy chỉnh qua `--rows`), mã hóa đồng thời 3 cột số nguyên bằng **AES-256-GCM** (cấu trúc `12-byte Nonce + 16-byte Auth Tag + Ciphertext`, mã hóa Base64), lưu ra `Data/Data_mock.parquet`.
2. **Data Lake Upload (`upLoadFile.py`):** Tự động kiểm tra/tạo bucket `data-pipeline` trên MinIO và đẩy file Parquet lên đường dẫn `datasets/NewData/data.parquet`.
3. **OLAP Ingestion (`load_clickhouse.py`):** Tạo database `Customer` và bảng `Customer.customer_data` (`MergeTree`), đọc trực tiếp Parquet từ MinIO (`http://minio:9000/data-pipeline/datasets/NewData/data.parquet`) qua hàm `s3()` và gắn timestamp `stored_at`.
4. **Delta Decryption (`decrypt_clickhouse.py`):** Quét các bản ghi mới phát sinh (`stored_at > MAX(stored_at)`), giải mã song song bằng `ThreadPoolExecutor`, ép kiểu lại về `Nullable(Int32)` và nạp theo batch vào `Customer.customer_data_giai` (`ReplacingMergeTree(stored_at)`).
5. **BI Visualization (Apache Superset):** Kết nối ClickHouse qua `clickhouse-connect`, truy vấn dữ liệu từ `Customer.customer_data_giai` để xây dựng các biểu đồ phân tích theo độ tuổi, mã vùng bưu chính và điểm thưởng.

---

## 📂 3. Cấu trúc thư mục

```text
FINAL/
├── .env                        # Biến môi trường dùng chung (MinIO, ClickHouse, Superset, AES Key)
├── .gitignore                  # Loại trừ .env, Data/, file tạm
├── docker-compose.yml          # Dựng stack MinIO + ClickHouse + Apache Superset
├── requirements.txt            # Các thư viện Python cần thiết
├── crypto_utils.py             # Module dùng chung cho mã hóa & giải mã AES-256-GCM
├── mock_data_encryption.py     # Bước 1: Sinh 20 trường với Polars/Faker & mã hóa 3 trường int
├── upLoadFile.py               # Bước 2: Upload file Parquet lên MinIO
├── load_clickhouse.py          # Bước 3: Load dữ liệu từ MinIO vào ClickHouse qua s3()
├── decrypt_clickhouse.py       # Bước 4: Giải mã Delta sang bảng phân tích trên ClickHouse
├── pipeline_all.py             # Script tổng hợp chạy End-to-End cả 4 bước
├── sql/
│   └── clickhouse_pipeline.sql # Bộ câu lệnh SQL mẫu cho ClickHouse & Superset Dashboard
└── Data/                       # Thư mục chứa file Parquet & CSV mẫu sau khi chạy Bước 1
```

---

## 📊 4. Thiết kế Schema & Cơ chế mã hóa

### Danh sách 20 trường dữ liệu
| Nhóm | Tên cột | Kiểu gốc (Polars) | Kiểu lưu MinIO / `customer_data` | Trạng thái bảo mật |
| :--- | :--- | :--- | :--- | :--- |
| **Order** | `order_id`, `order_status`, `order_date_time` | `Int64`, `String`, `String` | `String`, `String`, `DateTime` | Plaintext |
| **Customer** | `customer_id`, `customer_phone`, `customer_gender`, `device_agent` | `Int64`, `String` | `String` | Plaintext |
| **Customer (Encrypted)** | **`customer_age`** | **`Int64`** | **`String` (Base64)** | **🔐 AES-256-GCM** |
| **Customer (Encrypted)** | **`postal_code`** | **`Int64`** | **`String` (Base64)** | **🔐 AES-256-GCM** |
| **Product** | `product_id`, `product_name`, `product_category` | `String` | `String` | Plaintext |
| **Metrics** | `quantity`, `is_discount_applied`, `shipping_fee`, `total_line_amount` | `Int64`, `Boolean` | `Int32`, `UInt8`, `Float64` | Plaintext |
| **Metrics (Encrypted)** | **`reward_points`** | **`Int64`** | **`String` (Base64)** | **🔐 AES-256-GCM** |
| **Logistics** | `payment_method`, `shipping_carrier`, `delivery_date_time` | `String` | `String`, `DateTime` | Plaintext |

### Chi tiết bảo mật AES-256-GCM
- **Khóa bí mật (`AES_SECRET_KEY`):** Dài 256-bit (32 bytes, mã hóa Base64), lưu tập trung trong `.env`.
- **Chế độ GCM (Galois/Counter Mode):** Cung cấp cả tính **bí mật (Confidentiality)** lẫn **toàn vẹn/xác thực (AEAD)**.
- **Định dạng gói tin lưu trữ:** `Base64( Nonce [12 bytes] || Auth Tag [16 bytes] || Ciphertext )`. Mỗi lần mã hóa sinh một `Nonce` ngẫu nhiên bằng `os.urandom(12)` nên cùng một giá trị gốc vẫn cho ra chuỗi mã hóa khác nhau.

---

## 🚀 5. Hướng dẫn cài đặt & Chạy từng bước

### Yêu cầu tiên quyết
- **Docker Desktop** đã cài đặt và đang chạy.
- **Python 3.10+** (khuyến nghị dùng virtual environment).

### Bước 1: Cài đặt thư viện Python
Mở terminal tại thư mục gốc dự án (`FINAL`) và chạy:

```bash
pip install -r requirements.txt
```

### Bước 2: Khởi động hạ tầng Docker (MinIO, ClickHouse, Superset)

```bash
docker compose up -d
```

Kiểm tra trạng thái các container (chờ khoảng 30–60 giây để ClickHouse và Superset khởi tạo xong lần đầu):

```bash
docker compose ps
```

> 💡 `docker-compose.yml` đã tự động cài `clickhouse-connect`, chạy `superset db upgrade`, tạo tài khoản admin và `superset init` bên trong container Superset.

**Thông tin truy cập các dịch vụ:**

| Dịch vụ | URL | Tài khoản | Mật khẩu |
| :--- | :--- | :--- | :--- |
| **MinIO Console** | http://localhost:9001 | `admin` | `minio123` |
| **ClickHouse HTTP** | http://localhost:8123 | `admin` | `clickhouse123` |
| **Apache Superset** | http://localhost:8088 | `admin` | `admin` |

### Bước 3: Chạy Data Pipeline End-to-End

Chạy toàn bộ 4 bước tự động bằng 1 lệnh:

```bash
python pipeline_all.py
```

Các tùy chọn mở rộng:
- Chạy nhanh để test với 10.000 dòng:
  ```bash
  python pipeline_all.py --rows 10000
  ```
- Chạy với 500.000 dòng và làm mới lại bảng giải mã:
  ```bash
  python pipeline_all.py --rows 500000 --full-refresh
  ```

Hoặc bạn có thể chạy **từng bước riêng lẻ** để kiểm tra chi tiết:
```bash
python mock_data_encryption.py --rows 50000   # Bước 1: Sinh & mã hóa Parquet
python upLoadFile.py                         # Bước 2: Đẩy Parquet lên MinIO
python load_clickhouse.py                    # Bước 3: Load từ MinIO vào ClickHouse qua s3()
python decrypt_clickhouse.py                 # Bước 4: Giải mã Delta sang bảng phân tích
```

### Bước 4: Kiểm tra dữ liệu đã mã hóa trên MinIO & ClickHouse
1. Mở **MinIO Console** (http://localhost:9001), đăng nhập `admin` / `minio123`, kiểm tra bucket `data-pipeline` → `datasets/NewData/data.parquet`.
2. Kiểm tra trên ClickHouse (hoặc qua SQL Lab) để thấy bảng gốc `Customer.customer_data` đang lưu chuỗi mã hóa Base64:
   ```sql
   SELECT order_id, customer_age, postal_code, reward_points
   FROM Customer.customer_data
   LIMIT 10;
   ```

### Bước 5: Kết nối ClickHouse & Dựng Dashboard trên Apache Superset
1. Truy cập **http://localhost:8088**, đăng nhập bằng `admin` / `admin`.
2. Vào **Settings → Database Connections → + Database**.
3. Chọn **ClickHouse Connect** (hoặc **Other → ClickHouse**) và nhập chuỗi kết nối SQLAlchemy URI:
   ```text
   clickhousedb+connect://admin:clickhouse123@clickhouse:8123/Customer
   ```
   > ⚠️ Bên trong Docker network, dùng hostname **`clickhouse`** (không dùng `localhost`).
4. Nhấn **Test Connection** → **Connect**.
5. Vào **Datasets → + Dataset**, chọn database `Customer`, schema `Customer`, bảng `customer_data_giai` (hoặc dùng các câu SQL mẫu trong [sql/clickhouse_pipeline.sql](sql/clickhouse_pipeline.sql) tại **SQL Lab** để tạo Virtual Dataset).
6. Vào **Charts → + Chart** và thiết kế Dashboard sử dụng các trường đã mã hóa sau khi giải mã:
   - **KPI Big Number:** Tổng điểm thưởng (`SUM(reward_points)`), độ tuổi trung bình (`AVG(customer_age)`).
   - **Bar / Pie Chart:** Phân bố doanh thu & điểm thưởng trung bình theo nhóm tuổi (`customer_age`).
   - **Bar Chart / Table:** Top 10 khu vực mã bưu chính (`postal_code`) có nhiều đơn hàng & điểm thưởng nhất.
   - **Heatmap / Stacked Bar:** Tương quan `product_category`, `payment_method` và `reward_points`.

---

## 🛠️ 6. Các lệnh quản trị & Xử lý sự cố

```bash
# Xem log của từng service khi khởi động
docker logs minio-app -f
docker logs clickhouse-app -f
docker logs superset-app -f

# Dừng hệ thống (giữ lại dữ liệu trên volumes)
docker compose down

# Dừng và xóa toàn bộ volumes để reset sạch từ đầu
docker compose down -v
```

- **Lỗi không kết nối được MinIO/ClickHouse khi chạy Python:** Đảm bảo Docker Desktop đang chạy và các container đều ở trạng thái `Up` (`docker compose ps`).
- **Superset chưa vào được ngay sau `docker compose up -d`:** Lần đầu khởi động Superset cần khoảng 60 giây để cài driver `clickhouse-connect` và migrate metadata DB; theo dõi tiến trình bằng `docker logs superset-app -f`.
