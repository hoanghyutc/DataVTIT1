import os
from pathlib import Path
import clickhouse_connect
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "Customer")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123")

MINIO_S3_URL = os.getenv(
    "MINIO_BUCKET_URL_UPLOAD",
    "http://minio:9000/data-pipeline/datasets/NewData/data.parquet",
)
MINIO_ACCESS_KEY = os.getenv("ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "admin"))
MINIO_SECRET_KEY = os.getenv("SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", "minio123"))


def load_parquet_from_minio() -> None:
    """Khởi tạo database/bảng mã hóa trên ClickHouse và nạp dữ liệu từ MinIO bằng s3()."""
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    client.command(f"CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DB}")

    create_raw_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DB}.customer_data (
        order_id String,
        order_status String,
        order_date_time DateTime,
        customer_id String,
        customer_phone String,
        customer_gender String,
        customer_age String,
        postal_code String,
        device_agent String,
        product_id String,
        product_name String,
        product_category String,
        quantity Int32,
        is_discount_applied UInt8,
        reward_points String,
        shipping_fee Float64,
        total_line_amount Float64,
        payment_method String,
        shipping_carrier String,
        delivery_date_time DateTime,
        stored_at DateTime('Asia/Ho_Chi_Minh')
    ) ENGINE = MergeTree()
    ORDER BY (stored_at, order_id, product_id)
    """
    client.command(create_raw_table_sql)
    print(f"[*] Đã sẵn sàng bảng dữ liệu mã hóa: {CLICKHOUSE_DB}.customer_data")

    insert_sql = f"""
    INSERT INTO {CLICKHOUSE_DB}.customer_data
    SELECT
        toString(order_id) AS order_id,
        order_status,
        parseDateTimeBestEffort(order_date_time) AS order_date_time,
        toString(customer_id) AS customer_id,
        customer_phone,
        customer_gender,
        customer_age,
        postal_code,
        device_agent,
        product_id,
        product_name,
        product_category,
        toInt32(quantity) AS quantity,
        toUInt8(is_discount_applied) AS is_discount_applied,
        reward_points,
        toFloat64(shipping_fee) AS shipping_fee,
        toFloat64(total_line_amount) AS total_line_amount,
        payment_method,
        shipping_carrier,
        parseDateTimeBestEffort(delivery_date_time) AS delivery_date_time,
        now('Asia/Ho_Chi_Minh') AS stored_at
    FROM s3(
        '{MINIO_S3_URL}',
        '{MINIO_ACCESS_KEY}',
        '{MINIO_SECRET_KEY}',
        'Parquet'
    )
    """
    print(f"[*] Đang nạp Parquet từ MinIO ({MINIO_S3_URL}) vào ClickHouse...")
    client.command(insert_sql)

    total_rows = client.query(f"SELECT count() FROM {CLICKHOUSE_DB}.customer_data").result_rows[0][0]
    print(f"[✓] Nạp thành công! Tổng số dòng hiện có trong {CLICKHOUSE_DB}.customer_data: {total_rows:,}")

    sample_rows = client.query(
        f"SELECT order_id, customer_age, postal_code, reward_points, stored_at "
        f"FROM {CLICKHOUSE_DB}.customer_data LIMIT 3"
    ).result_rows
    print("\n--- MẪU DỮ LIỆU ĐANG LƯU TRONG CLICKHOUSE (ĐÃ MÃ HÓA) ---")
    for row in sample_rows:
        print(f"    order_id={row[0]} | age={row[1][:18]}... | postal={row[2][:18]}... | points={row[3][:18]}... | stored_at={row[4]}")


if __name__ == "__main__":
    load_parquet_from_minio()
