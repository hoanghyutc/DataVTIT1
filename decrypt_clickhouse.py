import argparse
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import clickhouse_connect
from dotenv import load_dotenv

from crypto_utils import AES256Cipher

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "Customer")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123")

CIPHER_TOOL = AES256Cipher()

SELECT_FIELDS = """
    order_id, order_status, order_date_time, customer_id, customer_phone,
    customer_gender, customer_age, postal_code, device_agent, product_id,
    product_name, product_category, quantity, is_discount_applied, reward_points,
    shipping_fee, total_line_amount, payment_method, shipping_carrier, delivery_date_time, stored_at
"""

COLUMN_NAMES = [
    "order_id", "order_status", "order_date_time", "customer_id", "customer_phone",
    "customer_gender", "customer_age", "postal_code", "device_agent", "product_id",
    "product_name", "product_category", "quantity", "is_discount_applied", "reward_points",
    "shipping_fee", "total_line_amount", "payment_method", "shipping_carrier", "delivery_date_time", "stored_at",
]


def _parse_optional_int(value_str: str) -> int | None:
    if not value_str:
        return None
    try:
        return int(value_str)
    except ValueError:
        return None


def process_single_row(row) -> tuple[bool, list]:
    """Giải mã 3 trường số nguyên của 1 dòng dữ liệu."""
    decrypted_age = CIPHER_TOOL.decrypt_safe(row[6])
    decrypted_postal = CIPHER_TOOL.decrypt_safe(row[7])
    decrypted_reward = CIPHER_TOOL.decrypt_safe(row[14])

    customer_age = _parse_optional_int(decrypted_age)
    postal_code = _parse_optional_int(decrypted_postal)
    reward_points = _parse_optional_int(decrypted_reward)

    is_success = customer_age is not None and postal_code is not None and reward_points is not None

    processed_record = [
        str(row[0]),
        str(row[1]),
        row[2],
        str(row[3]),
        str(row[4]),
        str(row[5]),
        customer_age,
        postal_code,
        str(row[8]),
        str(row[9]),
        str(row[10]),
        str(row[11]),
        int(row[12]),
        1 if row[13] else 0,
        reward_points,
        float(row[15]),
        float(row[16]),
        str(row[17]),
        str(row[18]),
        row[19],
        row[20],
    ]
    return is_success, processed_record


def decrypt_and_store(since_datetime: datetime | None = None, full_refresh: bool = False) -> None:
    """Quét dữ liệu mã hóa từ ClickHouse, giải mã AES-256-GCM và ghi sang bảng phân tích."""
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB,
    )

    if full_refresh:
        client.command(f"DROP TABLE IF EXISTS {CLICKHOUSE_DB}.customer_data_giai")
        print(f"[*] Chế độ full-refresh: Đã xóa bảng cũ {CLICKHOUSE_DB}.customer_data_giai")

    create_target_sql = f"""
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DB}.customer_data_giai (
        order_id String,
        order_status String,
        order_date_time DateTime,
        customer_id String,
        customer_phone String,
        customer_gender String,
        customer_age Nullable(Int32),
        postal_code Nullable(Int32),
        device_agent String,
        product_id String,
        product_name String,
        product_category String,
        quantity Int32,
        is_discount_applied UInt8,
        reward_points Nullable(Int32),
        shipping_fee Float64,
        total_line_amount Float64,
        payment_method String,
        shipping_carrier String,
        delivery_date_time DateTime,
        stored_at DateTime('Asia/Ho_Chi_Minh')
    ) ENGINE = ReplacingMergeTree(stored_at)
    ORDER BY (order_id, product_id)
    """
    client.command(create_target_sql)

    base_where = """
    WHERE customer_age IS NOT NULL AND customer_age NOT IN ('', 'None', 'NULL', 'ᴺᵁᴸᴸ', 'null')
      AND postal_code IS NOT NULL AND postal_code NOT IN ('', 'None', 'NULL', 'ᴺᵁᴸᴸ', 'null')
      AND reward_points IS NOT NULL AND reward_points NOT IN ('', 'None', 'NULL', 'ᴺᵁᴸᴸ', 'null')
    """

    if since_datetime is not None:
        formatted_since = since_datetime.astimezone(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")
        print(f"[*] Quét dữ liệu mới sau mốc: {formatted_since}")
        query = f"SELECT {SELECT_FIELDS} FROM {CLICKHOUSE_DB}.customer_data {base_where} AND stored_at > '{formatted_since}'"
    else:
        max_stored_at = client.query(f"SELECT MAX(stored_at) FROM {CLICKHOUSE_DB}.customer_data_giai").result_rows[0][0]
        if not max_stored_at or not hasattr(max_stored_at, "year") or max_stored_at.year <= 1970:
            print(f"[*] Bảng {CLICKHOUSE_DB}.customer_data_giai trống. Đang quét toàn bộ dữ liệu...")
            query = f"SELECT {SELECT_FIELDS} FROM {CLICKHOUSE_DB}.customer_data {base_where}"
        else:
            formatted_max = max_stored_at.strftime("%Y-%m-%d %H:%M:%S")
            print(f"[*] Đang quét dữ liệu tăng trưởng (Delta) sau mốc: {formatted_max}")
            query = f"SELECT {SELECT_FIELDS} FROM {CLICKHOUSE_DB}.customer_data {base_where} AND stored_at > '{formatted_max}'"

    result = client.query(query)
    total_rows = len(result.result_rows)
    print(f"[*] Tìm thấy {total_rows:,} dòng cần giải mã")
    if total_rows == 0:
        return

    data_to_insert = []
    success_count = 0
    with ThreadPoolExecutor() as executor:
        for is_success, row_data in executor.map(process_single_row, result.result_rows):
            if is_success:
                success_count += 1
            data_to_insert.append(row_data)

    print(f"[✓] Giải mã thành công {success_count:,} / {total_rows:,} dòng")

    batch_size = 100000
    for idx in range(0, len(data_to_insert), batch_size):
        batch = data_to_insert[idx : idx + batch_size]
        client.insert(f"{CLICKHOUSE_DB}.customer_data_giai", batch, column_names=COLUMN_NAMES)
        print(f"    Đã ghi batch {idx:,} -> {min(idx + batch_size, len(data_to_insert)):,}")

    stats = client.query(
        f"""
        SELECT
            count() AS total_rows,
            round(avg(customer_age), 2) AS avg_age,
            sum(reward_points) AS total_reward_points
        FROM {CLICKHOUSE_DB}.customer_data_giai FINAL
        """
    ).result_rows[0]
    print(
        f"[✓] Kiểm tra bảng {CLICKHOUSE_DB}.customer_data_giai: "
        f"rows={stats[0]:,}, avg_age={stats[1]}, total_reward_points={stats[2]:,}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Giải mã dữ liệu AES-256-GCM từ ClickHouse phục vụ Superset")
    parser.add_argument("--full-refresh", action="store_true", help="Xóa bảng giải mã cũ và nạp lại toàn bộ")
    args = parser.parse_args()
    decrypt_and_store(full_refresh=args.full_refresh)
