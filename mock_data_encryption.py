import argparse
import os
import random
import time
from datetime import timedelta
from pathlib import Path

import polars as pl
from dotenv import load_dotenv
from faker import Faker

from crypto_utils import AES256Cipher

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "Data"
load_dotenv(dotenv_path=BASE_DIR / ".env")

PRODUCTS = {
    "Điện tử": [("EL01", "Smartphone"), ("EL02", "Laptop"), ("EL03", "Tablet"), ("EL04", "Smartwatch"), ("EL05", "Tai nghe")],
    "Thời trang": [("FA01", "Áo thun"), ("FA02", "Quần Jeans"), ("FA03", "Giày Sneaker"), ("FA04", "Áo khoác"), ("FA05", "Váy")],
    "Gia dụng": [("HO01", "Lò vi sóng"), ("HO02", "Tủ lạnh"), ("HO03", "Máy xay sinh tố"), ("HO04", "Điều hòa"), ("HO05", "Máy hút bụi")],
    "Mỹ phẩm": [("CO01", "Son môi"), ("CO02", "Kem nền"), ("CO03", "Serum"), ("CO04", "Sữa rửa mặt"), ("CO05", "Kem chống nắng")],
    "Thực phẩm": [("GR01", "Gạo ST25"), ("GR02", "Sữa tươi"), ("GR03", "Bánh mì"), ("GR04", "Táo nhập khẩu"), ("GR05", "Cà phê")],
}
ALL_PRODUCTS = [(cat, pid, pname) for cat, items in PRODUCTS.items() for pid, pname in items]
COLS_TO_ENCRYPT = ["reward_points", "customer_age", "postal_code"]


def generate_and_encrypt_pipeline(num_rows: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Sinh DataFrame Polars 20 trường và mã hóa AES-256-GCM 3 trường số nguyên."""
    fake = Faker("vi_VN")
    Faker.seed(42)
    random.seed(42)

    raw_data = []
    current_rows = 0

    while current_rows < num_rows:
        order_id = fake.unique.random_int(min=10000000, max=99999999)
        order_status = fake.random_element(elements=("Thành công", "Đã hủy", "Bị hoàn trả"))
        order_date_time_obj = fake.date_time_this_year()
        order_date_time = order_date_time_obj.strftime("%Y-%m-%d %H:%M:%S")

        customer_id = fake.random_int(min=10000, max=99999)
        customer_phone = fake.phone_number()
        customer_gender = fake.random_element(elements=("Nam", "Nữ", "Khác"))
        customer_age = fake.random_int(min=15, max=75)
        postal_code = fake.random_int(min=10000, max=99999)
        device_agent = fake.user_agent()

        is_discount_applied = fake.boolean()
        reward_points = fake.random_int(min=0, max=1000)
        shipping_fee = fake.random_int(min=15000, max=150000)
        payment_method = fake.random_element(elements=("COD", "Ví điện tử", "Thẻ tín dụng", "Chuyển khoản"))
        shipping_carrier = fake.random_element(elements=("Giao Hàng Tiết Kiệm", "Shopee Express", "Viettel Post", "J&T Express"))
        delivery_date_time = (order_date_time_obj + timedelta(days=random.randint(1, 5))).strftime("%Y-%m-%d %H:%M:%S")

        items_in_order = min(random.randint(1, 4), num_rows - current_rows)
        # Chọn các sản phẩm không trùng trong cùng một đơn để khớp khóa (order_id, product_id)
        chosen_products = random.sample(ALL_PRODUCTS, k=items_in_order)

        for cat, pid, pname in chosen_products:
            quantity = fake.random_int(min=1, max=5)
            unit_price = fake.random_int(min=50, max=5000) * 1000
            total_line_amount = unit_price * quantity

            raw_data.append(
                {
                    "order_id": order_id,
                    "order_status": order_status,
                    "order_date_time": order_date_time,
                    "customer_id": customer_id,
                    "customer_phone": customer_phone,
                    "customer_gender": customer_gender,
                    "customer_age": customer_age,
                    "postal_code": postal_code,
                    "device_agent": device_agent,
                    "product_id": pid,
                    "product_name": pname,
                    "product_category": cat,
                    "quantity": quantity,
                    "is_discount_applied": is_discount_applied,
                    "reward_points": reward_points,
                    "shipping_fee": shipping_fee,
                    "total_line_amount": total_line_amount,
                    "payment_method": payment_method,
                    "shipping_carrier": shipping_carrier,
                    "delivery_date_time": delivery_date_time,
                }
            )
            current_rows += 1

    df_original = pl.DataFrame(raw_data)
    cipher_tool = AES256Cipher()

    start_time = time.perf_counter()
    df_encrypted = df_original.with_columns(
        [
            pl.col(col_name).map_batches(
                lambda s: pl.Series([cipher_tool.encrypt(x) for x in s]),
                return_dtype=pl.String,
            )
            for col_name in COLS_TO_ENCRYPT
        ]
    )
    elapsed = time.perf_counter() - start_time
    print(f"[*] Hoàn tất mã hóa {num_rows:,} dòng ({len(COLS_TO_ENCRYPT)} trường int) trong {elapsed:.2f}s")

    return df_original, df_encrypted


def main():
    parser = argparse.ArgumentParser(description="Sinh dữ liệu giả lập với Polars và mã hóa AES-256-GCM")
    parser.add_argument(
        "--rows",
        type=int,
        default=int(os.getenv("MOCK_NUM_ROWS", 50000)),
        help="Số dòng dữ liệu cần sinh (mặc định lấy từ .env MOCK_NUM_ROWS hoặc 50000)",
    )
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    pl.Config.set_tbl_width_chars(240)
    pl.Config.set_fmt_str_lengths(18)

    print(f"[*] Đang khởi tạo {args.rows:,} dòng dữ liệu giả lập bằng Polars & Faker...")
    df_original, df_encrypted = generate_and_encrypt_pipeline(num_rows=args.rows)

    print("\n--- SCHEMA 20 TRƯỜNG SAU MÃ HÓA ---")
    print(df_encrypted.schema)
    print("\n--- 5 DÒNG ĐẦU SAU MÃ HÓA ---")
    print(df_encrypted.head(5))

    parquet_path = DATA_DIR / "Data_mock.parquet"
    sample_csv_path = DATA_DIR / "Data_mock_sample_50_rows.csv"
    df_encrypted.write_parquet(parquet_path)
    df_encrypted.head(50).write_csv(sample_csv_path)

    print(f"\n[✓] Đã xuất Parquet: {parquet_path}")
    print(f"[✓] Đã xuất mẫu CSV: {sample_csv_path}")

    # Kiểm tra đối chiếu giải mã 3 trường trên dòng đầu tiên
    cipher_tool = AES256Cipher()
    for col in COLS_TO_ENCRYPT:
        encrypted_val = df_encrypted[col][0]
        decrypted_val = int(cipher_tool.decrypt(encrypted_val))
        original_val = df_original[col][0]
        assert decrypted_val == original_val, f"Lỗi giải mã cột {col}: {decrypted_val} != {original_val}"
        print(f"    Kiểm chứng {col}: gốc={original_val} | mã_hóa={encrypted_val[:20]}... | giải_mã={decrypted_val}")


if __name__ == "__main__":
    main()
