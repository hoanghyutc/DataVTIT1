import argparse
import subprocess
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


def run_step(label: str, script_name: str, extra_args: list[str] | None = None) -> None:
    print(f"\n{'-' * 64}")
    print(f"  {label}")
    print(f"{'-' * 64}")

    cmd = [sys.executable, str(BASE_DIR / script_name)]
    if extra_args:
        cmd.extend(extra_args)

    result = subprocess.run(cmd, cwd=BASE_DIR)
    if result.returncode != 0:
        print(f"\n[✗] PIPELINE DỪNG TẠI '{script_name}' (exit code {result.returncode}).")
        print("    Gợi ý: Kiểm tra Docker Desktop (MinIO & ClickHouse) đã khởi động và file .env hợp lệ.")
        sys.exit(result.returncode)


def main() -> None:
    parser = argparse.ArgumentParser(description="Chạy End-to-End Data Pipeline có mã hóa AES-256")
    parser.add_argument("--rows", type=int, default=None, help="Số dòng giả lập (mặc định dùng MOCK_NUM_ROWS trong .env)")
    parser.add_argument("--full-refresh", action="store_true", help="Tạo lại bảng giải mã ClickHouse từ đầu")
    args = parser.parse_args()

    print("\n" + "=" * 64)
    print("  DATA PIPELINE CÓ MÃ HÓA DỮ LIỆU (END-TO-END)")
    print("=" * 64)

    mock_args = ["--rows", str(args.rows)] if args.rows is not None else []
    decrypt_args = ["--full-refresh"] if args.full_refresh else []

    run_step("BƯỚC 1 — Sinh dữ liệu Polars & Mã hóa AES-256-GCM", "mock_data_encryption.py", mock_args)
    run_step("BƯỚC 2 — Upload file Parquet lên MinIO", "upLoadFile.py")
    run_step("BƯỚC 3 — Load dữ liệu từ MinIO vào ClickHouse (s3)", "load_clickhouse.py")
    run_step("BƯỚC 4 — Giải mã dữ liệu phục vụ Superset Dashboard", "decrypt_clickhouse.py", decrypt_args)

    print("\n" + "=" * 64)
    print("  PIPELINE HOÀN THÀNH THÀNH CÔNG!")
    print("  Truy cập Superset tại http://localhost:8088 để xem/vẽ Dashboard.")
    print("=" * 64 + "\n")


if __name__ == "__main__":
    main()
