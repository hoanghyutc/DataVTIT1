import os
from pathlib import Path
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.getenv("ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "admin"))
SECRET_KEY = os.getenv("SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", "minio123"))
BUCKET_NAME = os.getenv("BUCKET_NAME", "data-pipeline")
MINIO_OBJECT_NAME = os.getenv("MINIO_SOURCE_KEY", "datasets/NewData/data.parquet")
LOCAL_FILE_PATH = BASE_DIR / "Data" / "Data_mock.parquet"


def ensure_bucket_exists(s3_client, bucket_name: str) -> None:
    """Tạo bucket trên MinIO nếu chưa tồn tại."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in ("404", "NoSuchBucket", "NotFound"):
            s3_client.create_bucket(Bucket=bucket_name)
            print(f"[*] Đã tạo mới bucket trên MinIO: {bucket_name}")
        else:
            raise


def upload_to_minio(local_file: Path, bucket: str, object_name: str) -> None:
    if not local_file.exists():
        raise FileNotFoundError(f"Không tìm thấy file Parquet tại: {local_file}. Hãy chạy mock_data_encryption.py trước.")

    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
    )

    try:
        ensure_bucket_exists(s3_client, bucket)
        s3_client.upload_file(str(local_file), bucket, object_name)
        size_mb = local_file.stat().st_size / (1024 * 1024)
        print(f"[✓] Đã đẩy file ({size_mb:.2f} MB) lên MinIO: s3://{bucket}/{object_name}")
    except NoCredentialsError as exc:
        raise RuntimeError("Sai thông tin credentials MinIO trong file .env.") from exc


if __name__ == "__main__":
    upload_to_minio(LOCAL_FILE_PATH, BUCKET_NAME, MINIO_OBJECT_NAME)
