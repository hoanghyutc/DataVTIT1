import base64
import os
from pathlib import Path
from Crypto.Cipher import AES
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

NONCE_SIZE = 12
TAG_SIZE = 16


class AES256Cipher:
    """Mã hóa và giải mã AES-256-GCM chuẩn AEAD (12-byte Nonce + 16-byte Tag + Ciphertext)."""

    def __init__(self, key_b64: str | None = None):
        raw_key = key_b64 if key_b64 is not None else os.getenv("AES_SECRET_KEY", "")
        raw_key = raw_key.split(";")[0].strip()
        if not raw_key:
            raise ValueError("LỖI BẢO MẬT: Không tìm thấy AES_SECRET_KEY trong file .env!")

        self.key = base64.b64decode(raw_key)
        if len(self.key) != 32:
            raise ValueError(f"AES-256 yêu cầu khóa 32 bytes, nhận được {len(self.key)} bytes.")

    def encrypt(self, data) -> str:
        """Mã hóa giá trị nguyên thành chuỗi Base64 bằng AES-256-GCM."""
        if data is None:
            return ""

        plain_bytes = str(data).encode("utf-8")
        nonce = os.urandom(NONCE_SIZE)
        cipher = AES.new(self.key, AES.MODE_GCM, nonce=nonce)
        ciphertext, tag = cipher.encrypt_and_digest(plain_bytes)

        return base64.b64encode(nonce + tag + ciphertext).decode("utf-8")

    def decrypt(self, encrypted_value) -> str:
        """Giải mã chuỗi Base64 (hoặc bytes) về chuỗi gốc và xác thực toàn vẹn Tag."""
        if encrypted_value is None:
            return ""

        if isinstance(encrypted_value, str):
            token = encrypted_value.strip()
            if token in ("", "None", "NULL", "ᴺᵁᴸᴸ", "null"):
                return ""
            token = token.replace(" ", "+").replace("\n", "").replace("\r", "")
            missing_padding = len(token) % 4
            if missing_padding:
                token += "=" * (4 - missing_padding)
            raw_data = base64.b64decode(token)
        elif isinstance(encrypted_value, (bytes, bytearray)):
            raw_data = bytes(encrypted_value)
        else:
            return ""

        if len(raw_data) < NONCE_SIZE + TAG_SIZE + 1:
            raise ValueError("Dữ liệu mã hóa không đủ độ dài hợp lệ.")

        nonce = raw_data[:NONCE_SIZE]
        tag = raw_data[NONCE_SIZE : NONCE_SIZE + TAG_SIZE]
        ciphertext = raw_data[NONCE_SIZE + TAG_SIZE :]

        cipher = AES.new(self.key, AES.MODE_GCM, nonce=nonce)
        decrypted_bytes = cipher.decrypt_and_verify(ciphertext, tag)
        return decrypted_bytes.decode("utf-8").strip()

    def decrypt_safe(self, encrypted_value) -> str:
        """Phiên bản an toàn cho batch pipeline: trả về chuỗi rỗng nếu bản ghi lỗi."""
        try:
            return self.decrypt(encrypted_value)
        except Exception:
            return ""
