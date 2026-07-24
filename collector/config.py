"""
전역 설정.

경로와 타임존은 여기서만 정의한다.
로컬 FS -> MinIO -> S3 전환 시 LAKE_BASE 환경변수만 바꾸면 된다.
"""

import os
from zoneinfo import ZoneInfo

# ---------------------------------------------------------------------------
# 레이크하우스 루트
#   local : ./lakehouse
#   minio : s3://lakehouse   (+ S3_ENDPOINT=http://localhost:9000)
#   s3    : s3://my-lakehouse
# ---------------------------------------------------------------------------
LAKE_BASE = os.getenv("LAKE_BASE", "./lakehouse")

# ---------------------------------------------------------------------------
# 원천 시각 해석 기준
#   TB_ENVIRONMENT_DATA.CREATED_AT 은 naive datetime 이며 KST 로 확인됨.
#   Bronze 는 원본 그대로 두고, Silver 에서 이 값을 tzinfo 로 부여해 UTC 변환한다.
# ---------------------------------------------------------------------------
SOURCE_TZ = ZoneInfo(os.getenv("GAS_SOURCE_TZ", "Asia/Seoul"))

# ---------------------------------------------------------------------------
# S3 / MinIO 전환 대비 (현재 로컬 FS 이므로 미사용)
# ---------------------------------------------------------------------------
S3_ENDPOINT = os.getenv("S3_ENDPOINT")
S3_KEY = os.getenv("S3_KEY")
S3_SECRET = os.getenv("S3_SECRET")


def is_object_storage() -> bool:
    return LAKE_BASE.startswith("s3://")


def storage_options() -> dict:
    """deltalake / polars 에 넘길 스토리지 옵션. 로컬 FS 면 빈 dict."""
    if not is_object_storage():
        return {}
    opts = {
        "AWS_ACCESS_KEY_ID": S3_KEY or "",
        "AWS_SECRET_ACCESS_KEY": S3_SECRET or "",
    }
    if S3_ENDPOINT:
        # MinIO 로컬 전용. 실제 S3 전환 시 S3_ENDPOINT 를 비우면 자동 제거된다.
        opts["AWS_ENDPOINT_URL"] = S3_ENDPOINT
        opts["AWS_ALLOW_HTTP"] = "true"
    return opts
