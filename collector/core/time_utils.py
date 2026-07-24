"""
시각 표준화.

원천 CREATED_AT 은 오프셋 없는(naive) datetime 이고 KST 기준으로 확인됐다.
Bronze 는 원본 그대로 저장하고, UTC 변환은 Silver 에서 수행한다.
이 모듈은 그 변환 규칙을 한 곳에 모아둔 것이다.
"""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from collector.config import SOURCE_TZ


def to_utc(dt: datetime, source_tz: ZoneInfo = SOURCE_TZ) -> datetime:
    """
    naive datetime 이면 source_tz 를 부여한 뒤 UTC 로 변환한다.
    aware datetime 이면 그대로 UTC 로 변환한다.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=source_tz)
    return dt.astimezone(timezone.utc)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def partition_keys(dt: datetime) -> tuple[str, str, str]:
    """파티션용 year / month / day 문자열. UTC 기준으로 계산한다."""
    u = to_utc(dt)
    return f"{u.year:04d}", f"{u.month:02d}", f"{u.day:02d}"
