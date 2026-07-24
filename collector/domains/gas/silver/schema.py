"""
Silver 출력 계약.

Feature / Mart 가 이 형태를 신뢰하고 읽는다.
'정제를 거친 행이 약속한 형태인가'를 보는 용도이므로 통과/실패 이분법이 맞다.

입력 범위 검증(물리 상하한)은 여기가 아니라 rules.py 의 규칙 테이블이 한다.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator


class SilverGasRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # --- 봉투(관통 키) ---
    event_id: str
    event_type: Literal["gas.reading"]
    schema_version: str
    source_system: str
    trace_id: str | None = None

    # --- 시간 (UTC aware 강제) ---
    event_time: datetime
    ingestion_time: datetime
    event_time_source: str

    # --- 측정값 (표준 단위 컬럼) ---
    o2_pct: float | None = None
    co_ppm: float | None = None
    co2_ppm: float | None = None
    h2s_ppm: float | None = None
    lel_pct: float | None = None
    temperature_c: float | None = None
    humidity_pct: float | None = None
    water_flag: int | None = None

    # --- 결측 플래그 (임퓨테이션 대신) ---
    #   결측은 '데이터가 없다'가 아니라 '감시가 끊겼다'는 신호다.
    #   행을 버리지 않고 남겨야 센서 침묵 구간을 추적할 수 있다.
    missing_fields: list[str] = []
    missing_count: int = 0            # 조회 편의 (결측률 집계용)
    has_core_missing: bool = False    # co2 결측 여부 — Feature 생성 가부 판단

    # --- 기준정보 조인 (서술 속성만. 임계치·위험판정은 Mart 몫) ---
    zone_id: str | None = None
    zone_name: str | None = None
    sensor_lat: float | None = None
    sensor_lon: float | None = None

    # --- 품질 ---
    quality_status: Literal["valid"] = "valid"
    water_mapping_verified: bool = False

    @field_validator("event_time", "ingestion_time")
    @classmethod
    def must_be_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("Silver 시각은 반드시 timezone-aware 여야 합니다")
        if v.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError(f"Silver 시각은 UTC 여야 합니다 (got {v.tzinfo})")
        return v
