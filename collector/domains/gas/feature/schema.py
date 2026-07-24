"""
Feature Dataset 출력 계약.

Label 은 없다. 여기 있으면 안 된다.
정답은 운영자 피드백에서 와서 Training Dataset 에서 event_id 로 결합된다.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pydantic import BaseModel, ConfigDict, field_validator


class GasFeatureRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # --- 관통 키 ---
    event_id: str
    device_id: str
    zone_id: str | None = None
    event_time: datetime

    # --- 현재값 ---
    co2_now: float

    # --- 이동평균 (순간 노이즈를 눌러 추세를 봄) ---
    co2_avg_1m: float | None = None
    co2_avg_5m: float | None = None

    # --- 변화 추세 (급상승 감지). 단위: ppm/분 ---
    co2_slope: float | None = None

    # --- 변동성 (불안정 구간 감지) ---
    co2_std_5m: float | None = None

    # --- 보조 변수 (환기·환경 맥락) ---
    temp_now: float | None = None
    humidity_now: float | None = None

    # --- 시간 파생 (조업 주기성 반영) ---
    hour: int
    dayofweek: int

    # --- 계산 신뢰도 ---
    #   window 안에 포인트가 몇 개 있었나. 통신 끊김 구간을 판별한다.
    points_in_5m: int = 0
    slope_interval_sec: float | None = None

    @field_validator("event_time")
    @classmethod
    def must_be_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("Feature 시각은 timezone-aware 여야 합니다")
        if v.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError(f"Feature 시각은 UTC 여야 합니다 (got {v.tzinfo})")
        return v
