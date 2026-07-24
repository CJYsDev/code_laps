"""
공용 이벤트 봉투.

전 도메인(가스/전력/기기상태/작업자위치)이 같은 봉투를 쓴다.
도메인별로 다른 것은 event_type, schema_version, payload 뿐이다.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from collector.core.time_utils import to_utc

# event_time 의 출처. 전환기에 데이터가 섞이므로 반드시 남긴다.
#   upstream_db         : 기존 시스템 DB 의 CREATED_AT (현재)
#   sensor              : 센서가 직접 실어보낸 측정시각 (IoT 직결 후)
#   ingestion_fallback  : 둘 다 없어 수집시각으로 대체
EventTimeSource = Literal["upstream_db", "sensor", "ingestion_fallback"]

# 시각 sanity 허용 범위.
#   미래  : 시계 오차를 감안한 여유. 이를 넘으면 RTC 오류로 본다.
#   과거  : 센서 재부팅 시 1970-01-01 부터 시작하는 케이스를 잡는다.
FUTURE_TOLERANCE_SEC = 60
MIN_PLAUSIBLE_YEAR = 2020


class EventEnvelope(BaseModel):
    event_id: str
    event_type: str
    schema_version: str
    source_system: str

    event_time: datetime | None = None  # 실제 발생(측정) 시각
    ingestion_time: datetime  # 수집 시각 (Collector now)
    event_time_source: EventTimeSource = "ingestion_fallback"

    trace_id: str | None = None
    correlation_id: str | None = None

    payload: dict[str, Any] = Field(default_factory=dict)  # 도메인 원본(형변환 전)
    quality_status: str = "raw"

    @model_validator(mode="after")
    def _check_event_time_sanity(self) -> "EventEnvelope":
        """
        시각 무결성 검사.

        봉투 구조의 문제이므로 여기서 본다. payload 값은 검증하지 않는다
        (원본 보존 원칙 — 값이 위험해도 형식만 맞으면 Bronze 로 간다).

        현재는 upstream DB 의 CREATED_AT 이라 발생 가능성이 낮지만,
        IoT 직결 후 센서 RTC 오류·재부팅 케이스를 잡기 위해 미리 걸어둔다.
        """
        if self.event_time is None:
            return self

        et = to_utc(self.event_time)
        it = to_utc(self.ingestion_time)

        if (et - it).total_seconds() > FUTURE_TOLERANCE_SEC:
            raise ValueError(
                f"event_time 이 수집시각보다 미래입니다 "
                f"(event_time={et.isoformat()}, ingestion_time={it.isoformat()}). "
                f"센서 시계 오류로 의심됩니다."
            )

        if et.year < MIN_PLAUSIBLE_YEAR:
            raise ValueError(
                f"event_time 이 비현실적으로 과거입니다 ({et.isoformat()}). "
                f"센서 재부팅 후 시각 미복원으로 의심됩니다."
            )

        return self


def make_event_id(source_system: str, event_time: datetime, seq: int = 0) -> str:
    """
    서버 발급 event_id.

    확인 대기: 센서가 event_id 를 실어보내게 되면 그 값을 우선 사용한다.
    현재 서버 발급이므로 센서 재전송 중복은 잡지 못한다.
    """
    ts = event_time.strftime("%Y%m%d%H%M%S")
    return f"gas-{source_system}-{ts}-{seq:04d}"


def make_trace_id() -> str:
    return f"trace-{uuid.uuid4().hex[:12]}"
