"""
가스 Silver 정제.

Bronze 원본 -> Silver 정제 행. 일곱 단계를 순서대로 거친다.

    1. 타입 변환      확정 타입으로. 못 바꾸면 quarantine
    2. 시간 표준화    event_time / ingestion_time 을 UTC 로 통일
    3. 결측치         null 유지 + 플래그. 임퓨테이션 금지
    4. 이상치         물리 불가능만 quarantine. 위험값은 유지
    5. 단위 통일      표준 단위 컬럼명으로 (o2_pct, co2_ppm ...)
    6. 기준정보 연결  device_id 로 서술 속성 조인
    7. 중복 처리      event_id 기준 dedup

여기서 걸러 격리하는 것은 '데이터로서 깨진 것'이지
'값이 위험한 것'이 아니다.

줄기세포 원칙: 정제는 하되 집계·파생은 하지 않는다.
이동평균·기울기는 Feature Dataset 이, 일 최댓값·KPI 는 Mart 가 각각 만든다.
"""

from __future__ import annotations

import logging
import math
from datetime import datetime
from typing import Any

from collector.core.time_utils import to_utc
from collector.domains.gas.reference import device_master
from collector.domains.gas.silver.rules import (
    COLUMN_MAP,
    REQUIRED_KEYS,
    WATER_MAPPING_VERIFIED,
    Verdict,
    judge,
)
from collector.domains.gas.silver.schema import SilverGasRow

log = logging.getLogger(__name__)


class QuarantineRow(Exception):
    """정제 중 데이터로서 말이 안 되는 행. DLQ 와는 발생 단계가 다르다."""

    def __init__(self, reason: str, field: str | None, detail: str):
        self.reason = reason
        self.field = field
        self.detail = detail
        super().__init__(detail)


def _coerce(field: str, value: Any) -> float | int | None:
    """
    1. 타입 변환.

    Bronze 가 '형식이 맞는가'만 봤다면, 타입의 최종 확정은 Silver 가 진다.
    지정 타입으로 파싱이 안 되는 값은 그 행을 quarantine 으로 보낸다.
    """
    if value is None:
        return None
    # Parquet/pandas 왕복 시 결측이 NaN 으로 오는 경우가 있다.
    # float(nan) 은 예외 없이 통과하므로 여기서 명시적으로 결측 처리한다.
    if isinstance(value, float) and math.isnan(value):
        return None
    try:
        return int(value) if field == "water" else float(value)
    except (TypeError, ValueError) as e:
        raise QuarantineRow(
            reason="type_error",
            field=field,
            detail=f"{field}={value!r} 을 지정 타입으로 변환할 수 없습니다: {e}",
        ) from e


def refine_one(bronze_record: dict[str, Any]) -> SilverGasRow:
    """Bronze 한 줄 -> Silver 한 행. 실패 시 QuarantineRow 를 던진다."""
    payload = bronze_record.get("payload") or {}

    # --- 필수 키 확인 (결측이면 행 전체 격리) --------------------------
    for key in REQUIRED_KEYS:
        if not payload.get(key):
            raise QuarantineRow(
                reason="missing_required_key",
                field=key,
                detail=f"필수 키 {key} 가 비어 있습니다",
            )

    device_id = payload["device_id"]

    # --- 2. 시간 표준화 (UTC 통일, 풀 정밀도) ---------------------------
    raw_event_time = bronze_record.get("event_time") or bronze_record["ingestion_time"]
    try:
        event_time = to_utc(_parse_dt(raw_event_time))
        ingestion_time = to_utc(_parse_dt(bronze_record["ingestion_time"]))
    except Exception as e:
        raise QuarantineRow(
            reason="time_error",
            field="event_time",
            detail=f"시각 파싱 실패: {e}",
        ) from e

    # --- 1·3·4·5. 타입 변환 -> 판정 -> 표준 단위 컬럼 -------------------
    measured: dict[str, Any] = {}
    missing_fields: list[str] = []

    for src_field, out_col in COLUMN_MAP.items():
        value = _coerce(src_field, payload.get(src_field))  # 1. 타입 변환
        verdict = judge(src_field, value)                   # 3·4. 결측/이상치

        if verdict is Verdict.QUARANTINE:
            raise QuarantineRow(
                reason="physical_range",
                field=src_field,
                detail=(
                    f"{src_field}={value} 는 물리적으로 불가능한 값입니다 "
                    f"(센서 오류 의심)"
                ),
            )

        if verdict is Verdict.MISSING:
            # 임퓨테이션 금지 — null 로 두고 플래그만 세운다
            missing_fields.append(src_field)

        measured[out_col] = value  # 5. 표준 단위 컬럼명

    # --- 6. 기준정보 연결 (서술 속성만) --------------------------------
    master = device_master.get(device_id)

    return SilverGasRow(
        event_id=bronze_record["event_id"],
        event_type=bronze_record["event_type"],
        schema_version=bronze_record["schema_version"],
        source_system=bronze_record["source_system"],
        trace_id=bronze_record.get("trace_id"),
        event_time=event_time,
        ingestion_time=ingestion_time,
        event_time_source=bronze_record.get("event_time_source", "ingestion_fallback"),
        missing_fields=missing_fields,
        missing_count=len(missing_fields),
        has_core_missing="co2" in missing_fields,
        zone_id=master.get("zone_id"),
        zone_name=master.get("zone_name"),
        sensor_lat=master.get("sensor_lat"),
        sensor_lon=master.get("sensor_lon"),
        quality_status="valid",
        water_mapping_verified=WATER_MAPPING_VERIFIED,
        **measured,
    )


def _parse_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def refine(
    bronze_records: list[dict[str, Any]],
) -> tuple[list[SilverGasRow], list[dict[str, Any]]]:
    """
    Bronze 레코드 목록 -> (Silver 행 목록, quarantine 목록)

    7. 중복 처리: event_id 기준으로 하나만 남긴다.
       같은 event_id 가 두 번 이상 오면 먼저 온 것을 유지한다.

       주의: 현재 event_id 는 서버 발급이라 센서 재전송 중복은 잡지 못한다.
             발급 주체가 확정되면 이 부분의 의미가 달라진다.
    """
    rows: list[SilverGasRow] = []
    quarantined: list[dict[str, Any]] = []
    seen: set[str] = set()

    for rec in bronze_records:
        event_id = rec.get("event_id")

        # 7. 중복 처리
        if event_id in seen:
            continue
        if event_id:
            seen.add(event_id)

        try:
            rows.append(refine_one(rec))
        except QuarantineRow as q:
            quarantined.append({
                "event_id": event_id,
                "quarantine_reason": q.reason,
                "failed_field": q.field,
                "detail": q.detail,
                "original": rec,
            })
        except Exception as e:  # 출력 계약 위반 등
            quarantined.append({
                "event_id": event_id,
                "quarantine_reason": "contract_error",
                "failed_field": None,
                "detail": str(e),
                "original": rec,
            })

    return rows, quarantined
