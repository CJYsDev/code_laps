"""
가스 수신 라우터.

흐름:
    원본 JSON 수신
      -> Pydantic 형식 게이트 (실패 시 DLQ)
      -> 등록 디바이스 인가     (미등록 시 현재는 무시)
      -> 봉투 생성
      -> Bronze append

payload 에는 형변환 전 '원본'을 넣는다. 이것이 원본 보존 원칙이다.

나중에 IoT 가 직결되면 통신 방식(MQTT 등)만 바뀌고
아래 handle_gas_event() 로직은 그대로 재사용된다.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from collector.core import device_registry
from collector.core.envelope import EventEnvelope, make_event_id, make_trace_id
from collector.core.storage import bronze, dlq
from collector.core.time_utils import now_utc
from collector.domains.gas.constants import EVENT_TYPE, SCHEMA_VERSION
from collector.domains.gas.ingest.schema import GasIngestRequest

log = logging.getLogger(__name__)

router = APIRouter(prefix="/ingest", tags=["gas"])

# 같은 초에 여러 건이 들어올 때 event_id 충돌을 막기 위한 카운터.
# 서버 발급이므로 센서 재전송 중복은 잡지 못한다(확인 대기 항목).
_seq = 0


def _next_seq() -> int:
    global _seq
    _seq = (_seq + 1) % 10000
    return _seq


def handle_gas_event(raw: dict[str, Any]) -> tuple[str, dict]:
    """
    가스 이벤트 한 건 처리.

    Returns:
        (result, info)
        result: "accepted" | "dlq" | "unregistered"
    """
    ingestion_time = now_utc()

    # --- 1) 형식 게이트 --------------------------------------------------
    try:
        validated = GasIngestRequest(**raw)
    except ValidationError as e:
        first = e.errors()[0] if e.errors() else {}
        failed_field = ".".join(str(x) for x in first.get("loc", ())) or None
        path = dlq.write(
            event_type=EVENT_TYPE,
            dlq_reason="validation_error",
            failed_field=failed_field,
            detail=first.get("msg", str(e)),
            original=raw,
            source_hint=raw.get("device_id") if isinstance(raw, dict) else None,
            received_at=ingestion_time,
        )
        log.warning("DLQ: field=%s detail=%s", failed_field, first.get("msg"))
        return "dlq", {"path": path, "failed_field": failed_field}

    # --- 2) 인가 (형식이 아니라 권한 문제) --------------------------------
    if not device_registry.is_registered(validated.device_id):
        # 확인 대기: 미등록 기기의 정상 형식 데이터를 DLQ 로 격리할지 무시할지 미정.
        # 현재는 로그만 남기고 무시한다.
        log.warning("unregistered device dropped: %s", validated.device_id)
        return "unregistered", {"device_id": validated.device_id}

    # --- 3) 시각 결정 ----------------------------------------------------
    if validated.measured_at is not None:
        event_time: datetime = validated.measured_at
        # 현재 원천은 기존 시스템 DB 의 CREATED_AT.
        # IoT 직결 후에는 "sensor" 로 바뀐다.
        event_time_source = "upstream_db"
    else:
        event_time = ingestion_time
        event_time_source = "ingestion_fallback"

    # --- 4) 봉투 + Bronze ------------------------------------------------
    try:
        envelope = EventEnvelope(
            event_id=make_event_id(validated.device_id, event_time, _next_seq()),
            event_type=EVENT_TYPE,
            schema_version=SCHEMA_VERSION,
            source_system=validated.device_id,
            event_time=event_time,
            ingestion_time=ingestion_time,
            event_time_source=event_time_source,
            trace_id=make_trace_id(),
            correlation_id=None,
            payload=raw,           # 형변환 전 '원본'
            quality_status="raw",
        )
    except ValidationError as e:
        # 시각 sanity 실패(미래 시각 / 재부팅 미복원). 봉투를 만들 수 없으므로 DLQ.
        first = e.errors()[0] if e.errors() else {}
        path = dlq.write(
            event_type=EVENT_TYPE,
            dlq_reason="envelope_error",
            failed_field="event_time",
            detail=first.get("msg", str(e)),
            original=raw,
            source_hint=validated.device_id,
            received_at=ingestion_time,
        )
        log.warning("DLQ(envelope): %s", first.get("msg"))
        return "dlq", {"path": path, "failed_field": "event_time"}

    path = bronze.write(envelope)
    return "accepted", {"event_id": envelope.event_id, "path": path}


@router.post("/gas")
async def ingest_gas(request: Request):
    try:
        raw = await request.json()
    except Exception as e:
        dlq.write(
            event_type=EVENT_TYPE,
            dlq_reason="parse_error",
            failed_field=None,
            detail=f"JSON 파싱 불가: {e}",
            original={"_raw": "<unparseable>"},
        )
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"result": "dlq", "reason": "parse_error"},
        )

    result, info = handle_gas_event(raw)

    if result == "accepted":
        return {"result": "accepted", "event_id": info["event_id"]}
    if result == "dlq":
        # 수신 자체는 성공했고 격리했음을 알린다.
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={"result": "dlq", "failed_field": info.get("failed_field")},
        )
    return JSONResponse(
        status_code=status.HTTP_403_FORBIDDEN,
        content={"result": "unregistered", "device_id": info.get("device_id")},
    )
