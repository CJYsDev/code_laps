"""
Bronze(Raw) JSONL 적재.

원칙:
  - append-only. 절대 수정하지 않는다.
  - payload 는 센서가 보낸 원본 그대로. 형변환은 직렬화 수준으로만.
  - 타입 확정 / 단위 표준화 / 정합 검증은 하지 않는다 (Silver 몫).

이 모듈은 event_type 을 인자로만 받으므로 도메인을 알지 못한다.
전력 / 작업자위치가 추가돼도 이 파일은 수정되지 않는다.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

from collector.config import is_object_storage
from collector.core.envelope import EventEnvelope
from collector.core.storage.paths import bronze_path, late_bronze_path
from collector.core.time_utils import to_utc

# 지각 판정 임계값(초).
# 현재 event_time = upstream CREATED_AT, ingestion_time = Collector now 이므로
# 이 값은 'DB 적재 -> 수집' 지연을 잰다. 초기에는 크게 잡아 사실상 비활성.
LATE_THRESHOLD_SEC = int(os.getenv("LATE_THRESHOLD_SEC", "300"))


def _serialize(envelope: EventEnvelope) -> str:
    """봉투를 JSONL 한 줄로. payload 값은 손대지 않는다."""
    return envelope.model_dump_json()


def _append_line(path: str, line: str) -> None:
    if is_object_storage():
        # MinIO / S3 전환 시 구현. 지금은 로컬 FS 만 지원한다.
        raise NotImplementedError(
            "object storage append 는 아직 미구현입니다. "
            "LAKE_BASE 를 로컬 경로로 두세요."
        )
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def write(envelope: EventEnvelope) -> str:
    """
    검증을 통과한 정상 이벤트를 Bronze 에 append 한다.
    지각 데이터는 메인 파티션에 병합하지 않고 별도 late Raw 로 보낸다.

    Returns:
        실제로 기록된 경로
    """
    event_time = envelope.event_time or envelope.ingestion_time

    # event_time 은 원천에서 naive(KST) 로 오고 ingestion_time 은 UTC aware 다.
    # 비교/파티션 계산은 반드시 UTC 로 맞춘 뒤에 한다.
    delay = (to_utc(envelope.ingestion_time) - to_utc(event_time)).total_seconds()
    if delay > LATE_THRESHOLD_SEC:
        path = late_bronze_path(
            event_type=envelope.event_type,
            arrival_time=envelope.ingestion_time,
            target_time=event_time,
        )
    else:
        path = bronze_path(envelope.event_type, event_time)

    _append_line(path, _serialize(envelope))
    return path


def read_partition(event_type: str, event_time: datetime) -> list[dict]:
    """검증용 리더. 해당 파티션의 JSONL 을 dict 리스트로 읽는다."""
    path = Path(bronze_path(event_type, event_time))
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
