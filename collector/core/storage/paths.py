"""
레이크하우스 경로 규약.

경로 문자열은 반드시 이 모듈을 통해서만 만든다.
하드코딩하면 MinIO / S3 전환 시 전부 고쳐야 한다.

  raw/
  ├─ event_type=gas.reading/year=2026/month=06/day=04/events.jsonl   (메인)
  └─ late/event_type=gas.reading/
        arrival_date=2026-06-05/target_date=2026-06-04/events.jsonl  (지각)

  dlq/
  └─ event_type=gas.reading/year=2026/month=06/day=04/events.jsonl
"""

from __future__ import annotations

from datetime import datetime

from collector.config import LAKE_BASE
from collector.core.time_utils import partition_keys, to_utc


def _join(*parts: str) -> str:
    return "/".join(p.strip("/") for p in parts if p)


def bronze_path(event_type: str, event_time: datetime) -> str:
    """메인 Raw 경로. 파티션 키는 event_time (UTC 기준)."""
    y, m, d = partition_keys(event_time)
    return _join(
        LAKE_BASE, "raw",
        f"event_type={event_type}",
        f"year={y}", f"month={m}", f"day={d}",
        "events.jsonl",
    )


def late_bronze_path(
    event_type: str,
    arrival_time: datetime,
    target_time: datetime,
) -> str:
    """
    지각 Raw 경로.

    메인 Raw 는 손대지 않고 여기에 따로 쌓는다.
    재처리 때 메인 Raw 와 함께 읽어 event_id 로 중복 제거한다.

    target_date 를 경로에 남기는 이유:
      어느 Silver 파티션을 재생성해야 하는지 파일을 열지 않고 알 수 있어야 한다.

    주의: 현재 event_time 이 upstream_db 의 CREATED_AT 이므로
          여기서 재는 지연은 'upstream DB 적재 -> Collector 수신' 구간이다.
          센서 통신 지연이 아니다. IoT 직결 후 의미가 바뀐다.
    """
    ay, am, ad = partition_keys(arrival_time)
    ty, tm, td = partition_keys(target_time)
    return _join(
        LAKE_BASE, "raw", "late",
        f"event_type={event_type}",
        f"arrival_date={ay}-{am}-{ad}",
        f"target_date={ty}-{tm}-{td}",
        "events.jsonl",
    )


def dlq_path(event_type: str, received_at: datetime) -> str:
    """Dead Letter 경로. 수신시각 기준으로 파티션한다."""
    y, m, d = partition_keys(received_at)
    return _join(
        LAKE_BASE, "dlq",
        f"event_type={event_type}",
        f"year={y}", f"month={m}", f"day={d}",
        "events.jsonl",
    )


def is_late(event_time: datetime, ingestion_time: datetime, threshold_sec: int) -> bool:
    """
    지각 판정.

    비활성 상태로 둘 수 있다(threshold_sec 를 크게 잡으면 사실상 꺼짐).
    event_time 이 ingestion_time 과 동일한 fallback 상태에서는 항상 False 다.
    """
    delay = (to_utc(ingestion_time) - to_utc(event_time)).total_seconds()
    return delay > threshold_sec
