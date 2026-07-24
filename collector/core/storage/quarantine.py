"""
Quarantine 격리.

DLQ 와 구분한다:
    DLQ        — 수신 시점의 형식 불량 (Collector 단계)
    Quarantine — 정제 중 데이터로서 말이 안 되는 행 (Silver 단계)

발생 단계가 다르므로 재처리 방식도 다르다.
DLQ 는 매핑을 고쳐 재투입하고, quarantine 은 정제 규칙을 고쳐 재실행한다.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from collector.config import LAKE_BASE, is_object_storage
from collector.core.time_utils import partition_keys


def quarantine_path(event_type: str, partition_date: datetime) -> str:
    y, m, d = partition_keys(partition_date)
    return "/".join([
        LAKE_BASE.rstrip("/"), "quarantine",
        f"event_type={event_type}",
        f"year={y}", f"month={m}", f"day={d}",
        "events.jsonl",
    ])


def write_partition(
    event_type: str,
    partition_date: datetime,
    records: list[dict],
) -> str:
    """Silver 와 마찬가지로 파티션 단위 overwrite (멱등성)."""
    if is_object_storage():
        raise NotImplementedError(
            "object storage 는 아직 미구현입니다. LAKE_BASE 를 로컬 경로로 두세요."
        )

    path = Path(quarantine_path(event_type, partition_date))
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")

    return str(path)


def read_partition(event_type: str, partition_date: datetime) -> list[dict]:
    path = Path(quarantine_path(event_type, partition_date))
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
