"""
Dead Letter 격리.

핵심 원칙:
  형식이 깨진 것만 DLQ 로 간다.
  값이 위험하거나 상식 밖이어도(예: LEL 353) 형식만 맞으면 정상 Bronze 로 간다.
  위험 판정은 뒤 단계(Risk Engine) 몫이다.

원본을 통째로 보존해야 매핑을 고친 뒤 재투입할 수 있다.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from collector.config import is_object_storage
from collector.core.storage.paths import dlq_path
from collector.core.time_utils import now_utc


def write(
    event_type: str,
    dlq_reason: str,
    detail: str,
    original: dict[str, Any],
    failed_field: str | None = None,
    source_hint: str | None = None,
    received_at: datetime | None = None,
) -> str:
    """
    Args:
        dlq_reason:   큰 분류 (validation_error / unsupported_schema / ...)
        failed_field: 어디가 깨졌나
        detail:       사람이 읽을 사유
        original:     원본 통째로 (재처리 근거)
        source_hint:  파싱됐다면 출처 device_id
    """
    received_at = received_at or now_utc()

    record = {
        "dlq_reason": dlq_reason,
        "failed_field": failed_field,
        "detail": detail,
        "received_at": received_at.isoformat(),
        "source_hint": source_hint,
        "original": original,
    }

    path = dlq_path(event_type, received_at)

    if is_object_storage():
        raise NotImplementedError(
            "object storage append 는 아직 미구현입니다. "
            "LAKE_BASE 를 로컬 경로로 두세요."
        )

    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    return path


def read_partition(event_type: str, received_at: datetime) -> list[dict]:
    """검증용 리더."""
    path = Path(dlq_path(event_type, received_at))
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
