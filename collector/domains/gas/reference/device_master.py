"""
기기 마스터 (기준정보).

device_id 로 구역·센서 위치 같은 '서술 속성'을 붙인다.
임계치를 걸어 위험을 판정하는 것은 Silver 가 아니라 Mart 의 몫이다.
Silver 는 원자 속성을 보강하는 선까지만 한다.

확인 대기: 기준정보 소스 미확정.
현재는 더미 JSON 파일. 확정되면 이 모듈의 _load() 만 DB 조회로 교체하면 된다.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

DEFAULT_PATH = Path(__file__).parent / "device_master.json"

_cache: dict[str, dict[str, Any]] | None = None


def _load() -> dict[str, dict[str, Any]]:
    """
    기기 마스터 로드.

    TODO: 기준정보 소스가 확정되면 여기만 DB 조회로 교체한다.
          스냅샷 조인이므로 배치 시작 시점의 마스터를 한 번 읽어 캐시한다.
    """
    path = Path(os.getenv("DEVICE_MASTER_PATH", DEFAULT_PATH))
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as f:
        rows = json.load(f)
    return {r["device_id"]: r for r in rows}


def get(device_id: str) -> dict[str, Any]:
    """
    device_id 로 서술 속성을 찾는다.
    없으면 빈 dict — 조인 실패가 행을 죽이지는 않는다(속성만 null).
    """
    global _cache
    if _cache is None:
        _cache = _load()
    return _cache.get(device_id, {})


def reload() -> None:
    """배치 재실행 시 캐시 무효화."""
    global _cache
    _cache = None
