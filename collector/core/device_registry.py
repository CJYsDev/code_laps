"""
등록 디바이스 화이트리스트.

관리자 페이지에 등록된 device_id 만 통과시킨다.
이는 값의 '형식' 문제가 아니라 '인가(authorization)' 문제이므로
Pydantic 스키마가 아니라 별도 단계로 둔다.

확인 대기: 미등록 디바이스가 보낸 '형식은 정상'인 데이터를
          DLQ 로 격리할지 그냥 무시할지 정책 미정.
          현재는 로그만 남기고 무시(drop)한다.
"""

from __future__ import annotations

# TODO: 관리자 페이지 DEVICE_INFO 테이블 조회로 교체
_REGISTERED: set[str] = {
    "88a29e8065aa",  # Air_JOS3 — 현재 살아있는 유일한 가스 기기
}


def is_registered(device_id: str) -> bool:
    return device_id in _REGISTERED


def register(device_id: str) -> None:
    """테스트 편의용."""
    _REGISTERED.add(device_id)


def registered_devices() -> set[str]:
    return set(_REGISTERED)
