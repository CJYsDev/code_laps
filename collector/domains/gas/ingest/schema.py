"""
가스 수신 검증 게이트.

설계 원칙:
  - 관대하게 받는다. device_id 만 필수, 측정값은 없으면 null 로 통과.
  - 범위 검증은 걸지 않는다. LEL 353 같은 값도 통과시킨다.
    (위험 판정은 뒤 단계 몫. 여기서 버리면 진짜 신호를 잃는다)
  - 형변환은 '파싱 가능한 형식이냐'를 판정하는 게이트로만 쓴다.
    Bronze 에 적재하는 값은 센서가 보낸 원본 그대로다.
  - 모르는 필드도 보존한다(extra=allow).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class GasIngestRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    device_id: str = Field(..., min_length=1)  # 필수

    o2: float | None = None            # %
    co: float | None = None            # ppm
    co2: float | None = None           # ppm
    h2s: float | None = None           # ppm
    lel: float | None = None           # %LEL  (범위검증 없음)
    temperature: float | None = None   # °C
    humidity: float | None = None      # %
    water: int | None = None           # 0 정상 / 1 침수 (매핑 확인 대기)

    # 원천 CREATED_AT 또는 센서 측정시각.
    # naive 로 들어오며 KST 로 해석한다(Silver 에서 UTC 변환).
    measured_at: datetime | None = None
