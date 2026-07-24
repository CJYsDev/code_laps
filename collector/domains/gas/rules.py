"""
가스 정제 규칙 테이블.

담당자 확인이 오면 이 파일의 '값'만 고치면 된다.
로직은 silver.py 에 있고, 여기에는 규칙만 둔다.

핵심 원칙:
    물리적으로 불가능한 값만 격리한다.
    위험하지만 물리적으로 가능한 값은 반드시 유지한다.
    (고농도가 우리가 잡아야 할 진짜 신호이기 때문)
"""

from __future__ import annotations

from enum import Enum


class Verdict(str, Enum):
    OK = "ok"                  # 정상 통과
    MISSING = "missing"        # null 유지 + 결측 플래그 (임퓨테이션 금지)
    QUARANTINE = "quarantine"  # 물리적으로 불가능 -> 행 격리


# ---------------------------------------------------------------------------
# 물리 상·하한
#   통계적 이상치(3-sigma 등)가 아니라 '물리적으로 불가능한가'만 본다.
#   안전 도메인에서 통계적 제거는 쓰지 않는다.
# ---------------------------------------------------------------------------
PHYSICAL_RANGE: dict[str, tuple[float, float]] = {
    "o2":          (0.0, 100.0),      # %
    "co":          (0.0, 10000.0),    # ppm
    "co2":         (0.0, 50000.0),    # ppm
    "h2s":         (0.0, 1000.0),     # ppm
    "lel":         (0.0, 100.0),      # %LEL  <- 353 은 물리 불가 -> quarantine
    "temperature": (-40.0, 100.0),    # °C
    "humidity":    (0.0, 100.0),      # %
}

# water 는 플래그라 범위가 아니라 허용 집합으로 본다.
WATER_ALLOWED = {0, 1}

# ---------------------------------------------------------------------------
# 표준 단위 컬럼명 매핑 (payload 필드 -> Silver 컬럼)
#   컬럼명에 단위를 박아 혼동을 없앤다.
# ---------------------------------------------------------------------------
COLUMN_MAP: dict[str, str] = {
    "o2":          "o2_pct",
    "co":          "co_ppm",
    "co2":         "co2_ppm",
    "h2s":         "h2s_ppm",
    "lel":         "lel_pct",
    "temperature": "temperature_c",
    "humidity":    "humidity_pct",
    "water":       "water_flag",
}

# 필수 키. 비면 행 전체를 quarantine 한다.
REQUIRED_KEYS = ("device_id",)

# ---------------------------------------------------------------------------
# 확인 대기 항목 — 답변이 오면 아래 플래그/규칙을 조정한다
# ---------------------------------------------------------------------------

# water=1 이 상시 들어온다. 0=정상 / 1=침수 가 맞다면 상시 침수라는 뜻이라
# 다른 값이 모두 정상인 것과 앞뒤가 맞지 않는다. 매핑 또는 센서 방향 확인 필요.
# 확인 전까지 값은 그대로 두고 검증 여부만 플래그로 남긴다.
WATER_MAPPING_VERIFIED = False

# o2·co·h2s·lel 이 상수 0 으로 들어온다. 미장착이라 0 인지 정상값이 0 인지
# 데이터만으로는 구분 불가. 확인 전까지 '값'으로 취급한다(결측 아님).
CONSTANT_ZERO_FIELDS = ("o2", "co", "h2s", "lel")
TREAT_CONSTANT_ZERO_AS_VALUE = True


def judge(field: str, value: float | int | None) -> Verdict:
    """
    필드 하나에 대한 처분을 결정한다.

    결측은 값을 채우지 않는다 — 안전한 값으로 메꾸면 위험을 가려버린다.
    """
    if value is None:
        return Verdict.MISSING

    if field == "water":
        return Verdict.OK if int(value) in WATER_ALLOWED else Verdict.QUARANTINE

    rng = PHYSICAL_RANGE.get(field)
    if rng is None:
        return Verdict.OK  # 규칙 없는 필드는 통과

    lo, hi = rng
    return Verdict.OK if lo <= float(value) <= hi else Verdict.QUARANTINE
