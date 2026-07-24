"""가스 도메인 상수."""

EVENT_TYPE = "gas.reading"
SCHEMA_VERSION = "gas-1.0"

# 표준 단위 (Silver 에서 컬럼명에 박아 넣는다: o2_pct, co2_ppm ...)
# payload 에는 단위가 실려오지 않으므로 (기기모델, 필드) -> 단위 매핑이 필요하다.
# 현재는 단일 기기 / 단일 단위라 실제 환산은 없고 매핑만 준비해 둔다.
UNITS = {
    "o2": "pct",
    "co": "ppm",
    "co2": "ppm",
    "h2s": "ppm",
    "lel": "pct_lel",
    "temperature": "celsius",
    "humidity": "pct",
    "water": "flag",
}

# 측정값 필드 (device_id 제외)
MEASUREMENT_FIELDS = tuple(UNITS.keys())
