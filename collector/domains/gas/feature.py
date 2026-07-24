"""
가스 Feature 파생.

Silver 정제 행 -> AI 입력용 파생변수.

설계 결정:
    - 시간 기반 window (포인트 기반 아님)
        통신 끊김으로 구멍이 나도 물리적 의미가 유지된다.
        '직전 5개'가 아니라 '직전 5분'.
    - slope 는 ppm/분 으로 정규화
        간격이 벌어져도 의미가 유지된다.
    - co2 결측 행은 Feature 를 만들지 않음
        co2_now 가 null 이면 모델 입력이 될 수 없다.
        단 window 계산에서는 그 시점만 건너뛰고 앞뒤로 이어간다.
        (Silver 에는 행이 남아 있으므로 센서 침묵 구간은 추적 가능)

Label 은 붙이지 않는다. 여기는 '정답 없는 문제지'다.
"""

from __future__ import annotations

import logging
import math
from datetime import datetime, timedelta
from typing import Any, Iterable

from collector.domains.gas.feature_config import (
    MAX_SLOPE_INTERVAL_SEC,
    MIN_SLOPE_INTERVAL_SEC,
    WINDOW_1M_SEC,
    WINDOW_5M_SEC,
)
from collector.domains.gas.feature_schema import GasFeatureRow

log = logging.getLogger(__name__)

def _is_missing(value: Any) -> bool:
    """
    결측 판정.

    None 뿐 아니라 NaN 도 잡아야 한다.
    Silver 를 Parquet 로 왕복하면 float 컬럼의 None 은 NaN 으로 돌아오기 때문에
    `is None` 만으로는 걸러지지 않는다. 그대로 두면 co2_now 에 NaN 이 들어가
    모델 입력이 오염된다.
    """
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return False


def _clean(value: Any) -> float | None:
    """보조 변수용. NaN 을 None 으로 정규화한다."""
    return None if _is_missing(value) else float(value)


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _stdev(values: list[float]) -> float | None:
    """표본 표준편차. 포인트가 2개 미만이면 계산하지 않는다."""
    if len(values) < 2:
        return None
    m = sum(values) / len(values)
    var = sum((v - m) ** 2 for v in values) / (len(values) - 1)
    return math.sqrt(var)


def _window_values(
    series: list[tuple[datetime, float]],
    idx: int,
    window_sec: int,
) -> list[float]:
    """
    series[idx] 시점 기준 직전 window_sec 초 안의 값들 (자신 포함).

    시간 기반이므로 구멍이 있으면 포인트가 적게 들어온다.
    그것이 정확한 동작이다 — 없는 데이터를 있는 척하지 않는다.
    """
    t_end = series[idx][0]
    t_start = t_end - timedelta(seconds=window_sec)

    out: list[float] = []
    for i in range(idx, -1, -1):
        t, v = series[i]
        if t < t_start:
            break
        out.append(v)
    return out


def _slope(
    series: list[tuple[datetime, float]],
    idx: int,
) -> tuple[float | None, float | None]:
    """
    직전 포인트 대비 변화율. 단위는 ppm/분.

    Returns:
        (slope, interval_sec)

    간격이 너무 벌어지면(MAX_SLOPE_INTERVAL_SEC 초과) '직전 대비'라고
    보기 어려우므로 null 로 둔다. 억지로 계산하면 왜곡된 급상승이 잡힌다.
    """
    if idx == 0:
        return None, None

    t_prev, v_prev = series[idx - 1]
    t_now, v_now = series[idx]
    interval = (t_now - t_prev).total_seconds()

    if interval < MIN_SLOPE_INTERVAL_SEC or interval > MAX_SLOPE_INTERVAL_SEC:
        return None, interval

    return (v_now - v_prev) / (interval / 60.0), interval


def build(
    silver_rows: Iterable[dict[str, Any]],
    partition_start: datetime | None = None,
    partition_end: datetime | None = None,
) -> list[GasFeatureRow]:
    """
    Silver 행 -> Feature 행.

    Args:
        silver_rows:     lookback 을 포함한 Silver 행 (event_time 오름차순 아니어도 됨)
        partition_start: 저장 대상 구간 시작 (이 이전은 lookback 용으로만 씀)
        partition_end:   저장 대상 구간 끝

    파티션 경계 처리:
        avg_5m 계산에 이전 데이터가 필요하므로 lookback 을 함께 읽되,
        결과는 [partition_start, partition_end) 범위만 반환한다.
        이렇게 해야 자정 근처 행도 정확하고, 중복 저장도 없다.
    """
    # 기기별로 분리 — 다른 기기의 값이 window 에 섞이면 안 된다
    by_device: dict[str, list[dict[str, Any]]] = {}
    for row in silver_rows:
        by_device.setdefault(row["source_system"], []).append(row)

    features: list[GasFeatureRow] = []

    for device_id, rows in by_device.items():
        rows.sort(key=lambda r: r["event_time"])

        # co2 가 있는 행만 시계열로 삼는다.
        # 결측 시점은 건너뛰고 앞뒤로 이어간다.
        series: list[tuple[datetime, float]] = []
        kept: list[dict[str, Any]] = []
        for r in rows:
            co2 = r.get("co2_ppm")
            if _is_missing(co2):
                continue
            series.append((r["event_time"], float(co2)))
            kept.append(r)

        for idx, row in enumerate(kept):
            event_time = row["event_time"]

            # lookback 구간은 계산에만 쓰고 저장하지 않는다
            if partition_start and event_time < partition_start:
                continue
            if partition_end and event_time >= partition_end:
                continue

            w1 = _window_values(series, idx, WINDOW_1M_SEC)
            w5 = _window_values(series, idx, WINDOW_5M_SEC)
            slope, interval = _slope(series, idx)

            features.append(GasFeatureRow(
                event_id=row["event_id"],
                device_id=device_id,
                zone_id=row.get("zone_id"),
                event_time=event_time,
                co2_now=series[idx][1],
                co2_avg_1m=_mean(w1),
                co2_avg_5m=_mean(w5),
                co2_slope=slope,
                co2_std_5m=_stdev(w5),
                temp_now=_clean(row.get("temperature_c")),
                humidity_now=_clean(row.get("humidity_pct")),
                hour=event_time.hour,
                dayofweek=event_time.weekday(),
                points_in_5m=len(w5),
                slope_interval_sec=interval,
            ))

    features.sort(key=lambda f: (f.device_id, f.event_time))
    return features
