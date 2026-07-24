"""
Silver Parquet 적재.

Bronze 가 append-only 였다면 Silver 는 파티션 단위 overwrite 다.
같은 날짜로 몇 번을 돌려도 결과가 같아야 한다(멱등성).

멱등성이 확보되는 구조:
    파티션 overwrite + event_id dedup
    -> 재실행해도 중복이 생기지 않는다
    -> 지각 데이터 재처리도 같은 방식으로 처리된다

파티션 키는 event_time (UTC 기준 year/month/day).
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd

from collector.config import LAKE_BASE, is_object_storage
from collector.core.time_utils import partition_keys


def silver_path(event_type: str, event_time: datetime) -> str:
    y, m, d = partition_keys(event_time)
    return "/".join([
        LAKE_BASE.rstrip("/"), "silver",
        f"event_type={event_type}",
        f"year={y}", f"month={m}", f"day={d}",
        "part-0.parquet",
    ])


def write_partition(
    event_type: str,
    partition_date: datetime,
    rows: list[dict],
) -> str:
    """
    한 파티션을 통째로 덮어쓴다.

    append 가 아니라 overwrite 인 이유:
        재실행 시 중복이 쌓이지 않게 하려면 그 파티션을 다시 만드는 게 맞다.
        범위를 파티션으로 제한하므로 다른 날짜는 건드리지 않는다.
    """
    if is_object_storage():
        raise NotImplementedError(
            "object storage 는 아직 미구현입니다. LAKE_BASE 를 로컬 경로로 두세요."
        )

    path = Path(silver_path(event_type, partition_date))
    path.parent.mkdir(parents=True, exist_ok=True)

    df = pd.DataFrame(rows)
    df.to_parquet(path, index=False)
    return str(path)


def read_partition(event_type: str, partition_date: datetime) -> pd.DataFrame:
    path = Path(silver_path(event_type, partition_date))
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)
