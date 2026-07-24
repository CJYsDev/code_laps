"""
Feature Dataset 적재.

Silver 와 같은 방식 — Parquet, 파티션 단위 overwrite, 멱등성.

Feature 는 파생 결과물이므로 Silver 본체에는 넣지 않는다(줄기세포 원칙).
Silver 를 읽어 그때그때 만든다.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd

from collector.config import LAKE_BASE, is_object_storage
from collector.core.time_utils import partition_keys


def feature_path(dataset: str, partition_date: datetime) -> str:
    y, m, d = partition_keys(partition_date)
    return "/".join([
        LAKE_BASE.rstrip("/"), "feature",
        f"dataset={dataset}",
        f"year={y}", f"month={m}", f"day={d}",
        "part-0.parquet",
    ])


def write_partition(dataset: str, partition_date: datetime, rows: list[dict]) -> str:
    if is_object_storage():
        raise NotImplementedError(
            "object storage 는 아직 미구현입니다. LAKE_BASE 를 로컬 경로로 두세요."
        )
    path = Path(feature_path(dataset, partition_date))
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)
    return str(path)


def read_partition(dataset: str, partition_date: datetime) -> pd.DataFrame:
    path = Path(feature_path(dataset, partition_date))
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)
