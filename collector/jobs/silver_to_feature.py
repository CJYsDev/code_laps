"""
Silver -> Feature Dataset 배치.

파티션 경계 처리가 이 잡의 핵심이다.
avg_5m 은 이전 데이터가 필요하므로, 대상 날짜 + 직전 lookback 을 함께 읽고
계산한 뒤 대상 날짜 구간만 저장한다.

사용:
    python -m collector.jobs.silver_to_feature --date 2026-07-24
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timedelta, timezone

import pandas as pd

from collector.core.storage import feature as feature_store, silver as silver_store
from collector.domains.gas.feature import build as gas_feature
from collector.domains.gas.constants import EVENT_TYPE as GAS_EVENT_TYPE
from collector.domains.gas.feature.config import LOOKBACK_SEC

log = logging.getLogger(__name__)

DOMAINS = {
    "gas": {
        "event_type": GAS_EVENT_TYPE,
        "dataset": "gas_feature",
        "build": gas_feature.build,
        "lookback_sec": LOOKBACK_SEC,
    },
}


def read_silver_with_lookback(
    event_type: str,
    target: datetime,
    lookback_sec: int,
) -> list[dict]:
    """
    대상 날짜 + lookback 구간의 Silver 를 읽는다.

    lookback 이 전날로 넘어가면 전날 파티션도 함께 읽는다.
    이 데이터는 window 계산에만 쓰고 저장하지는 않는다.
    """
    frames: list[pd.DataFrame] = []

    # 대상 날짜
    df = silver_store.read_partition(event_type, target)
    if not df.empty:
        frames.append(df)
        log.info("Silver 대상 파티션: %d건", len(df))

    # lookback 이 전날에 걸치면 전날도 읽는다
    lookback_start = target - timedelta(seconds=lookback_sec)
    if lookback_start.date() < target.date():
        prev = silver_store.read_partition(event_type, target - timedelta(days=1))
        if not prev.empty:
            cutoff = pd.Timestamp(lookback_start)
            prev = prev[pd.to_datetime(prev["event_time"]) >= cutoff]
            if not prev.empty:
                frames.append(prev)
                log.info("Silver lookback(전일): %d건", len(prev))

    if not frames:
        return []

    combined = pd.concat(frames, ignore_index=True)
    records = combined.to_dict("records")

    # parquet 왕복 시 event_time 이 Timestamp 로 오므로 datetime 으로 되돌린다
    for r in records:
        if isinstance(r.get("event_time"), pd.Timestamp):
            r["event_time"] = r["event_time"].to_pydatetime()

    return records


def run(domain: str, target: datetime) -> dict[str, int]:
    if domain not in DOMAINS:
        raise SystemExit(f"알 수 없는 도메인: {domain} (가능: {list(DOMAINS)})")

    cfg = DOMAINS[domain]

    silver_rows = read_silver_with_lookback(
        cfg["event_type"], target, cfg["lookback_sec"]
    )
    if not silver_rows:
        log.warning("Silver 파티션이 비어 있습니다: %s", target.date())
        return {"read": 0, "feature": 0}

    # 저장 대상 구간 — lookback 은 계산에만 쓰고 이 범위만 저장한다
    partition_start = target.replace(hour=0, minute=0, second=0, microsecond=0)
    partition_end = partition_start + timedelta(days=1)

    rows = cfg["build"](
        silver_rows,
        partition_start=partition_start,
        partition_end=partition_end,
    )

    if rows:
        path = feature_store.write_partition(
            cfg["dataset"], target, [r.model_dump() for r in rows]
        )
        log.info("Feature: %d건 -> %s", len(rows), path)

    return {"read": len(silver_rows), "feature": len(rows)}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="처리 대상 날짜 (YYYY-MM-DD, UTC 기준)")
    ap.add_argument("--domain", default="gas", choices=list(DOMAINS))
    args = ap.parse_args()

    target = datetime.fromisoformat(args.date).replace(tzinfo=timezone.utc)
    result = run(args.domain, target)

    print(f"\n[{args.domain}] {args.date}")
    print(f"  Silver 읽음  : {result['read']} (lookback 포함)")
    print(f"  Feature 적재 : {result['feature']}")


if __name__ == "__main__":
    main()
