"""
Bronze -> Silver 배치.

Airflow 대비 설계:
    - --date 파라미터로 처리 범위를 외부에서 받는다 (backfill 이 공짜로 따라옴)
    - 상태를 스크립트 안에 저장하지 않는다 (마지막 처리 시각 등)
    - 파티션 overwrite + event_id dedup 으로 멱등성 확보
    - 함수 단위로 쪼개 Task 에 그대로 매핑된다

사용:
    python -m collector.jobs.bronze_to_silver --date 2026-07-24
    python -m collector.jobs.bronze_to_silver --date 2026-07-24 --domain gas
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from collector.config import LAKE_BASE
from collector.core.storage import quarantine, silver as silver_store
from collector.core.time_utils import partition_keys
from collector.domains.gas.silver import transform as gas_silver
from collector.domains.gas.constants import EVENT_TYPE as GAS_EVENT_TYPE

log = logging.getLogger(__name__)

# 도메인 추가 시 여기에 한 줄. jobs 파일이 도메인 수만큼 늘지 않는다.
DOMAINS = {
    "gas": (GAS_EVENT_TYPE, gas_silver.refine),
}


def read_bronze_partition(event_type: str, target: datetime) -> list[dict]:
    """
    해당 날짜의 Bronze 를 읽는다.

    메인 Raw + 지각 Raw(target_date 가 이 날짜인 것)를 함께 읽는다.
    중복 제거는 refine() 이 event_id 로 처리한다.
    """
    y, m, d = partition_keys(target)
    base = LAKE_BASE.rstrip("/")
    records: list[dict] = []

    # 메인 Raw
    main = Path(f"{base}/raw/event_type={event_type}/year={y}/month={m}/day={d}/events.jsonl")
    if main.exists():
        with main.open(encoding="utf-8") as f:
            records.extend(json.loads(line) for line in f if line.strip())
        log.info("메인 Raw: %d건", len(records))

    # 지각 Raw — target_date 가 이 날짜인 모든 arrival_date 를 긁는다
    late_root = Path(f"{base}/raw/late/event_type={event_type}")
    if late_root.exists():
        n_before = len(records)
        for late_file in late_root.glob(f"arrival_date=*/target_date={y}-{m}-{d}/events.jsonl"):
            with late_file.open(encoding="utf-8") as f:
                records.extend(json.loads(line) for line in f if line.strip())
        if len(records) > n_before:
            log.info("지각 Raw: %d건", len(records) - n_before)

    return records


def run(domain: str, target: datetime) -> dict[str, int]:
    """한 도메인 / 한 파티션 처리. 재실행해도 결과가 같다."""
    if domain not in DOMAINS:
        raise SystemExit(f"알 수 없는 도메인: {domain} (가능: {list(DOMAINS)})")

    event_type, refine_fn = DOMAINS[domain]

    bronze_records = read_bronze_partition(event_type, target)
    if not bronze_records:
        log.warning("Bronze 파티션이 비어 있습니다: %s %s", event_type, target.date())
        return {"read": 0, "silver": 0, "quarantine": 0}

    rows, quarantined = refine_fn(bronze_records)

    # 파티션 overwrite — 재실행 시 중복이 쌓이지 않는다
    if rows:
        path = silver_store.write_partition(
            event_type, target, [r.model_dump() for r in rows]
        )
        log.info("Silver: %d건 -> %s", len(rows), path)

    if quarantined:
        path = quarantine.write_partition(event_type, target, quarantined)
        log.warning("Quarantine: %d건 -> %s", len(quarantined), path)

    return {
        "read": len(bronze_records),
        "silver": len(rows),
        "quarantine": len(quarantined),
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="처리 대상 날짜 (YYYY-MM-DD, UTC 기준)")
    ap.add_argument("--domain", default="gas", choices=list(DOMAINS))
    args = ap.parse_args()

    target = datetime.fromisoformat(args.date).replace(tzinfo=timezone.utc)
    result = run(args.domain, target)

    print(f"\n[{args.domain}] {args.date}")
    print(f"  Bronze 읽음  : {result['read']}")
    print(f"  Silver 적재  : {result['silver']}")
    print(f"  Quarantine   : {result['quarantine']}")


if __name__ == "__main__":
    main()
