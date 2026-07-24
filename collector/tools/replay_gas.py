"""
가스 더미 데이터 리플레이.

IoT 가 아직 없으므로, 원천 데이터 패턴을 본뜬 30건을 만들어
Collector 로 쏜다. 나중에 실DB 리플레이나 실제 IoT 로 교체된다.

30건 구성:
    정상    26건 — CO2 560~590 자연 변동, 1분 간격
    고농도   2건 — CO2 1850. 형식은 정상이므로 Bronze 로 가야 한다
    형식불량 2건 — CO2 "오류" / device_id 누락. DLQ 로 가야 한다

사용:
    python -m collector.tools.replay_gas                 # 직접 호출(HTTP 없이)
    python -m collector.tools.replay_gas --http          # 실행중인 서버로 전송
    python -m collector.tools.replay_gas --date 2026-06-04
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta

DEVICE_ID = "88a29e8065aa"
BASE_URL = "http://localhost:8000/ingest/gas"


def build_records(start: datetime) -> list[dict]:
    """30건 생성. 1분 간격."""
    rng = random.Random(42)  # 재현 가능하게 고정
    records: list[dict] = []

    co2 = 572.0
    for i in range(26):
        # 랜덤워크로 자연스러운 변동
        co2 += rng.uniform(-6, 6)
        co2 = max(555.0, min(595.0, co2))
        ts = start + timedelta(minutes=i)
        records.append({
            "device_id": DEVICE_ID,
            "o2": 21,
            "co": 0,
            "co2": round(co2),
            "h2s": 0,
            "lel": 0,
            "temperature": 27 + rng.choice([-1, 0, 0, 1]),
            "humidity": 42 + rng.choice([-2, -1, 0, 1, 2]),
            "water": 1,  # 상시 1 — 매핑 확인 대기
            "measured_at": ts.isoformat(),
        })

    # 고농도 2건 — 형식은 정상이므로 Bronze 로 가야 한다
    for i in range(26, 28):
        ts = start + timedelta(minutes=i)
        records.append({
            "device_id": DEVICE_ID,
            "o2": 21, "co": 0, "co2": 1850, "h2s": 0, "lel": 353,
            "temperature": 29, "humidity": 45, "water": 1,
            "measured_at": ts.isoformat(),
        })

    # 형식불량 2건 — DLQ 로 가야 한다
    ts = start + timedelta(minutes=28)
    records.append({
        "device_id": DEVICE_ID,
        "o2": 21, "co": 0, "co2": "오류", "h2s": 0, "lel": 0,
        "temperature": 27, "humidity": 42, "water": 1,
        "measured_at": ts.isoformat(),
    })

    ts = start + timedelta(minutes=29)
    records.append({
        # device_id 누락
        "o2": 21, "co": 0, "co2": 570, "h2s": 0, "lel": 0,
        "temperature": 27, "humidity": 42, "water": 1,
        "measured_at": ts.isoformat(),
    })


    # --- 검증용 추가 케이스 ---

    # 미등록 디바이스 (형식은 정상) -> unregistered
    records.append({
        "device_id": "a1b2c3d4e5f6",
        "o2": 21, "co": 0, "co2": 570, "h2s": 0, "lel": 0,
        "temperature": 27, "humidity": 42, "water": 1,
        "measured_at": (start + timedelta(minutes=30)).isoformat(),
    })

    # 측정값 결측 -> Silver 유지 + missing 플래그
    records.append({
        "device_id": DEVICE_ID,
        "o2": 21, "co": 0, "co2": None, "h2s": 0, "lel": 0,
        "temperature": None, "humidity": 42, "water": 1,
        "measured_at": (start + timedelta(minutes=31)).isoformat(),
    })

    # 음수 -> quarantine
    records.append({
        "device_id": DEVICE_ID,
        "o2": 21, "co": 0, "co2": -5, "h2s": 0, "lel": 0,
        "temperature": 27, "humidity": 42, "water": 1,
        "measured_at": (start + timedelta(minutes=32)).isoformat(),
    })

    # water 범위 밖 -> quarantine
    records.append({
        "device_id": DEVICE_ID,
        "o2": 21, "co": 0, "co2": 570, "h2s": 0, "lel": 0,
        "temperature": 27, "humidity": 42, "water": 7,
        "measured_at": (start + timedelta(minutes=33)).isoformat(),
    })

    return records


def replay_direct(records: list[dict]) -> dict[str, int]:
    """HTTP 없이 핸들러를 직접 호출. 서버 없이 검증할 때 사용."""
    from collector.domains.gas.ingest.router import handle_gas_event

    counts = {"accepted": 0, "dlq": 0, "unregistered": 0}
    for rec in records:
        result, _ = handle_gas_event(rec)
        counts[result] += 1
    return counts


def replay_http(records: list[dict], url: str) -> dict[str, int]:
    """실행중인 FastAPI 서버로 전송."""
    import urllib.request

    counts = {"accepted": 0, "dlq": 0, "unregistered": 0, "error": 0}
    for rec in records:
        body = json.dumps(rec, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url, data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req) as resp:
                payload = json.loads(resp.read())
                counts[payload.get("result", "error")] += 1
        except Exception as e:
            # 403(unregistered) 등은 예외로 올라온다
            body_txt = getattr(e, "read", lambda: b"")()
            try:
                payload = json.loads(body_txt)
                counts[payload.get("result", "error")] += 1
            except Exception:
                counts["error"] += 1
    return counts


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-06-04",
                    help="시작 날짜 (YYYY-MM-DD). 멱등 재실행용 파라미터.")
    ap.add_argument("--time", default="10:00:00", help="시작 시각 (HH:MM:SS)")
    ap.add_argument("--http", action="store_true",
                    help="실행중인 서버로 HTTP 전송 (기본은 직접 호출)")
    ap.add_argument("--url", default=BASE_URL)
    args = ap.parse_args()

    start = datetime.fromisoformat(f"{args.date}T{args.time}")
    records = build_records(start)

    print(f"생성: {len(records)}건 (시작 {start.isoformat()} KST)")

    if args.http:
        counts = replay_http(records, args.url)
    else:
        counts = replay_direct(records)

    print("결과:", counts)
    print()
    print("기대값: accepted=28 (정상26 + 고농도2), dlq=2, unregistered=0")


if __name__ == "__main__":
    main()
