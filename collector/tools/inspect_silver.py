"""
Silver 데이터 점검 도구.

Silver 파티션(Parquet)을 DuckDB 로 직접 읽어서
    1) 수치 요약(건수/기간/센서별 min·max·avg, quality_status 분포)을 터미널에 출력하고
    2) 시계열 그래프(CO2 / 온도 / 습도)를 PNG 로 저장한다.

Parquet 를 별도 로딩 없이 glob 로 바로 질의하므로, 파티션이 늘어나도 그대로 동작한다.

사용법:
    python -m collector.tools.inspect_silver
    python -m collector.tools.inspect_silver --event-type gas.reading --out chart.png
    LAKE_BASE=./lakehouse python -m collector.tools.inspect_silver --no-chart
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb

LAKE_BASE = os.getenv("LAKE_BASE", "./lakehouse")


def silver_glob(event_type: str) -> str:
    base = LAKE_BASE.rstrip("/")
    return f"{base}/silver/event_type={event_type}/*/*/*/*.parquet"


def raw_glob(event_type: str) -> str:
    # raw/late/event_type=.../arrival_date=.../target_date=.../events.jsonl
    # DuckDB 는 한 경로에 '**' 를 하나만 허용 -> event_type 은 쿼리에서 필터.
    base = LAKE_BASE.rstrip("/")
    return f"{base}/raw/**/events.jsonl"


def _rel(con: duckdb.DuckDBPyConnection, glob: str):
    # read_parquet(..., hive_partitioning) 로 year/month/day 파티션 컬럼도 같이 노출
    return con.read_parquet(glob, hive_partitioning=True)


def print_summary(con: duckdb.DuckDBPyConnection, glob: str) -> None:
    con.register_filesystem  # noqa: B018 (touch to keep type checkers quiet)

    print("=" * 64)
    print(f"소스: {glob}")
    print("=" * 64)

    total = con.sql(
        f"SELECT count(*) AS rows FROM read_parquet('{glob}', hive_partitioning=true)"
    ).fetchone()[0]
    print(f"\n총 행 수: {total:,}")

    print("\n[ 기간 (event_time, UTC) ]")
    con.sql(
        f"""
        SELECT min(event_time) AS "시작",
               max(event_time) AS "끝"
        FROM read_parquet('{glob}', hive_partitioning=true)
        """
    ).show()

    print("[ quality_status 분포 ]")
    con.sql(
        f"""
        SELECT quality_status AS "상태", count(*) AS "건수"
        FROM read_parquet('{glob}', hive_partitioning=true)
        GROUP BY quality_status
        ORDER BY "건수" DESC
        """
    ).show()

    print("[ 센서 수치 요약 (min / avg / max) ]")
    con.sql(
        f"""
        SELECT
            round(min(co2_ppm), 1)       AS co2_min,
            round(avg(co2_ppm), 1)       AS co2_avg,
            round(max(co2_ppm), 1)       AS co2_max,
            round(min(temperature_c), 1) AS temp_min,
            round(avg(temperature_c), 1) AS temp_avg,
            round(max(temperature_c), 1) AS temp_max,
            round(min(humidity_pct), 1)  AS hum_min,
            round(avg(humidity_pct), 1)  AS hum_avg,
            round(max(humidity_pct), 1)  AS hum_max
        FROM read_parquet('{glob}', hive_partitioning=true)
        """
    ).show()

    print("[ 최근 5건 미리보기 ]")
    con.sql(
        f"""
        SELECT event_time, zone_id, co2_ppm, temperature_c, humidity_pct, quality_status
        FROM read_parquet('{glob}', hive_partitioning=true)
        ORDER BY event_time DESC
        LIMIT 5
        """
    ).show()


def print_missing(
    con: duckdb.DuckDBPyConnection, silver: str, raw: str, event_type: str
) -> None:
    """
    결측치 점검: raw 원본과 silver 를 나란히 확인한다.

    설계 원칙(silver.py)상 결측은 임퓨테이션하지 않고 NULL 로 두되
    missing_fields / missing_count / has_core_missing 플래그만 세운다.
    -> raw 의 NULL 개수와 silver 의 NULL 개수가 일치해야 정상.
    """
    print("\n" + "=" * 64)
    print("결측치 점검 (raw ↔ silver)")
    print("=" * 64)

    print("\n[ silver — 컬럼별 NULL 개수 ]")
    con.sql(
        f"""
        SELECT
            sum(co2_ppm IS NULL)::INT       AS co2_null,
            sum(temperature_c IS NULL)::INT AS temp_null,
            sum(humidity_pct IS NULL)::INT  AS hum_null,
            sum(has_core_missing::INT)::INT AS core_missing,
            count(*)                        AS total
        FROM read_parquet('{silver}', hive_partitioning=true)
        """
    ).show()

    print("[ silver — 결측 있는 행 (missing_count > 0) ]")
    con.sql(
        f"""
        SELECT event_time, missing_fields, missing_count, has_core_missing,
               co2_ppm, temperature_c
        FROM read_parquet('{silver}', hive_partitioning=true)
        WHERE missing_count > 0
        ORDER BY event_time
        """
    ).show()

    try:
        raw_nulls = con.sql(
            f"""
            SELECT count(*) FILTER (WHERE payload.co2 IS NULL)         AS raw_co2_null,
                   count(*) FILTER (WHERE payload.temperature IS NULL) AS raw_temp_null,
                   count(*) AS raw_rows
            FROM read_json_auto('{raw}')
            WHERE event_type = '{event_type}'
            """
        )
        print(
            "[ raw — 원본 payload NULL 개수 (대조용) ]\n"
            "  임퓨테이션 금지 원칙상 raw NULL 수 == silver NULL 수 여야 정상"
        )
        raw_nulls.show()
    except duckdb.Error as e:
        print(f"[ raw 파일을 찾지 못해 대조는 건너뜁니다: {e} ]")


def save_chart(con: duckdb.DuckDBPyConnection, glob: str, out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")  # headless
    import matplotlib.pyplot as plt

    df = con.sql(
        f"""
        SELECT event_time, co2_ppm, temperature_c, humidity_pct
        FROM read_parquet('{glob}', hive_partitioning=true)
        ORDER BY event_time
        """
    ).df()

    if df.empty:
        print("그래프: 데이터가 없어 건너뜁니다.")
        return

    fig, (ax_co2, ax_env) = plt.subplots(2, 1, figsize=(11, 7), sharex=True)

    ax_co2.plot(df["event_time"], df["co2_ppm"], color="#d1495b", lw=1.3)
    ax_co2.set_ylabel("CO2 (ppm)")
    ax_co2.set_title("Silver - gas.reading time series")
    ax_co2.grid(alpha=0.3)

    ax_env.plot(df["event_time"], df["temperature_c"], color="#3a7ca5", lw=1.3, label="temp (C)")
    ax_env.plot(df["event_time"], df["humidity_pct"], color="#8cb369", lw=1.3, label="humidity (%)")
    ax_env.set_ylabel("temp / humidity")
    ax_env.set_xlabel("event_time (UTC)")
    ax_env.grid(alpha=0.3)
    ax_env.legend(loc="upper right")

    fig.autofmt_xdate()
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=120)
    print(f"\n그래프 저장: {out}  ({len(df):,} points)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Silver Parquet 점검 (DuckDB)")
    parser.add_argument("--event-type", default="gas.reading")
    parser.add_argument("--out", default="lakehouse/_inspect/silver.png", help="그래프 PNG 경로")
    parser.add_argument("--no-chart", action="store_true", help="수치 요약만 출력")
    parser.add_argument("--missing", action="store_true", help="결측치 점검(raw↔silver) 출력")
    args = parser.parse_args()

    glob = silver_glob(args.event_type)
    con = duckdb.connect()

    print_summary(con, glob)
    if args.missing:
        print_missing(con, glob, raw_glob(args.event_type), args.event_type)
    if not args.no_chart:
        save_chart(con, glob, Path(args.out))


if __name__ == "__main__":
    main()
