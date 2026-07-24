# Collector — 가스 도메인 메달리온 파이프라인

Bronze → Silver → Feature 까지 구현. 설계 결정 근거는 [`DECISIONS.md`](DECISIONS.md) 참조.

## 구조

```
collector/
├─ config.py                    LAKE_BASE, SOURCE_TZ (전환 시 여기만)
├─ main.py                      FastAPI 앱
├─ core/                        전 도메인 공통 (event_type 을 모름)
│  ├─ envelope.py               EventEnvelope + 시각 sanity check
│  ├─ time_utils.py             to_utc()
│  ├─ device_registry.py        등록 디바이스 화이트리스트
│  └─ storage/
│     ├─ paths.py               파티션 경로 규약
│     ├─ bronze.py              JSONL append (+ 지각 분리)
│     ├─ silver.py              Parquet 파티션 overwrite
│     ├─ feature.py             Parquet 파티션 overwrite
│     ├─ dlq.py                 수신 단계 격리
│     └─ quarantine.py          정제 단계 격리
├─ domains/gas/
│  ├─ constants.py              EVENT_TYPE, SCHEMA_VERSION, 단위
│  ├─ schema.py                 수신 검증 (관대)
│  ├─ router.py                 POST /ingest/gas
│  ├─ rules.py                  물리 범위 규칙 테이블
│  ├─ silver.py                 7단계 정제
│  ├─ silver_schema.py          Silver 출력 계약
│  ├─ feature.py                CO2 파생변수
│  ├─ feature_config.py         window 크기 등 상수
│  ├─ feature_schema.py         Feature 출력 계약
│  ├─ device_master.py          기준정보 로더
│  └─ device_master.json        더미 마스터 (DB 로 교체 예정)
├─ jobs/
│  ├─ bronze_to_silver.py       --date 파라미터
│  └─ silver_to_feature.py      --date 파라미터 (+ lookback)
└─ tools/
   └─ replay_gas.py             더미 30건 생성/전송
```

**새 도메인 추가** = `domains/` 밑에 폴더 하나 + `main.py`에 라우터 한 줄. `core/`는 손대지 않는다.

## 실행

```bash
pip install fastapi pydantic uvicorn pandas pyarrow

# 1) Bronze 적재
python -m collector.tools.replay_gas
# 또는 서버 띄우고
uvicorn collector.main:app --reload
python -m collector.tools.replay_gas --http

# 2) Silver 배치
python -m collector.jobs.bronze_to_silver --date 2026-07-24

# 3) Feature 배치
python -m collector.jobs.silver_to_feature --date 2026-07-24
```

## 검증된 동작

| 케이스 | 결과 |
|---|---|
| CO2 1850 (고농도) | **Silver 유지** — 위험하지만 물리적으로 가능 |
| LEL 353 | **Quarantine** — 물리 불가능 (0~100%) |
| CO2 `"오류"` | **DLQ** — 수신 단계 파싱 불가 |
| device_id 누락 | **DLQ** |
| 측정값 null | **Silver 유지** + 결측 플래그 (임퓨테이션 없음) |
| 같은 event_id 중복 | 하나만 유지 |
| 미래 시각 / 1970년 | **DLQ** — 봉투 시각 sanity 실패 |
| 20분 통신 공백 | slope=null (가짜 급상승 방지), avg5m 이 stale 값 배제 |
| 파티션 경계 (자정) | lookback 으로 정확히 계산 (없으면 6.8ppm 오차) |
| 배치 4회 재실행 | Silver 26행 / Feature 26행 유지 (멱등) |

## Feature Dataset

| 파생변수 | 설명 |
|---|---|
| `co2_now` | 현재값 |
| `co2_avg_1m` / `co2_avg_5m` | 이동평균 — **시간 기반 window** |
| `co2_slope` | 변화율 (ppm/분). 간격 10분 초과 시 null |
| `co2_std_5m` | 변동성 |
| `temp_now` / `humidity_now` | 보조 변수 |
| `hour` / `dayofweek` | 시간 파생 |
| `points_in_5m` | window 내 포인트 수 (신뢰도 판단용) |

Label 컬럼은 없다 — 정답은 운영자 피드백에서 와서 Training Dataset 에서 결합된다.

## DLQ vs Quarantine

발생 단계가 달라 재처리 방식이 다르다.

- **DLQ** — 수신 시점 형식 불량. 매핑을 고쳐 재투입
- **Quarantine** — 정제 중 데이터로서 말이 안 되는 행. 규칙을 고쳐 재실행

## 환경변수

| 변수 | 기본값 | 용도 |
|---|---|---|
| `LAKE_BASE` | `./lakehouse` | MinIO/S3 전환 시 여기만 변경 |
| `GAS_SOURCE_TZ` | `Asia/Seoul` | naive datetime 해석 기준 |
| `LATE_THRESHOLD_SEC` | `300` | 지각 판정 임계값 |
| `DEVICE_MASTER_PATH` | 내장 JSON | 기준정보 소스 |

## 확인 대기 항목이 걸린 곳

담당자 답변이 오면 **로직이 아니라 값만** 고치면 된다.

| 항목 | 파일 |
|---|---|
| water=1 상시 | `rules.py: WATER_MAPPING_VERIFIED` |
| o2/co/h2s/lel 상수 0 | `rules.py: CONSTANT_ZERO_FIELDS` |
| 물리 상하한 | `rules.py: PHYSICAL_RANGE` |
| window 크기 | `feature_config.py` |
| event_id 발급 주체 | `envelope.py: make_event_id` |
| 기준정보 소스 | `device_master.py: _load()` |
| 미등록 디바이스 정책 | `router.py` |

## 다음 단계

1. MinIO 전환 — `LAKE_BASE` 변경 + `_append_line` / `write_partition` 구현
2. cron 연결 → Airflow
3. Training Dataset (운영자 피드백 UI 개발 후)



---

DuckDB로 파싱 후 데이터 확인

```
.venv/bin/python -m collector.tools.inspect_silver              # 수치 요약 + 그래프
.venv/bin/python -m collector.tools.inspect_silver --no-chart   # 수치만
.venv/bin/python -m collector.tools.inspect_silver --event-type gas.reading --out chart.png
```