# Lakehouse 데이터 예시

실제 `lakehouse/` 산출물(`*.jsonl`, `*.parquet`)은 데이터이므로 `.gitignore`로 추적하지 않습니다.
대신 `.env.example`처럼 **형태(schema)만** 이 디렉터리에 예시로 커밋합니다.

## 레이어별 예시

| 레이어 | 예시 파일 | 실제 저장 포맷 | 파티션 경로 |
|--------|-----------|----------------|-------------|
| raw (late) | [raw.jsonl.example](raw.jsonl.example) | JSONL | `raw/late/event_type=<type>/arrival_date=<d>/target_date=<d>/events.jsonl` |
| silver | [silver.example.json](silver.example.json) | **Parquet** | `silver/event_type=<type>/year=/month=/day=/part-0.parquet` |
| feature | [feature.example.json](feature.example.json) | **Parquet** | `feature/dataset=<name>/year=/month=/day=/part-0.parquet` |
| dlq | [dlq.jsonl.example](dlq.jsonl.example) | JSONL | `dlq/event_type=<type>/year=/month=/day=/events.jsonl` |
| quarantine | [quarantine.jsonl.example](quarantine.jsonl.example) | JSONL | `quarantine/event_type=<type>/year=/month=/day=/events.jsonl` |

> `silver` / `feature`는 디스크에서는 Parquet(바이너리)입니다. 사람이 읽을 수 있도록
> row 한 건을 JSON으로 표현했으며, 키 = 컬럼명입니다.

## 흐름

```
raw(envelope) ──validate──> silver ──feature 계산──> feature
                  │
                  ├─ 스키마 실패 ─> dlq
                  └─ 물리 범위 실패 ─> quarantine
```
