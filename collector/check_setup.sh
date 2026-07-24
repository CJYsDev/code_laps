#!/usr/bin/env bash
# 압축 해제 후 파일이 제대로 있는지 확인한다.
# 사용: bash collector/check_setup.sh   (collector 가 보이는 위치에서)

set -u
FAIL=0

echo "=== 1) 실행 위치 확인 ==="
if [ ! -d "collector" ]; then
  echo "  [실패] 현재 위치에 collector 폴더가 없습니다."
  echo "         collector 의 '한 단계 위'에서 실행하세요."
  exit 1
fi
echo "  [OK] collector 폴더 발견"

echo
echo "=== 2) 필수 파일 확인 ==="
FILES="
config.py
main.py
core/__init__.py
core/envelope.py
core/time_utils.py
core/device_registry.py
core/storage/__init__.py
core/storage/paths.py
core/storage/bronze.py
core/storage/silver.py
core/storage/feature.py
core/storage/dlq.py
core/storage/quarantine.py
domains/__init__.py
domains/gas/__init__.py
domains/gas/constants.py
domains/gas/schema.py
domains/gas/router.py
domains/gas/rules.py
domains/gas/silver.py
domains/gas/silver_schema.py
domains/gas/feature.py
domains/gas/feature_config.py
domains/gas/feature_schema.py
domains/gas/device_master.py
domains/gas/device_master.json
jobs/__init__.py
jobs/bronze_to_silver.py
jobs/silver_to_feature.py
tools/__init__.py
tools/replay_gas.py
"
MISSING=0
for f in $FILES; do
  if [ ! -f "collector/$f" ]; then
    echo "  [없음] collector/$f"
    MISSING=$((MISSING+1))
  fi
done
if [ "$MISSING" -eq 0 ]; then
  echo "  [OK] 31개 파일 모두 존재"
else
  echo "  [실패] $MISSING 개 파일 없음"
  FAIL=1
fi

echo
echo "=== 3) 패키지 확인 ==="
for pkg in fastapi pydantic pandas pyarrow; do
  if python -c "import $pkg" 2>/dev/null; then
    echo "  [OK] $pkg"
  else
    echo "  [없음] $pkg  ->  pip install $pkg"
    FAIL=1
  fi
done

echo
echo "=== 4) import 확인 ==="
if python -c "from collector.domains.gas.router import handle_gas_event" 2>/dev/null; then
  echo "  [OK] 모듈 로드 성공"
else
  echo "  [실패] 모듈 로드 실패"
  python -c "from collector.domains.gas.router import handle_gas_event" 2>&1 | tail -3
  FAIL=1
fi

echo
if [ "$FAIL" -eq 0 ]; then
  echo "준비 완료. 다음 명령을 실행하세요:"
  echo "  python -m collector.tools.replay_gas"
  echo "  python -m collector.jobs.bronze_to_silver --date 2026-06-04"
  echo "  python -m collector.jobs.silver_to_feature --date 2026-06-04"
else
  echo "위 문제를 해결한 뒤 다시 실행하세요."
fi
