"""
Collector 진입점.

새 도메인 추가 = domains/ 밑에 폴더 하나 + 여기에 include_router 한 줄.
core/ 는 손대지 않는다.
"""

import logging

from fastapi import FastAPI

from collector.config import LAKE_BASE
from collector.domains.gas.ingest.router import router as gas_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)

app = FastAPI(title="IoT Collector", version="0.1.0")

app.include_router(gas_router)
# app.include_router(power_router)     # 예정
# app.include_router(worker_router)    # 예정


@app.get("/health")
def health():
    return {"status": "ok", "lake_base": LAKE_BASE}
