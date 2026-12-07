from __future__ import annotations

import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from workbench_api.routers.datasets import router as datasets_router
from workbench_api.routers.export import router as export_router
from workbench_api.routers.pipelines import router as pipelines_router
from workbench_api.routers.stats import router as stats_router
from workbench_api.routers.viz import router as viz_router

app = FastAPI(
    title="Data Workbench API",
    version="0.2.0",
    description="High-scale out-of-core DuckDB + Polars + Arrow IPC + DAG backend",
)

allowed_origins = os.environ.get(
    "CORS_ORIGINS",
    "http://localhost:3000,http://127.0.0.1:3000",
).split(",")

app.add_middleware(GZipMiddleware, minimum_size=1024)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in allowed_origins if o.strip()],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=[
        "X-Total-Rows",
        "X-Compute-Mode",
        "X-Query-Ms",
        "X-Offset",
        "X-Limit",
        "X-Cache-Key",
    ],
)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}


for prefix in ("", "/api", "/api/v1"):
    app.include_router(datasets_router, prefix=prefix)
    app.include_router(pipelines_router, prefix=prefix)
    app.include_router(viz_router, prefix=prefix)
    app.include_router(stats_router, prefix=prefix)
    app.include_router(export_router, prefix=prefix)
