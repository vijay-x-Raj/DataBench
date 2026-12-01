from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import anyio
import duckdb
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from engine_core.dag.executor import inspect_pipeline_cache
from engine_core.storage.local_store import LocalDatasetStore
from engine_core.viz.aggregator import compute_viz_aggregation, query_mosaic_cube

router = APIRouter(prefix="/viz", tags=["viz"])
store = LocalDatasetStore()


class VizAggregateRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full_async"] = "sample_50k"
    chart_type: Literal[
        "histogram",
        "bar",
        "scatter",
        "heatmap_corr",
        "boxplot",
        "contingency",
        "pairplot",
        "parallel_coords",
        "timeseries",
        "qq",
    ]
    encodings: dict[str, Any] = Field(default_factory=dict)
    filters: list[dict[str, Any]] = Field(default_factory=list)


class MosaicCubeRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full_async"] = "sample_50k"
    active_brush: dict[str, Any] | None = None
    views: list[dict[str, Any]]


def _resolve_target_parquet(
    *,
    dataset_id: str,
    pipeline_id: str | None,
    node_key: str | None,
    branch: str,
    mode: str,
) -> tuple[Path, list[str]]:
    report = store.load_health_report(dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    if pipeline_id and node_key:
        graph = store.load_pipeline(pipeline_id)
        if graph:
            _, _, statuses, _ = inspect_pipeline_cache(
                store=store,
                dataset_id=dataset_id,
                nodes=graph["nodes"],
                compute_mode=mode,
            )
            match = next((s for s in statuses if s["node_key"] == node_key), None)
            if match and match["cache_hit"]:
                avail = match["branch_outputs"]
                chosen = branch if branch in avail else avail[0]
                pq = store.checkpoint_parquet_path(match["cache_key"], chosen)
                if pq.exists():
                    con = duckdb.connect(database=":memory:")
                    try:
                        cols = [str(r[0]) for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(pq)]).fetchall()]
                    finally:
                        con.close()
                    return pq, cols

    pq = store.sample_parquet_path(dataset_id) if mode == "sample_50k" else store.full_parquet_path(dataset_id)
    return pq, [c["name"] for c in report["columns"]]


@router.post("/aggregate")
async def viz_aggregate(body: VizAggregateRequest) -> dict[str, Any]:
    def _run() -> dict[str, Any]:
        pq, cols = _resolve_target_parquet(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return compute_viz_aggregation(
            parquet_path=pq,
            allowed_columns=cols,
            chart_type=body.chart_type,
            encodings=body.encodings,
            filters=body.filters,
        )

    try:
        return await anyio.to_thread.run_sync(_run)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/cube/query")
async def viz_cube_query(body: MosaicCubeRequest) -> dict[str, Any]:
    def _run() -> dict[str, Any]:
        pq, cols = _resolve_target_parquet(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return query_mosaic_cube(
            parquet_path=pq,
            allowed_columns=cols,
            active_brush=body.active_brush,
            views=body.views,
        )

    try:
        return await anyio.to_thread.run_sync(_run)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
