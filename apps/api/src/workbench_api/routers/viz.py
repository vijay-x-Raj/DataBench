from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import anyio
import polars as pl
import pyarrow as pa
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from engine_core.dag.executor import resolve_pipeline_lazyframe
from engine_core.dag.operators import collect_lazy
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


def _resolve_target_source(
    *,
    dataset_id: str,
    pipeline_id: str | None,
    node_key: str | None,
    branch: str,
    mode: str,
) -> tuple[Path | pa.Table, list[str]]:
    report = store.load_health_report(dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    src, cols, _ = resolve_pipeline_lazyframe(
        store=store,
        dataset_id=dataset_id,
        pipeline_id=pipeline_id,
        node_key=node_key,
        branch=branch,
        mode=mode,
    )
    if isinstance(src, pl.LazyFrame):
        return collect_lazy(src).to_arrow(), cols
    return src, cols


@router.post("/aggregate")
async def viz_aggregate(body: VizAggregateRequest) -> dict[str, Any]:
    def _run() -> dict[str, Any]:
        src, cols = _resolve_target_source(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return compute_viz_aggregation(
            source=src,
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
        src, cols = _resolve_target_source(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return query_mosaic_cube(
            source=src,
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
