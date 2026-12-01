from __future__ import annotations

from typing import Any, Literal

import anyio
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from engine_core.stats.lab import run_diagnostics, run_hypothesis_test
from workbench_api.routers.viz import _resolve_target_parquet

router = APIRouter(prefix="/stats", tags=["stats"])


class HypothesisRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full_async"] = "sample_50k"
    test: Literal[
        "shapiro_wilk",
        "ks_normal",
        "anderson_darling",
        "t_test_ind",
        "anova_oneway",
        "mann_whitney_u",
        "kruskal_wallis",
        "chi_square",
        "fisher_exact",
    ]
    params: dict[str, Any] = Field(default_factory=dict)


class DiagnosticsRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full_async"] = "sample_50k"
    kind: Literal["vif", "mutual_info", "pca"]
    columns: list[str]
    target_column: str | None = None
    n_components: int = 4


@router.post("/hypothesis")
async def stats_hypothesis(body: HypothesisRequest) -> dict[str, Any]:
    def _run() -> dict[str, Any]:
        pq, cols = _resolve_target_parquet(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return run_hypothesis_test(
            parquet_path=pq,
            allowed_columns=cols,
            test=body.test,
            params=body.params,
        )

    try:
        return await anyio.to_thread.run_sync(_run)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/diagnostics")
async def stats_diagnostics(body: DiagnosticsRequest) -> dict[str, Any]:
    def _run() -> dict[str, Any]:
        pq, cols = _resolve_target_parquet(
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        return run_diagnostics(
            parquet_path=pq,
            allowed_columns=cols,
            kind=body.kind,
            columns=body.columns,
            target_column=body.target_column,
            n_components=body.n_components,
        )

    try:
        return await anyio.to_thread.run_sync(_run)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
