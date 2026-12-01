from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Literal

import anyio
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from engine_core.dag.executor import (
    execute_pipeline_dag,
    inspect_pipeline_cache,
    preview_pipeline_step,
)
from engine_core.dag.validator import DAGValidationError
from engine_core.storage.local_store import LocalDatasetStore

router = APIRouter(prefix="/pipelines", tags=["pipelines"])
store = LocalDatasetStore()


class SaveGraphRequest(BaseModel):
    dataset_id: str
    name: str = "Main Pipeline"
    nodes: list[dict[str, Any]]
    compute_mode: Literal["sample_50k", "full_async"] = "sample_50k"


class ExecutePipelineRequest(BaseModel):
    compute_mode: Literal["sample_50k", "full_async"] = "sample_50k"
    target_node_key: str | None = None


class PreviewStepRequest(BaseModel):
    dataset_id: str
    candidate_node: dict[str, Any]
    base_node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    offset: int = 0
    limit: int = 120


@router.get("/dataset/{dataset_id}")
async def get_or_init_dataset_pipeline(dataset_id: str) -> dict[str, Any]:
    """Return the active pipeline for a dataset, creating a source-node baseline if none exists."""
    report = await anyio.to_thread.run_sync(store.load_health_report, dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    existing = await anyio.to_thread.run_sync(store.list_pipelines_for_dataset, dataset_id)
    if existing:
        graph = existing[0]
        is_valid, issues, statuses, leakage_status = await anyio.to_thread.run_sync(
            lambda: inspect_pipeline_cache(
                store=store,
                dataset_id=dataset_id,
                nodes=graph["nodes"],
                compute_mode="sample_50k",
            )
        )
        graph["is_valid"] = is_valid
        graph["leakage_status"] = leakage_status
        graph["validation_errors"] = issues
        graph["nodes_status"] = statuses
        return graph

    pipeline_id = str(uuid.uuid4())
    source_node = {
        "node_key": "src_dataset",
        "schema_version": 1,
        "category": "source",
        "op_name": "dataset_source",
        "label": f"Source · {report['name']}",
        "inputs": [],
        "params": {
            "dataset_id": dataset_id,
            "content_sha256": report["content_sha256"],
        },
        "ui_meta": {"x": 80, "y": 140},
    }
    is_valid, issues, statuses, leakage_status = await anyio.to_thread.run_sync(
        lambda: inspect_pipeline_cache(
            store=store,
            dataset_id=dataset_id,
            nodes=[source_node],
            compute_mode="sample_50k",
        )
    )
    graph = {
        "pipeline_id": pipeline_id,
        "dataset_id": dataset_id,
        "name": f"{report['name']} Pipeline",
        "revision": 1,
        "nodes": [source_node],
        "is_valid": is_valid,
        "leakage_status": leakage_status,
        "validation_errors": issues,
        "nodes_status": statuses,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    await anyio.to_thread.run_sync(store.save_pipeline, pipeline_id, graph)
    return graph


@router.put("/{pipeline_id}/graph")
async def save_pipeline_graph(pipeline_id: str, body: SaveGraphRequest) -> dict[str, Any]:
    existing = await anyio.to_thread.run_sync(store.load_pipeline, pipeline_id)
    revision = int(existing.get("revision", 0)) + 1 if existing else 1

    is_valid, issues, statuses, leakage_status = await anyio.to_thread.run_sync(
        lambda: inspect_pipeline_cache(
            store=store,
            dataset_id=body.dataset_id,
            nodes=body.nodes,
            compute_mode=body.compute_mode,
        )
    )
    graph = {
        "pipeline_id": pipeline_id,
        "dataset_id": body.dataset_id,
        "name": body.name,
        "revision": revision,
        "nodes": body.nodes,
        "is_valid": is_valid,
        "leakage_status": leakage_status,
        "validation_errors": issues,
        "nodes_status": statuses,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    await anyio.to_thread.run_sync(store.save_pipeline, pipeline_id, graph)
    return graph


@router.post("/{pipeline_id}/preview")
async def preview_step(pipeline_id: str, body: PreviewStepRequest) -> dict[str, Any]:
    """Dry-run a candidate transform on the active 50k sample and return Ghost Diff + impact."""
    try:
        return await anyio.to_thread.run_sync(
            lambda: preview_pipeline_step(
                store=store,
                dataset_id=body.dataset_id,
                pipeline_id=pipeline_id,
                candidate_node=body.candidate_node,
                base_node_key=body.base_node_key,
                branch=body.branch,
                offset=body.offset,
                limit=body.limit,
            )
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/{pipeline_id}/execute")
async def execute_pipeline(pipeline_id: str, body: ExecutePipelineRequest) -> dict[str, Any]:
    graph = await anyio.to_thread.run_sync(store.load_pipeline, pipeline_id)
    if graph is None:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found.")

    try:
        result = await anyio.to_thread.run_sync(
            lambda: execute_pipeline_dag(
                store=store,
                dataset_id=graph["dataset_id"],
                pipeline_id=pipeline_id,
                nodes=graph["nodes"],
                compute_mode=body.compute_mode,
                target_node_key=body.target_node_key,
            )
        )
    except DAGValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": exc.issues[0]["code"] if exc.issues else "ERR_INVALID_DAG",
                "message": str(exc),
                "issues": exc.issues,
            },
        ) from exc
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return result


@router.get("/{pipeline_id}/nodes/{node_key}/health")
async def get_node_health(
    pipeline_id: str,
    node_key: str,
    mode: Literal["sample_50k", "full_async"] = Query(default="sample_50k"),
) -> dict[str, Any]:
    """Return cached column profile sketches for a historical pipeline step (time-travel)."""
    graph = await anyio.to_thread.run_sync(store.load_pipeline, pipeline_id)
    if graph is None:
        raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found.")

    dataset_report = await anyio.to_thread.run_sync(store.load_health_report, graph["dataset_id"])
    if dataset_report is None:
        raise HTTPException(status_code=404, detail="Dataset not found.")

    _, _, statuses, _ = await anyio.to_thread.run_sync(
        lambda: inspect_pipeline_cache(
            store=store,
            dataset_id=graph["dataset_id"],
            nodes=graph["nodes"],
            compute_mode=mode,
        )
    )
    match = next((s for s in statuses if s["node_key"] == node_key), None)
    if match is None or not match["cache_hit"]:
        raise HTTPException(status_code=404, detail=f"Checkpoint not materialized for node '{node_key}'.")

    sketches_file = store.checkpoint_dir(match["cache_key"]) / "sketches.json"
    if not sketches_file.exists():
        raise HTTPException(status_code=404, detail="Checkpoint sketches missing.")

    sketches = json.loads(sketches_file.read_text(encoding="utf-8"))
    return {
        **dataset_report,
        "row_count": sketches["row_count"],
        "sample_row_count": sketches["row_count"],
        "column_count": sketches["column_count"],
        "columns": sketches["columns"],
        "alerts": sketches["alerts"],
        "content_sha256": match["cache_key"],
    }
