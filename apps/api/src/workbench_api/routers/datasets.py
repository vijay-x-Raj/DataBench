from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import anyio
import polars as pl
from fastapi import APIRouter, File, Form, HTTPException, Query, Response, UploadFile
from pydantic import BaseModel

from engine_core.dag.executor import inspect_pipeline_cache, resolve_pipeline_lazyframe
from engine_core.dag.operators import collect_lazy
from engine_core.ingestion.csv_to_parquet import convert_csv_to_parquet, generate_demo_csv
from engine_core.profiling.sketches import (
    apply_schema_overrides,
    compute_streaming_profile,
    preview_sentinel_matches,
)
from engine_core.storage.local_store import LocalDatasetStore, read_parquet_row_count
from workbench_api.services.arrow_stream import (
    query_lazyframe_window,
    query_parquet_window,
    serialize_arrow_ipc_stream,
)

router = APIRouter(prefix="/datasets", tags=["datasets"])
store = LocalDatasetStore()

UPLOAD_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MB streaming chunks


def _ingest_local_csv_sync(
    *,
    dataset_id: str,
    version_id: str,
    dataset_name: str,
    raw_csv_path: Path,
    raw_size_bytes: int,
    t0: float,
) -> dict[str, Any]:
    full_pq = store.full_parquet_path(dataset_id)
    sample_pq = store.sample_parquet_path(dataset_id)

    ingest_meta = convert_csv_to_parquet(raw_csv_path, full_pq, sample_pq)
    profile = compute_streaming_profile(full_pq)

    # Remove raw CSV once compressed Parquet is materialized
    raw_csv_path.unlink(missing_ok=True)

    ingest_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    report: dict[str, Any] = {
        "dataset_id": dataset_id,
        "version_id": version_id,
        "name": dataset_name,
        "status": "ready",
        "row_count": ingest_meta["row_count"],
        "sample_row_count": ingest_meta["sample_row_count"],
        "column_count": profile["column_count"],
        "raw_size_bytes": raw_size_bytes,
        "parquet_size_bytes": ingest_meta["parquet_size_bytes"],
        "content_sha256": ingest_meta["content_sha256"],
        "ingest_ms": ingest_ms,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "columns": profile["columns"],
        "alerts": profile["alerts"],
    }
    store.save_health_report(dataset_id, report)
    return report


@router.get("")
async def list_datasets() -> list[dict[str, Any]]:
    reports = await anyio.to_thread.run_sync(store.list_health_reports)
    return [
        {
            "dataset_id": r["dataset_id"],
            "version_id": r["version_id"],
            "name": r["name"],
            "row_count": r["row_count"],
            "sample_row_count": r["sample_row_count"],
            "column_count": r["column_count"],
            "parquet_size_bytes": r["parquet_size_bytes"],
            "content_sha256": r["content_sha256"],
            "created_at": r["created_at"],
            "alert_count": len(r.get("alerts", [])),
        }
        for r in reports
    ]


@router.post("/upload", status_code=201)
async def upload_csv_dataset(
    file: UploadFile = File(...),
    name: str | None = Form(default=None),
) -> dict[str, Any]:
    if not file.filename:
        raise HTTPException(status_code=400, detail="Uploaded file must have a filename.")

    t0 = time.perf_counter()
    dataset_id = str(uuid.uuid4())
    version_id = str(uuid.uuid4())
    dataset_name = name.strip() if name and name.strip() else Path(file.filename).name
    raw_csv_path = store.raw_csv_path(dataset_id)

    raw_size_bytes = 0
    try:
        with raw_csv_path.open("wb") as out_fh:
            while chunk := await file.read(UPLOAD_CHUNK_BYTES):
                out_fh.write(chunk)
                raw_size_bytes += len(chunk)
    finally:
        await file.close()

    if raw_size_bytes == 0:
        raw_csv_path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="Uploaded CSV file is empty.")

    try:
        report = await anyio.to_thread.run_sync(
            lambda: _ingest_local_csv_sync(
                dataset_id=dataset_id,
                version_id=version_id,
                dataset_name=dataset_name,
                raw_csv_path=raw_csv_path,
                raw_size_bytes=raw_size_bytes,
                t0=t0,
            )
        )
    except Exception as exc:
        raw_csv_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=422,
            detail=f"Failed to parse CSV into Parquet: {exc}",
        ) from exc

    return report


@router.post("/demo", status_code=201)
async def create_demo_dataset(
    rows: int = Query(default=1_000_000, ge=10_000, le=5_000_000),
) -> dict[str, Any]:
    """Generate and ingest a realistic 1M+ row synthetic transactions CSV."""
    t0 = time.perf_counter()
    dataset_id = str(uuid.uuid4())
    version_id = str(uuid.uuid4())
    raw_csv_path = store.raw_csv_path(dataset_id)

    def _run_demo() -> dict[str, Any]:
        generate_demo_csv(raw_csv_path, num_rows=rows)
        raw_size_bytes = raw_csv_path.stat().st_size
        return _ingest_local_csv_sync(
            dataset_id=dataset_id,
            version_id=version_id,
            dataset_name=f"transactions_demo_{rows // 1000}k.csv",
            raw_csv_path=raw_csv_path,
            raw_size_bytes=raw_size_bytes,
            t0=t0,
        )

    return await anyio.to_thread.run_sync(_run_demo)


class ColumnSchemaOverride(BaseModel):
    column: str
    logical_type: Literal["numeric", "categorical", "datetime", "text", "geo", "boolean"] | None = None
    semantic_role: Literal["feature", "target", "id", "ignore"] | None = None


class SchemaOverrideRequest(BaseModel):
    overrides: list[ColumnSchemaOverride]


class SentinelPreviewRequest(BaseModel):
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full", "full_async"] = "sample_50k"
    columns: list[str]
    tokens: list[str]
    case_insensitive: bool = True
    trim_whitespace: bool = True


@router.post("/{dataset_id}/sentinel-preview")
async def sentinel_preview(
    dataset_id: str,
    body: SentinelPreviewRequest,
) -> dict[str, Any]:
    """Compute live match counts per column & token over the active lazy/Arrow frame."""
    report = await anyio.to_thread.run_sync(store.load_health_report, dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    exec_mode: Literal["sample_50k", "full_async"] = (
        "sample_50k" if body.mode == "sample_50k" else "full_async"
    )
    source: Path | pl.LazyFrame = (
        store.sample_parquet_path(dataset_id)
        if exec_mode == "sample_50k"
        else store.full_parquet_path(dataset_id)
    )

    if body.pipeline_id and body.node_key and body.node_key != "src_dataset":
        resolved_src, _, _ = await anyio.to_thread.run_sync(
            lambda: resolve_pipeline_lazyframe(
                store=store,
                dataset_id=dataset_id,
                pipeline_id=body.pipeline_id,
                node_key=body.node_key,
                branch=body.branch,
                mode=exec_mode,
            )
        )
        source = resolved_src

    if isinstance(source, Path) and not source.exists():
        raise HTTPException(status_code=404, detail="Parquet artifact missing on disk.")

    def _run_preview() -> dict[str, Any]:
        duck_src = collect_lazy(source).to_arrow() if isinstance(source, pl.LazyFrame) else source
        return preview_sentinel_matches(
            duck_src,
            columns=body.columns,
            tokens=body.tokens,
            case_insensitive=body.case_insensitive,
            trim_whitespace=body.trim_whitespace,
        )

    return await anyio.to_thread.run_sync(_run_preview)


@router.get("/{dataset_id}/health")
async def get_dataset_health(dataset_id: str) -> dict[str, Any]:
    report = await anyio.to_thread.run_sync(store.load_health_report, dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")
    return report


@router.patch("/{dataset_id}/schema")
async def patch_dataset_schema(dataset_id: str, body: SchemaOverrideRequest) -> dict[str, Any]:
    """Persist manual logical_type and semantic_role overrides for columns."""
    report = await anyio.to_thread.run_sync(store.load_health_report, dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    pq = store.full_parquet_path(dataset_id)
    if not pq.exists():
        raise HTTPException(status_code=404, detail="Parquet artifact missing on disk.")

    ov_map = {
        ov.column: {
            "logical_type": ov.logical_type,
            "semantic_role": ov.semantic_role,
        }
        for ov in body.overrides
    }
    updated = await anyio.to_thread.run_sync(
        lambda: apply_schema_overrides(pq, report, ov_map)
    )
    await anyio.to_thread.run_sync(store.save_health_report, dataset_id, updated)
    return updated


@router.get("/{dataset_id}/rows")
async def get_dataset_rows(
    dataset_id: str,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=500),
    mode: Literal["sample_50k", "full_async"] = Query(default="sample_50k"),
    columns: str | None = Query(default=None),
    pipeline_id: str | None = Query(default=None),
    node_id: str | None = Query(default=None),
    branch: Literal["out", "train", "val", "test"] = Query(default="out"),
    sort_by: str | None = Query(default=None),
    sort_dir: Literal["asc", "desc"] = Query(default="asc"),
    filters: str | None = Query(default=None),
    format: Literal["arrow", "json"] = Query(default="arrow"),
) -> Response:
    report = await anyio.to_thread.run_sync(store.load_health_report, dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found.")

    parquet_path = (
        store.sample_parquet_path(dataset_id)
        if mode == "sample_50k"
        else store.full_parquet_path(dataset_id)
    )
    total_rows = (
        int(report["sample_row_count"])
        if mode == "sample_50k"
        else int(report["row_count"])
    )
    allowed_columns = [c["name"] for c in report["columns"]]
    cache_key_header = str(report["content_sha256"])[:16]
    resolved_src: Path | pl.LazyFrame = parquet_path

    if pipeline_id and node_id and node_id != "src_dataset":
        graph = await anyio.to_thread.run_sync(store.load_pipeline, pipeline_id)
        if graph is not None:
            _, _, statuses, _ = await anyio.to_thread.run_sync(
                lambda: inspect_pipeline_cache(
                    store=store,
                    dataset_id=dataset_id,
                    nodes=graph["nodes"],
                    compute_mode=mode,
                )
            )
            match = next((s for s in statuses if s["node_key"] == node_id), None)
            if match:
                cache_key_header = str(match["cache_key"])[:16]

            def _resolve_plan() -> tuple[Path | pl.LazyFrame, list[str], int | None]:
                return resolve_pipeline_lazyframe(
                    store=store,
                    dataset_id=dataset_id,
                    pipeline_id=pipeline_id,
                    node_key=node_id,
                    branch=branch,
                    mode=mode,
                )

            resolved_src, allowed_columns, cached_cnt = await anyio.to_thread.run_sync(_resolve_plan)
            if cached_cnt is not None:
                total_rows = cached_cnt
            elif isinstance(resolved_src, pl.LazyFrame):
                total_rows = await anyio.to_thread.run_sync(
                    lambda: int(collect_lazy(resolved_src.select(pl.len()))["len"][0])
                )
            else:
                total_rows = await anyio.to_thread.run_sync(read_parquet_row_count, resolved_src)

    if isinstance(resolved_src, Path) and not resolved_src.exists():
        raise HTTPException(status_code=404, detail="Parquet artifact missing on disk.")

    requested_cols = (
        [c.strip() for c in columns.split(",") if c.strip()] if columns else None
    )
    parsed_filters: list[dict[str, Any]] = []
    if filters:
        try:
            raw_f = json.loads(filters)
            if isinstance(raw_f, list):
                parsed_filters = raw_f
        except Exception:
            parsed_filters = []

    if isinstance(resolved_src, pl.LazyFrame):
        arrow_table, query_ms, filtered_total = await anyio.to_thread.run_sync(
            lambda: query_lazyframe_window(
                lf=resolved_src,
                allowed_columns=allowed_columns,
                offset=offset,
                limit=limit,
                columns=requested_cols,
                sort_by=sort_by,
                sort_dir=sort_dir,
                filters=parsed_filters,
            )
        )
    else:
        arrow_table, query_ms, filtered_total = await anyio.to_thread.run_sync(
            lambda: query_parquet_window(
                parquet_path=resolved_src,
                allowed_columns=allowed_columns,
                offset=offset,
                limit=limit,
                columns=requested_cols,
                sort_by=sort_by,
                sort_dir=sort_dir,
                filters=parsed_filters,
            )
        )

    if filtered_total is not None:
        total_rows = filtered_total

    headers = {
        "X-Total-Rows": str(total_rows),
        "X-Compute-Mode": mode,
        "X-Query-Ms": str(query_ms),
        "X-Offset": str(offset),
        "X-Limit": str(limit),
        "X-Cache-Key": cache_key_header,
    }

    if format == "json":
        body_bytes = json.dumps(
            {
                "total_rows": total_rows,
                "offset": offset,
                "limit": limit,
                "mode": mode,
                "query_ms": query_ms,
                "rows": arrow_table.to_pylist(),
            },
            default=str,
        )
        return Response(
            content=body_bytes,
            media_type="application/json",
            headers=headers,
        )

    payload = await anyio.to_thread.run_sync(serialize_arrow_ipc_stream, arrow_table)
    return Response(
        content=payload,
        media_type="application/vnd.apache.arrow.stream",
        headers=headers,
    )
