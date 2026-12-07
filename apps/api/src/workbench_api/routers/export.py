from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any, Literal

import anyio
import polars as pl
from fastapi import APIRouter, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel

from engine_core.dag.codegen import (
    export_duckdb_sql,
    export_polars_script,
    export_sklearn_pipeline,
)
from engine_core.dag.executor import resolve_pipeline_lazyframe
from engine_core.dag.operators import collect_lazy
from engine_core.storage.local_store import LocalDatasetStore

router = APIRouter(prefix="/export", tags=["export"])
store = LocalDatasetStore()


class ExportCodeRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    format: Literal["sklearn_pipeline", "polars", "duckdb_sql", "json_recipe"] = "sklearn_pipeline"


class ExportDataRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None
    node_key: str | None = None
    branch: Literal["out", "train", "val", "test"] = "out"
    mode: Literal["sample_50k", "full_async"] = "full_async"
    format: Literal["parquet", "csv", "feather"] = "parquet"


class ExportReportRequest(BaseModel):
    dataset_id: str
    pipeline_id: str | None = None


@router.post("/code")
async def export_code(body: ExportCodeRequest) -> dict[str, Any]:
    report = await anyio.to_thread.run_sync(store.load_health_report, body.dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail="Dataset not found.")

    nodes: list[dict[str, Any]] = []
    if body.pipeline_id:
        graph = await anyio.to_thread.run_sync(store.load_pipeline, body.pipeline_id)
        if graph:
            nodes = graph.get("nodes", [])

    ds_stem = Path(report["name"]).stem
    column_roles = {
        c["name"]: str(c.get("semantic_role", "feature"))
        for c in report.get("columns", [])
    }
    if body.format == "sklearn_pipeline":
        content = export_sklearn_pipeline(ds_stem, nodes, column_roles=column_roles)
        filename = f"{ds_stem}_sklearn_pipeline.py"
    elif body.format == "polars":
        content = export_polars_script(ds_stem, nodes)
        filename = f"{ds_stem}_polars_pipeline.py"
    elif body.format == "duckdb_sql":
        content = export_duckdb_sql(ds_stem, nodes)
        filename = f"{ds_stem}_pipeline.sql"
    else:
        content = json.dumps({"dataset": report["name"], "nodes": nodes}, indent=2)
        filename = f"{ds_stem}_recipe.json"

    return {"filename": filename, "format": body.format, "content": content}


@router.post("/data")
async def export_data(body: ExportDataRequest) -> FileResponse:
    def _prepare() -> tuple[Path, str, str]:
        report = store.load_health_report(body.dataset_id)
        if report is None:
            raise HTTPException(status_code=404, detail="Dataset not found.")
        src, _cols, _cnt = resolve_pipeline_lazyframe(
            store=store,
            dataset_id=body.dataset_id,
            pipeline_id=body.pipeline_id,
            node_key=body.node_key,
            branch=body.branch,
            mode=body.mode,
        )
        stem = Path(report["name"]).stem
        if body.format == "parquet" and isinstance(src, Path):
            return src, f"{stem}_{body.branch}.parquet", "application/vnd.apache.parquet"

        out_path = store.exports_dir / f"{body.dataset_id}_{body.branch}.{body.format}"
        lf = pl.scan_parquet(src) if isinstance(src, Path) else src
        if body.format == "parquet":
            lf.sink_parquet(out_path, compression="zstd")
            return out_path, f"{stem}_{body.branch}.parquet", "application/vnd.apache.parquet"
        if body.format == "csv":
            lf.sink_csv(out_path)
            return out_path, f"{stem}_{body.branch}.csv", "text/csv"
        df = collect_lazy(lf)
        df.write_ipc(out_path)
        return out_path, f"{stem}_{body.branch}.feather", "application/vnd.apache.arrow.file"

    path, filename, media_type = await anyio.to_thread.run_sync(_prepare)
    return FileResponse(path=path, filename=filename, media_type=media_type)


@router.post("/report")
async def export_eda_report(body: ExportReportRequest) -> Response:
    report = await anyio.to_thread.run_sync(store.load_health_report, body.dataset_id)
    if report is None:
        raise HTTPException(status_code=404, detail="Dataset not found.")

    nodes: list[dict[str, Any]] = []
    if body.pipeline_id:
        graph = await anyio.to_thread.run_sync(store.load_pipeline, body.pipeline_id)
        if graph:
            nodes = graph.get("nodes", [])

    col_rows = "\n".join(
        f"<tr><td><b>{html.escape(c['name'])}</b></td>"
        f"<td>{html.escape(c['logical_type'])} ({html.escape(c['physical_type'])})</td>"
        f"<td>{c['null_pct']*100:.2f}%</td>"
        f"<td>{c['unique_est']:,} ({c['unique_pct']*100:.1f}%)</td>"
        f"<td>{html.escape(str(c['min_display'] or '—'))}</td>"
        f"<td>{html.escape(str(c['quantiles'].get('p50') if c['quantiles'].get('p50') is not None else '—'))}</td>"
        f"<td>{html.escape(str(c['max_display'] or '—'))}</td></tr>"
        for c in report["columns"]
    )
    alert_items = "".join(
        f"<li><b>{html.escape(str(a.get('column') or 'Dataset'))} [{html.escape(a['code'])}]:</b> {html.escape(a['message'])}</li>"
        for a in report.get("alerts", [])
    ) or "<li>No structural health alerts detected.</li>"
    step_items = "".join(
        f"<li><b>{html.escape(n['label'])}</b> — <code>{html.escape(n['op_name'])}</code> ({html.escape(n['category'])})</li>"
        for n in nodes
    ) or "<li>Raw ingested Parquet dataset only.</li>"

    html_doc = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>EDA Report — {html.escape(report['name'])}</title>
<style>
  body{{font-family:system-ui,-apple-system,sans-serif;background:#F5F3EC;color:#22211E;max-width:1040px;margin:32px auto;padding:0 20px}}
  h1,h2{{border-bottom:2px solid #22211E;padding-bottom:6px}}
  .meta{{display:flex;gap:24px;font-family:monospace;background:#FBFAF6;border:1px solid #C8C3B4;border-radius:5px;padding:12px 16px}}
  table{{width:100%;border-collapse:collapse;background:#FBFAF6;border:1px solid #C8C3B4;margin-top:12px}}
  th,td{{padding:8px 10px;border-bottom:1px solid #E2DFD5;text-align:left;font-size:13px}}
  th{{background:#EBE8DE}}
  ul{{background:#FBFAF6;border:1px solid #C8C3B4;border-radius:5px;padding:14px 28px}}
</style></head><body>
<h1>EDA &amp; Pipeline Report: {html.escape(report['name'])}</h1>
<div class="meta">
  <div>Rows: <b>{report['row_count']:,}</b></div>
  <div>Columns: <b>{report['column_count']}</b></div>
  <div>Parquet Zstd: <b>{report['parquet_size_bytes'] / (1024*1024):.2f} MB</b></div>
  <div>SHA-256: <b>{html.escape(report['content_sha256'][:12])}</b></div>
</div>
<h2>Health Alerts</h2><ul>{alert_items}</ul>
<h2>Column Summary</h2>
<table><thead><tr><th>Column</th><th>Type</th><th>Missing %</th><th>Unique (HLL)</th><th>Min</th><th>Median (p50)</th><th>Max</th></tr></thead>
<tbody>{col_rows}</tbody></table>
<h2>Applied Pipeline Steps</h2><ol>{step_items}</ol>
</body></html>"""

    stem = Path(report["name"]).stem
    return Response(
        content=html_doc,
        media_type="text/html",
        headers={"Content-Disposition": f'attachment; filename="{stem}_eda_report.html"'},
    )
