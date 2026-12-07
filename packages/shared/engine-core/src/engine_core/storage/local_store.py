from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def read_parquet_row_count(parquet_path: Path) -> int:
    """Read exact row count directly from the Parquet footer in sub-millisecond time."""
    return int(pq.read_metadata(parquet_path).num_rows)


def read_parquet_columns(parquet_path: Path) -> list[str]:
    """Read column names directly from the Parquet footer without spawning DuckDB."""
    return list(pq.read_schema(parquet_path).names)


def prepare_duckdb_source(
    con: duckdb.DuckDBPyConnection,
    source: Path | pa.Table,
    alias: str = "__wb_arrow_src",
) -> tuple[str, list[Any]]:
    """Return SQL FROM expression & bind params using Parquet scan or zero-copy Arrow registration."""
    if isinstance(source, Path):
        return "read_parquet(?)", [str(source)]
    con.register(alias, source)
    return alias, []


def read_source_row_count(source: Path | pa.Table) -> int:
    """Return exact row count for a Parquet Path or in-memory PyArrow Table."""
    if isinstance(source, Path):
        return read_parquet_row_count(source)
    return int(source.num_rows)


def read_source_columns(source: Path | pa.Table) -> list[str]:
    """Return column names for a Parquet Path or in-memory PyArrow Table."""
    if isinstance(source, Path):
        return read_parquet_columns(source)
    return list(source.schema.names)


class LocalDatasetStore:
    """Local filesystem store mirroring the tenant-scoped S3 dataset & checkpoint layout."""

    def __init__(self, root_dir: Path | None = None) -> None:
        env_root = os.environ.get("WORKBENCH_DATA_DIR")
        self.root_dir = Path(env_root) if env_root else (root_dir or Path.cwd() / ".data")
        self.datasets_dir = self.root_dir / "datasets"
        self.pipelines_dir = self.root_dir / "pipelines"
        self.checkpoints_dir = self.root_dir / "checkpoints"
        self.exports_dir = self.root_dir / "exports"
        for d in (self.datasets_dir, self.pipelines_dir, self.checkpoints_dir, self.exports_dir):
            d.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # Datasets
    # ------------------------------------------------------------------
    def dataset_dir(self, dataset_id: str) -> Path:
        path = self.datasets_dir / dataset_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def raw_csv_path(self, dataset_id: str) -> Path:
        return self.dataset_dir(dataset_id) / "raw.csv"

    def full_parquet_path(self, dataset_id: str) -> Path:
        return self.dataset_dir(dataset_id) / "full.parquet"

    def sample_parquet_path(self, dataset_id: str) -> Path:
        return self.dataset_dir(dataset_id) / "sample_50k.parquet"

    def health_json_path(self, dataset_id: str) -> Path:
        return self.dataset_dir(dataset_id) / "health.json"

    def save_health_report(self, dataset_id: str, report: dict[str, Any]) -> None:
        target = self.health_json_path(dataset_id)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(report), encoding="utf-8")
        tmp.replace(target)

    def load_health_report(self, dataset_id: str) -> dict[str, Any] | None:
        target = self.health_json_path(dataset_id)
        if not target.exists():
            return None
        return json.loads(target.read_text(encoding="utf-8"))

    def list_health_reports(self) -> list[dict[str, Any]]:
        reports: list[dict[str, Any]] = []
        if not self.datasets_dir.exists():
            return reports
        for entry in self.datasets_dir.iterdir():
            if not entry.is_dir():
                continue
            health_file = entry / "health.json"
            if health_file.exists():
                try:
                    reports.append(json.loads(health_file.read_text(encoding="utf-8")))
                except json.JSONDecodeError:
                    continue
        reports.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return reports

    # ------------------------------------------------------------------
    # Pipelines
    # ------------------------------------------------------------------
    def pipeline_path(self, pipeline_id: str) -> Path:
        return self.pipelines_dir / f"{pipeline_id}.json"

    def save_pipeline(self, pipeline_id: str, graph: dict[str, Any]) -> None:
        target = self.pipeline_path(pipeline_id)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(graph, indent=2), encoding="utf-8")
        tmp.replace(target)

    def load_pipeline(self, pipeline_id: str) -> dict[str, Any] | None:
        target = self.pipeline_path(pipeline_id)
        if not target.exists():
            return None
        return json.loads(target.read_text(encoding="utf-8"))

    def list_pipelines_for_dataset(self, dataset_id: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        if not self.pipelines_dir.exists():
            return out
        for p in self.pipelines_dir.glob("*.json"):
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if data.get("dataset_id") == dataset_id:
                    out.append(data)
            except json.JSONDecodeError:
                continue
        out.sort(key=lambda x: x.get("updated_at", ""), reverse=True)
        return out

    # ------------------------------------------------------------------
    # SHA-256 Checkpoints
    # ------------------------------------------------------------------
    def checkpoint_dir(self, cache_key: str) -> Path:
        path = self.checkpoints_dir / cache_key
        path.mkdir(parents=True, exist_ok=True)
        return path

    def has_checkpoint(self, cache_key: str) -> bool:
        cdir = self.checkpoints_dir / cache_key
        return (cdir / "manifest.json").exists()

    def load_checkpoint_manifest(self, cache_key: str) -> dict[str, Any] | None:
        manifest = self.checkpoints_dir / cache_key / "manifest.json"
        if not manifest.exists():
            return None
        return json.loads(manifest.read_text(encoding="utf-8"))

    def checkpoint_parquet_path(self, cache_key: str, branch: str = "out") -> Path:
        filename = "data.parquet" if branch == "out" else f"{branch}.parquet"
        return self.checkpoints_dir / cache_key / filename
