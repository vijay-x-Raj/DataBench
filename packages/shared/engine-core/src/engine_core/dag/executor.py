from __future__ import annotations

import json
import math
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from engine_core.dag.hashing import compute_node_cache_key
from engine_core.dag.operators import (
    apply_stateful_transform_polars,
    apply_stateless_polars,
    execute_duckdb_sql_escape,
    execute_resample_train,
    execute_split_node,
    fit_stateful_operator,
    resolve_param_columns,
)
from engine_core.dag.validator import (
    DAGValidationError,
    compute_leakage_status,
    validate_pipeline_dag,
)
from engine_core.profiling.sketches import compute_streaming_profile
from engine_core.storage.local_store import LocalDatasetStore


def _count_parquet_rows(pq_path: Path) -> int:
    con = duckdb.connect(database=":memory:")
    try:
        row = con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(pq_path)]).fetchone()
        return int(row[0]) if row else 0
    finally:
        con.close()


def _column_roles_from_report(report: dict[str, Any] | None) -> dict[str, str]:
    if not report:
        return {}
    return {
        c["name"]: str(c.get("semantic_role", "feature"))
        for c in report.get("columns", [])
    }


def _strip_rule_metadata_for_hash(node: dict[str, Any]) -> dict[str, Any]:
    """Keep optional UI selection_rule metadata outside the canonical SHA-256 params hash."""
    params = node.get("params") or {}
    if "selection_rule" not in params:
        return node
    cleaned_params = {k: v for k, v in params.items() if k != "selection_rule"}
    return {**node, "params": cleaned_params}


def inspect_pipeline_cache(
    *,
    store: LocalDatasetStore,
    dataset_id: str,
    nodes: list[dict[str, Any]],
    compute_mode: str = "sample_50k",
) -> tuple[bool, list[dict[str, Any]], list[dict[str, Any]], str]:
    """Validate DAG, compute leakage_status, and preview SHA-256 cache hits."""
    report = store.load_health_report(dataset_id)
    column_roles = _column_roles_from_report(report)
    ordered, issues = validate_pipeline_dag(nodes, column_roles=column_roles)
    leakage_status = compute_leakage_status(ordered, issues)
    is_valid = leakage_status != "error_leakage"

    cache_keys: dict[str, str] = {}
    statuses: list[dict[str, Any]] = []

    for node in ordered:
        nk = node["node_key"]
        upstreams = [
            {
                "target_port": e.get("target_port", "in"),
                "source_port": e.get("source_port", "out"),
                "upstream_cache_key": cache_keys.get(e["source_node_key"], "missing"),
            }
            for e in node.get("inputs", [])
        ]
        hash_node = _strip_rule_metadata_for_hash(node)
        if hash_node["category"] == "source" and report and "content_sha256" not in hash_node.get("params", {}):
            hash_node = {
                **hash_node,
                "params": {**hash_node.get("params", {}), "content_sha256": report["content_sha256"]},
            }

        ckey = compute_node_cache_key(
            compute_mode=compute_mode,
            node=hash_node,
            upstream_hashes=upstreams,
        )
        cache_keys[nk] = ckey
        manifest = store.load_checkpoint_manifest(ckey)
        statuses.append(
            {
                "node_key": nk,
                "cache_key": ckey,
                "cache_hit": manifest is not None,
                "category": node["category"],
                "branch_outputs": (
                    manifest["branch_outputs"]
                    if manifest
                    else (["train", "val", "test"] if node["category"] == "split" else ["out"])
                ),
                "row_counts": manifest.get("row_counts") if manifest else None,
            }
        )

    return is_valid, issues, statuses, leakage_status


def execute_pipeline_dag(
    *,
    store: LocalDatasetStore,
    dataset_id: str,
    pipeline_id: str,
    nodes: list[dict[str, Any]],
    compute_mode: str = "sample_50k",
    target_node_key: str | None = None,
) -> dict[str, Any]:
    """Execute validated DAG incrementally with SHA-256 checkpoint resume & leakage isolation."""
    t_total = time.perf_counter()
    dataset_report = store.load_health_report(dataset_id)
    if dataset_report is None:
        raise ValueError(f"Dataset '{dataset_id}' not found.")

    column_roles = _column_roles_from_report(dataset_report)
    ordered, issues = validate_pipeline_dag(nodes, column_roles=column_roles)
    leakage_status = compute_leakage_status(ordered, issues)
    errors = [i for i in issues if i["severity"] == "error"]
    if errors:
        raise DAGValidationError(errors)

    source_parquet = (
        store.sample_parquet_path(dataset_id)
        if compute_mode == "sample_50k"
        else store.full_parquet_path(dataset_id)
    )

    cache_keys: dict[str, str] = {}
    statuses: list[dict[str, Any]] = []

    for node in ordered:
        t_node = time.perf_counter()
        nk = node["node_key"]
        cat = node["category"]
        params = node.get("params", {})
        inputs = node.get("inputs", [])

        hash_node = _strip_rule_metadata_for_hash(node)
        if cat == "source":
            params = {**params, "dataset_id": dataset_id, "content_sha256": dataset_report["content_sha256"]}
            hash_node = {**hash_node, "params": params}

        upstreams = [
            {
                "target_port": e.get("target_port", "in"),
                "source_port": e.get("source_port", "out"),
                "upstream_cache_key": cache_keys[e["source_node_key"]],
            }
            for e in inputs
        ]
        ckey = compute_node_cache_key(
            compute_mode=compute_mode,
            node=hash_node,
            upstream_hashes=upstreams,
        )
        cache_keys[nk] = ckey

        manifest = store.load_checkpoint_manifest(ckey)
        if manifest is not None:
            statuses.append(
                {
                    "node_key": nk,
                    "cache_key": ckey,
                    "cache_hit": True,
                    "category": cat,
                    "branch_outputs": manifest["branch_outputs"],
                    "row_counts": manifest.get("row_counts", {}),
                    "duration_ms": 0.0,
                }
            )
            if target_node_key and nk == target_node_key:
                break
            continue

        cdir = store.checkpoint_dir(ckey)
        row_counts: dict[str, int] = {}
        out_branches: list[str] = []

        if cat == "source":
            out_pq = store.checkpoint_parquet_path(ckey, "out")
            shutil.copy2(source_parquet, out_pq)
            out_branches = ["out"]
            row_counts["out"] = _count_parquet_rows(out_pq)
            profile = compute_streaming_profile(out_pq)
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        elif cat == "split":
            src_edge = inputs[0]
            in_pq = store.checkpoint_parquet_path(
                cache_keys[src_edge["source_node_key"]], src_edge.get("source_port", "out")
            )
            out_paths = {b: store.checkpoint_parquet_path(ckey, b) for b in ("train", "val", "test")}
            row_counts = execute_split_node(in_pq, out_paths, params)
            out_branches = ["train", "val", "test"]
            profile = compute_streaming_profile(out_paths["train"])
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        elif cat in ("stateless_transform", "code_escape", "sink"):
            src_edge = inputs[0]
            src_key = cache_keys[src_edge["source_node_key"]]
            src_port = src_edge.get("source_port", "out")
            in_pq = store.checkpoint_parquet_path(src_key, src_port)
            out_branch = src_port if src_port in ("train", "val", "test") else "out"
            out_pq = store.checkpoint_parquet_path(ckey, out_branch)

            code_spec = node.get("code_spec")
            if cat == "code_escape" and code_spec and code_spec.get("language") == "duckdb_sql":
                execute_duckdb_sql_escape(in_pq, out_pq, str(code_spec.get("source", "")))
            elif cat == "sink":
                shutil.copy2(in_pq, out_pq)
            else:
                lf = pl.scan_parquet(in_pq)
                lf_out = apply_stateless_polars(lf, node["op_name"], params, code_spec=code_spec)
                lf_out.sink_parquet(out_pq, compression="zstd", row_group_size=262_144)

            out_branches = [out_branch]
            row_counts[out_branch] = _count_parquet_rows(out_pq)
            profile = compute_streaming_profile(out_pq)
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        elif cat == "stateful_fit_transform":
            fit_edges = [e for e in inputs if e.get("target_port") == "fit_ref"]
            target_edges = [e for e in inputs if e.get("target_port") != "fit_ref"]

            if fit_edges:
                fit_edge = fit_edges[0]
                fit_pq = store.checkpoint_parquet_path(
                    cache_keys[fit_edge["source_node_key"]], fit_edge.get("source_port", "train")
                )
            else:
                fit_edge = target_edges[0]
                fit_pq = store.checkpoint_parquet_path(
                    cache_keys[fit_edge["source_node_key"]], fit_edge.get("source_port", "out")
                )

            fitted_state = fit_stateful_operator(fit_pq, node["op_name"], params)
            (cdir / "fit_state.json").write_text(json.dumps(fitted_state), encoding="utf-8")

            for t_edge in target_edges:
                src_key = cache_keys[t_edge["source_node_key"]]
                src_port = t_edge.get("source_port", "out")
                in_pq = store.checkpoint_parquet_path(src_key, src_port)
                out_branch = src_port if src_port in ("train", "val", "test") else "out"
                out_pq = store.checkpoint_parquet_path(ckey, out_branch)

                lf = pl.scan_parquet(in_pq)
                lf_out = apply_stateful_transform_polars(
                    lf,
                    node["op_name"],
                    params,
                    fitted_state,
                    is_train_fit_pass=(out_branch == "train"),
                )
                lf_out.sink_parquet(out_pq, compression="zstd", row_group_size=262_144)
                out_branches.append(out_branch)
                row_counts[out_branch] = _count_parquet_rows(out_pq)

            primary_branch = "train" if "train" in out_branches else out_branches[0]
            profile = compute_streaming_profile(store.checkpoint_parquet_path(ckey, primary_branch))
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        elif cat == "resample":
            src_edge = inputs[0]
            src_key = cache_keys[src_edge["source_node_key"]]
            src_port = src_edge.get("source_port", "train")
            in_pq = store.checkpoint_parquet_path(src_key, src_port)
            out_pq = store.checkpoint_parquet_path(ckey, "train")
            execute_resample_train(in_pq, out_pq, params)
            out_branches = ["train"]
            row_counts["train"] = _count_parquet_rows(out_pq)
            profile = compute_streaming_profile(out_pq)
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        manifest_data = {
            "cache_key": ckey,
            "node_key": nk,
            "op_name": node["op_name"],
            "category": cat,
            "branch_outputs": out_branches,
            "row_counts": row_counts,
        }
        (cdir / "manifest.json").write_text(json.dumps(manifest_data), encoding="utf-8")

        statuses.append(
            {
                "node_key": nk,
                "cache_key": ckey,
                "cache_hit": False,
                "category": cat,
                "branch_outputs": out_branches,
                "row_counts": row_counts,
                "duration_ms": round((time.perf_counter() - t_node) * 1000.0, 2),
            }
        )

        if target_node_key and nk == target_node_key:
            break

    active_nk = statuses[-1]["node_key"] if statuses else ""
    active_ckey = statuses[-1]["cache_key"] if statuses else ""
    active_health = None
    if active_ckey:
        sketches_file = store.checkpoint_dir(active_ckey) / "sketches.json"
        if sketches_file.exists():
            sketches = json.loads(sketches_file.read_text(encoding="utf-8"))
            active_health = {
                **dataset_report,
                "row_count": sketches["row_count"],
                "sample_row_count": sketches["row_count"],
                "column_count": sketches["column_count"],
                "columns": sketches["columns"],
                "alerts": sketches["alerts"],
                "content_sha256": active_ckey,
            }

    return {
        "pipeline_id": pipeline_id,
        "compute_mode": compute_mode,
        "leakage_status": leakage_status,
        "validation_issues": issues,
        "total_ms": round((time.perf_counter() - t_total) * 1000.0, 2),
        "nodes_status": statuses,
        "active_node_key": active_nk,
        "health_report": active_health,
    }


def _json_val(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        return round(v, 4)
    if isinstance(v, (int, bool, str)):
        return v
    return str(v)


def preview_pipeline_step(
    *,
    store: LocalDatasetStore,
    dataset_id: str,
    pipeline_id: str,
    candidate_node: dict[str, Any],
    base_node_key: str | None = None,
    branch: str = "out",
    offset: int = 0,
    limit: int = 120,
) -> dict[str, Any]:
    """
    Dry-run a candidate transform on the active 50k sample without mutating the DAG or checkpoints.
    Returns impact_summary, column_diffs (distribution & moments delta), and windowed ghost diffs.
    """
    t0 = time.perf_counter()
    graph = store.load_pipeline(pipeline_id)
    report = store.load_health_report(dataset_id)
    if report is None:
        raise ValueError(f"Dataset '{dataset_id}' not found.")

    # Resolve input parquet (prefer cached checkpoint on sample_50k, else dataset sample_50k.parquet)
    input_pq = store.sample_parquet_path(dataset_id)
    if graph and base_node_key and base_node_key != "src_dataset":
        _, _, statuses, _ = inspect_pipeline_cache(
            store=store,
            dataset_id=dataset_id,
            nodes=graph["nodes"],
            compute_mode="sample_50k",
        )
        match = next((s for s in statuses if s["node_key"] == base_node_key), None)
        if match and match["cache_hit"]:
            avail = match["branch_outputs"]
            chosen = branch if branch in avail else avail[0]
            cp = store.checkpoint_parquet_path(match["cache_key"], chosen)
            if cp.exists():
                input_pq = cp

    cat = candidate_node["category"]
    op_name = candidate_node["op_name"]
    params = candidate_node.get("params", {})
    code_spec = candidate_node.get("code_spec")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_dir = Path(tmpdir)
        indexed_pq = tmp_dir / "before_idx.parquet"
        out_pq = tmp_dir / "after.parquet"

        # Tag rows with __preview_row_id for exact cell-by-cell & dropped-row diffing
        lf_before = pl.scan_parquet(input_pq).with_row_index("__preview_row_id")
        lf_before.sink_parquet(indexed_pq, compression="zstd")

        before_df_schema = pl.scan_parquet(indexed_pq).collect_schema().names()
        before_cols = [c for c in before_df_schema if c != "__preview_row_id"]

        if cat == "split":
            out_paths = {b: tmp_dir / f"{b}.parquet" for b in ("train", "val", "test")}
            counts = execute_split_node(indexed_pq, out_paths, params)
            shutil.copy2(out_paths["train"], out_pq)
            split_summary = counts
        elif cat == "code_escape" and code_spec and code_spec.get("language") == "duckdb_sql":
            execute_duckdb_sql_escape(indexed_pq, out_pq, str(code_spec.get("source", "")))
            split_summary = None
        elif cat == "stateful_fit_transform":
            fitted_state = fit_stateful_operator(indexed_pq, op_name, params)
            lf_after = apply_stateful_transform_polars(
                pl.scan_parquet(indexed_pq),
                op_name,
                params,
                fitted_state,
                is_train_fit_pass=True,
            )
            lf_after.sink_parquet(out_pq, compression="zstd")
            split_summary = None
        else:
            lf_after = apply_stateless_polars(
                pl.scan_parquet(indexed_pq),
                op_name,
                params,
                code_spec=code_spec,
            )
            lf_after.sink_parquet(out_pq, compression="zstd")
            split_summary = None

        after_schema = pl.scan_parquet(out_pq).collect_schema().names()
        after_cols = [c for c in after_schema if c != "__preview_row_id"]
        has_row_id = "__preview_row_id" in after_schema

        rows_before = _count_parquet_rows(indexed_pq)
        rows_after = _count_parquet_rows(out_pq)
        rows_dropped = max(0, rows_before - rows_after)

        columns_added = [c for c in after_cols if c not in before_cols]
        columns_removed = [c for c in before_cols if c not in after_cols]
        shared_cols = [c for c in before_cols if c in after_cols]

        # Compute exact cells_modified across the 50k sample on target/shared columns
        target_cols = resolve_param_columns(params)
        if op_name == "rename_column" and params.get("to_column"):
            target_cols = [str(params["to_column"])]
        compare_cols = [c for c in (target_cols or shared_cols[:6]) if c in shared_cols]

        cells_modified = 0
        if has_row_id and compare_cols:
            before_sub = pl.scan_parquet(indexed_pq).select(["__preview_row_id", *compare_cols])
            after_sub = pl.scan_parquet(out_pq).select(["__preview_row_id", *compare_cols])
            joined_cnt = before_sub.join(after_sub, on="__preview_row_id", how="inner", suffix="__after")
            diff_exprs = [
                (
                    (pl.col(c).cast(pl.String) != pl.col(f"{c}__after").cast(pl.String))
                    | (pl.col(c).is_null() != pl.col(f"{c}__after").is_null())
                )
                .cast(pl.Int64)
                .sum()
                .alias(c)
                for c in compare_cols
            ]
            cnt_df = joined_cnt.select(diff_exprs).collect()
            cells_modified = sum(int(cnt_df[c][0] or 0) for c in compare_cols)
        if columns_added:
            cells_modified += rows_after * len(columns_added)

        # Windowed Ghost Diff for visible grid rows [offset, offset + limit)
        before_win = (
            pl.scan_parquet(indexed_pq)
            .filter(
                (pl.col("__preview_row_id") >= offset)
                & (pl.col("__preview_row_id") < offset + limit)
            )
            .collect()
        )
        dropped_row_indices: list[int] = []
        modified_cells: list[dict[str, Any]] = []
        added_rows_map: dict[int, dict[str, Any]] = {}

        if has_row_id:
            after_win = (
                pl.scan_parquet(out_pq)
                .filter(
                    (pl.col("__preview_row_id") >= offset)
                    & (pl.col("__preview_row_id") < offset + limit)
                )
                .collect()
            )
            after_by_id = {int(r["__preview_row_id"]): r for r in after_win.iter_rows(named=True)}
            for b_row in before_win.iter_rows(named=True):
                rid = int(b_row["__preview_row_id"])
                a_row = after_by_id.get(rid)
                if a_row is None:
                    dropped_row_indices.append(rid)
                    continue
                for col in compare_cols:
                    ov = _json_val(b_row.get(col))
                    nv = _json_val(a_row.get(col))
                    if ov != nv:
                        modified_cells.append(
                            {
                                "row_index": rid,
                                "column": col,
                                "old_value": ov,
                                "new_value": nv,
                            }
                        )
                if columns_added:
                    added_rows_map[rid] = {c: _json_val(a_row.get(c)) for c in columns_added}

        # Before/after distribution diffs on impacted columns (up to 4)
        before_profile = compute_streaming_profile(indexed_pq)
        after_profile = compute_streaming_profile(out_pq)
        b_map = {c["name"]: c for c in before_profile["columns"]}
        a_map = {c["name"]: c for c in after_profile["columns"]}

        diff_cols = [c for c in (target_cols + columns_added) if c in a_map][:4]
        if not diff_cols:
            diff_cols = [c for c in after_cols[:2] if c in a_map]

        column_diffs = []
        for c in diff_cols:
            bc = b_map.get(c)
            ac = a_map.get(c)
            column_diffs.append(
                {
                    "column": c,
                    "is_new": bc is None,
                    "null_pct_before": bc["null_pct"] if bc else None,
                    "null_pct_after": ac["null_pct"] if ac else None,
                    "skew_before": bc["moments"]["skewness"] if bc else None,
                    "skew_after": ac["moments"]["skewness"] if ac else None,
                    "mean_before": bc["moments"]["mean"] if bc else None,
                    "mean_after": ac["moments"]["mean"] if ac else None,
                    "histogram_before": bc["histogram"] if bc else None,
                    "histogram_after": ac["histogram"] if ac else None,
                }
            )

        # Validation warning check for this candidate step in context
        col_roles = _column_roles_from_report(report)
        candidate_nodes = [*(graph["nodes"] if graph else []), candidate_node]
        ordered, issues = validate_pipeline_dag(candidate_nodes, column_roles=col_roles)
        leakage_status = compute_leakage_status(ordered, issues)
        node_warnings = [
            i for i in issues if i.get("node_key") in (candidate_node["node_key"], None)
        ]

        return {
            "impact_summary": {
                "rows_before": rows_before,
                "rows_after": rows_after,
                "rows_dropped": rows_dropped,
                "cells_modified": cells_modified,
                "columns_added": columns_added,
                "columns_removed": columns_removed,
                "split_counts": split_summary,
                "preview_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            },
            "leakage_status": leakage_status,
            "warnings": node_warnings,
            "column_diffs": column_diffs,
            "ghost_diff": {
                "offset": offset,
                "limit": limit,
                "dropped_row_indices": dropped_row_indices,
                "modified_cells": modified_cells[:1500],
                "added_columns": columns_added,
                "added_rows": added_rows_map,
            },
        }
