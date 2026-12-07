from __future__ import annotations

import json
import math
import time
from pathlib import Path
from typing import Any

import polars as pl

from engine_core.dag.hashing import compute_node_cache_key
from engine_core.dag.operators import (
    apply_duckdb_sql_lazy,
    apply_resample_polars,
    apply_stateful_transform_polars,
    apply_stateless_polars,
    apply_virtual_split_polars,
    collect_lazy,
    fit_stateful_operator,
    resolve_param_columns,
)
from engine_core.dag.validator import (
    DAGValidationError,
    compute_leakage_status,
    schema_and_stats_from_report,
    schema_from_polars,
    validate_pipeline_dag,
)
from engine_core.profiling.sketches import compute_streaming_profile
from engine_core.storage.local_store import LocalDatasetStore, read_parquet_row_count

SPLIT_BRANCH_CODE = {"train": 0, "val": 1, "test": 2}


def _strip_rule_metadata_for_hash(node: dict[str, Any]) -> dict[str, Any]:
    """Keep optional UI selection_rule metadata outside the canonical SHA-256 params hash."""
    params = node.get("params") or {}
    if "selection_rule" not in params:
        return node
    cleaned_params = {k: v for k, v in params.items() if k != "selection_rule"}
    return {**node, "params": cleaned_params}


def _select_primary_upstream_key(node: dict[str, Any], ordered_prev_key: str | None) -> str | None:
    inputs = node.get("inputs") or []
    if not inputs:
        return ordered_prev_key
    non_fit = [e for e in inputs if e.get("target_port") != "fit_ref"]
    chosen = non_fit[0] if non_fit else inputs[0]
    return chosen.get("source_node_key") or ordered_prev_key


def _resolve_validation_inputs(
    store: LocalDatasetStore,
    dataset_id: str,
    compute_mode: str,
) -> tuple[dict[str, Any] | None, Path, dict[str, str], dict[str, str], dict[str, dict[str, Any]]]:
    report = store.load_health_report(dataset_id)
    base_pq = (
        store.sample_parquet_path(dataset_id)
        if compute_mode == "sample_50k"
        else store.full_parquet_path(dataset_id)
    )
    if not base_pq.exists():
        alt_pq = store.full_parquet_path(dataset_id)
        if alt_pq.exists():
            base_pq = alt_pq

    base_schema, col_roles, col_stats = schema_and_stats_from_report(report)
    if base_pq.exists():
        try:
            pq_schema = schema_from_polars(pl.scan_parquet(base_pq).collect_schema())
            if not base_schema:
                base_schema = pq_schema
            else:
                for col_name, kind in pq_schema.items():
                    if col_name not in base_schema or base_schema[col_name] == "unknown":
                        base_schema[col_name] = kind
        except Exception:
            pass
    return report, base_pq, base_schema, col_roles, col_stats


def _step_lazy_transform(
    *,
    store: LocalDatasetStore,
    node: dict[str, Any],
    upstream_lf: pl.LazyFrame,
    cache_key: str,
    materialize_fit_artifact: bool = True,
) -> tuple[pl.LazyFrame, bool]:
    """Attach a node's lazy transformation onto upstream_lf using artifact-only stateful caching."""
    cat = node["category"]
    op_name = node["op_name"]
    params = node.get("params") or {}
    code_spec = node.get("code_spec")
    has_split = "__split" in upstream_lf.collect_schema().names()

    if cat == "split":
        return apply_virtual_split_polars(upstream_lf, params), False

    if cat in ("stateless_transform", "sink"):
        if cat == "sink":
            return upstream_lf, False
        return apply_stateless_polars(upstream_lf, op_name, params, code_spec=code_spec), False

    if cat == "code_escape":
        if code_spec and code_spec.get("language") == "duckdb_sql":
            return apply_duckdb_sql_lazy(upstream_lf, str(code_spec.get("source", ""))), False
        return apply_stateless_polars(upstream_lf, op_name, params, code_spec=code_spec), False

    if cat == "stateful_fit_transform":
        cdir = store.checkpoint_dir(cache_key)
        fit_file = cdir / "fit_state.json"
        if fit_file.exists():
            fitted_state = json.loads(fit_file.read_text(encoding="utf-8"))
        else:
            # Structural leakage isolation: fit strictly on train split (__split == 0) whenever split exists
            fit_lf = upstream_lf.filter(pl.col("__split") == 0) if has_split else upstream_lf
            fitted_state = fit_stateful_operator(fit_lf, op_name, params)
            if materialize_fit_artifact:
                fit_file.write_text(json.dumps(fitted_state), encoding="utf-8")

        transformed = apply_stateful_transform_polars(
            upstream_lf,
            op_name,
            params,
            fitted_state,
            is_train_fit_pass=(not has_split),
        )
        return transformed, fit_file.exists()

    if cat == "resample":
        return apply_resample_polars(upstream_lf, params), False

    return upstream_lf, False


def _compute_branch_row_counts(df: pl.DataFrame) -> tuple[list[str], dict[str, int]]:
    if "__split" in df.columns:
        grp = df.group_by("__split").len()
        by_code = {int(r["__split"]): int(r["len"]) for r in grp.iter_rows(named=True)}
        counts = {
            "train": by_code.get(0, 0),
            "val": by_code.get(1, 0),
            "test": by_code.get(2, 0),
        }
        return ["train", "val", "test"], counts
    return ["out"], {"out": int(df.height)}


def inspect_pipeline_cache(
    *,
    store: LocalDatasetStore,
    dataset_id: str,
    nodes: list[dict[str, Any]],
    compute_mode: str = "sample_50k",
) -> tuple[bool, list[dict[str, Any]], list[dict[str, Any]], str]:
    """Validate DAG via schema compiler, compute leakage_status, and check artifact cache hits."""
    report, _, base_schema, col_roles, col_stats = _resolve_validation_inputs(
        store, dataset_id, compute_mode
    )
    ordered, issues = validate_pipeline_dag(
        nodes,
        base_schema=base_schema or None,
        column_roles=col_roles,
        column_stats=col_stats,
    )
    leakage_status = compute_leakage_status(ordered, issues)
    is_valid = leakage_status != "error_leakage"

    cache_keys: dict[str, str] = {}
    statuses: list[dict[str, Any]] = []
    has_split_by_node: dict[str, bool] = {}

    for node in ordered:
        nk = node["node_key"]
        cat = node["category"]
        inputs = node.get("inputs", [])
        upstreams = [
            {
                "target_port": e.get("target_port", "in"),
                "source_port": e.get("source_port", "out"),
                "upstream_cache_key": cache_keys.get(e["source_node_key"], "missing"),
            }
            for e in inputs
        ]
        has_split = cat == "split" or any(
            has_split_by_node.get(e["source_node_key"], False) for e in inputs
        )
        has_split_by_node[nk] = has_split

        hash_node = _strip_rule_metadata_for_hash(node)
        if cat == "source" and report and "content_sha256" not in hash_node.get("params", {}):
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
        is_hit = manifest is not None
        if is_hit and cat == "stateful_fit_transform":
            is_hit = (store.checkpoint_dir(ckey) / "fit_state.json").exists()

        default_branches = ["train", "val", "test"] if has_split else ["out"]
        statuses.append(
            {
                "node_key": nk,
                "cache_key": ckey,
                "cache_hit": is_hit,
                "category": cat,
                "branch_outputs": manifest["branch_outputs"] if manifest else default_branches,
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
    """
    Validate and execute DAG with lazy chaining, virtual `__split` isolation,
    and artifact-only checkpoint caching (zero Parquet duplicates written).
    """
    t_total = time.perf_counter()
    dataset_report, source_parquet, base_schema, col_roles, col_stats = _resolve_validation_inputs(
        store, dataset_id, compute_mode
    )
    if dataset_report is None:
        raise ValueError(f"Dataset '{dataset_id}' not found.")

    ordered, issues = validate_pipeline_dag(
        nodes,
        base_schema=base_schema or None,
        column_roles=col_roles,
        column_stats=col_stats,
    )
    leakage_status = compute_leakage_status(ordered, issues)
    errors = [i for i in issues if i["severity"] == "error"]
    if errors:
        raise DAGValidationError(errors)

    cache_keys: dict[str, str] = {}
    lf_by_node: dict[str, pl.LazyFrame] = {}
    statuses: list[dict[str, Any]] = []
    prev_nk: str | None = None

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

        if cat == "source":
            curr_lf = pl.scan_parquet(source_parquet)
        else:
            parent_key = _select_primary_upstream_key(node, prev_nk)
            upstream_lf = lf_by_node[parent_key] if parent_key and parent_key in lf_by_node else pl.scan_parquet(source_parquet)
            curr_lf, _ = _step_lazy_transform(
                store=store,
                node=node,
                upstream_lf=upstream_lf,
                cache_key=ckey,
                materialize_fit_artifact=True,
            )

        lf_by_node[nk] = curr_lf
        prev_nk = nk

        manifest = store.load_checkpoint_manifest(ckey)
        fit_ok = cat != "stateful_fit_transform" or (store.checkpoint_dir(ckey) / "fit_state.json").exists()
        if manifest is not None and fit_ok:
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
        if cat == "source":
            out_branches = ["out"]
            row_counts = {"out": read_parquet_row_count(source_parquet)}
            profile = compute_streaming_profile(source_parquet)
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")
        else:
            df_node = collect_lazy(curr_lf)
            out_branches, row_counts = _compute_branch_row_counts(df_node)
            profile_df = df_node.drop("__split") if "__split" in df_node.columns else df_node
            # For split, compute profile on train subset; otherwise full node output
            if cat == "split" and "__split" in df_node.columns:
                profile_df = df_node.filter(pl.col("__split") == 0).drop("__split")
            profile = compute_streaming_profile(profile_df.to_arrow())
            (cdir / "sketches.json").write_text(json.dumps(profile), encoding="utf-8")

        manifest_data = {
            "cache_key": ckey,
            "node_key": nk,
            "op_name": node["op_name"],
            "category": cat,
            "artifact_only": True,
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


def resolve_pipeline_lazyframe(
    *,
    store: LocalDatasetStore,
    dataset_id: str,
    pipeline_id: str | None,
    node_key: str | None,
    branch: str = "out",
    mode: str = "sample_50k",
    include_split: bool = False,
) -> tuple[Path | pl.LazyFrame, list[str], int | None]:
    """
    Resolve raw dataset Parquet path or compose the lazy Polars plan up to `node_key`
    using artifact-only checkpoints (`fit_state.json`) and virtual `__split` filtering.
    """
    report, base_pq, base_schema, col_roles, col_stats = _resolve_validation_inputs(
        store, dataset_id, mode
    )
    if report is None:
        raise ValueError(f"Dataset '{dataset_id}' not found.")

    raw_total = (
        int(report["sample_row_count"])
        if mode == "sample_50k"
        else int(report["row_count"])
    )
    raw_cols = [c["name"] for c in report["columns"]]

    if not pipeline_id or not node_key or node_key == "src_dataset":
        return base_pq, raw_cols, raw_total

    graph = store.load_pipeline(pipeline_id)
    if not graph:
        return base_pq, raw_cols, raw_total

    ordered, _ = validate_pipeline_dag(
        graph["nodes"],
        base_schema=base_schema or None,
        column_roles=col_roles,
        column_stats=col_stats,
    )
    if not ordered or ordered[-1]["node_key"] == "src_dataset" and node_key == "src_dataset":
        return base_pq, raw_cols, raw_total

    cache_keys: dict[str, str] = {}
    lf_by_node: dict[str, pl.LazyFrame] = {}
    prev_nk: str | None = None
    target_lf: pl.LazyFrame | None = None
    target_ckey: str | None = None

    for node in ordered:
        nk = node["node_key"]
        cat = node["category"]
        params = node.get("params") or {}
        inputs = node.get("inputs") or []

        hash_node = _strip_rule_metadata_for_hash(node)
        if cat == "source":
            params = {**params, "dataset_id": dataset_id, "content_sha256": report["content_sha256"]}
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
            compute_mode=mode,
            node=hash_node,
            upstream_hashes=upstreams,
        )
        cache_keys[nk] = ckey

        if cat == "source":
            curr_lf = pl.scan_parquet(base_pq)
        else:
            parent_key = _select_primary_upstream_key(node, prev_nk)
            upstream_lf = lf_by_node[parent_key] if parent_key and parent_key in lf_by_node else pl.scan_parquet(base_pq)
            curr_lf, _ = _step_lazy_transform(
                store=store,
                node=node,
                upstream_lf=upstream_lf,
                cache_key=ckey,
                materialize_fit_artifact=True,
            )

        lf_by_node[nk] = curr_lf
        prev_nk = nk
        if nk == node_key:
            target_lf = curr_lf
            target_ckey = ckey
            break

    if target_lf is None:
        return base_pq, raw_cols, raw_total

    schema_names = target_lf.collect_schema().names()
    if "__split" in schema_names:
        if branch in SPLIT_BRANCH_CODE:
            target_lf = target_lf.filter(pl.col("__split") == SPLIT_BRANCH_CODE[branch])
        if not include_split:
            target_lf = target_lf.drop("__split")

    user_cols = [c for c in target_lf.collect_schema().names()]
    cached_total: int | None = None
    if target_ckey:
        manifest = store.load_checkpoint_manifest(target_ckey)
        if manifest and manifest.get("row_counts"):
            rc_map = manifest["row_counts"]
            if branch in rc_map and rc_map[branch] is not None:
                cached_total = int(rc_map[branch])
            elif branch == "out":
                cached_total = sum(int(v) for v in rc_map.values() if v is not None)

    return target_lf, user_cols, cached_total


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
    Dry-run a candidate transform on the active 50k sample purely in-memory via Polars LazyFrame
    + zero-copy Arrow DuckDB profiling without mutating the DAG or writing Parquet temp files.
    """
    t0 = time.perf_counter()
    graph = store.load_pipeline(pipeline_id)
    report, _, base_schema, col_roles, col_stats = _resolve_validation_inputs(
        store, dataset_id, "sample_50k"
    )
    if report is None:
        raise ValueError(f"Dataset '{dataset_id}' not found.")

    src_or_lf, _, _ = resolve_pipeline_lazyframe(
        store=store,
        dataset_id=dataset_id,
        pipeline_id=pipeline_id,
        node_key=base_node_key,
        branch=branch,
        mode="sample_50k",
        include_split=True,
    )
    base_lf = pl.scan_parquet(src_or_lf) if isinstance(src_or_lf, Path) else src_or_lf
    indexed_before_lf = base_lf.with_row_index("__preview_row_id")
    before_schema_names = [
        c for c in indexed_before_lf.collect_schema().names()
        if c not in ("__preview_row_id", "__split")
    ]

    cat = candidate_node["category"]
    op_name = candidate_node["op_name"]
    params = candidate_node.get("params", {})
    code_spec = candidate_node.get("code_spec")
    has_split = "__split" in indexed_before_lf.collect_schema().names()

    split_summary: dict[str, int] | None = None
    if cat == "split":
        lf_after = apply_virtual_split_polars(indexed_before_lf, params)
    elif cat == "code_escape" and code_spec and code_spec.get("language") == "duckdb_sql":
        lf_after = apply_duckdb_sql_lazy(indexed_before_lf, str(code_spec.get("source", "")))
    elif cat == "stateful_fit_transform":
        fit_lf = indexed_before_lf.filter(pl.col("__split") == 0) if has_split else indexed_before_lf
        fitted_state = fit_stateful_operator(fit_lf, op_name, params)
        lf_after = apply_stateful_transform_polars(
            indexed_before_lf,
            op_name,
            params,
            fitted_state,
            is_train_fit_pass=(not has_split),
        )
    elif cat == "resample":
        lf_after = apply_resample_polars(indexed_before_lf, params)
    else:
        lf_after = apply_stateless_polars(
            indexed_before_lf,
            op_name,
            params,
            code_spec=code_spec,
        )

    # Materialize indexed before & after in memory (capped at 50k sample)
    before_full = collect_lazy(indexed_before_lf)
    after_full = collect_lazy(lf_after)

    if cat == "split" and "__split" in after_full.columns:
        _, split_summary = _compute_branch_row_counts(after_full)
        after_full = after_full.filter(pl.col("__split") == 0)

    before_clean = before_full.drop("__split") if "__split" in before_full.columns else before_full
    after_clean = after_full.drop("__split") if "__split" in after_full.columns else after_full

    after_cols = [c for c in after_clean.columns if c != "__preview_row_id"]
    has_row_id = "__preview_row_id" in after_clean.columns

    rows_before = int(before_clean.height)
    rows_after = int(after_clean.height)
    rows_dropped = max(0, rows_before - rows_after)

    columns_added = [c for c in after_cols if c not in before_schema_names]
    columns_removed = [c for c in before_schema_names if c not in after_cols]
    shared_cols = [c for c in before_schema_names if c in after_cols]

    target_cols = resolve_param_columns(params)
    if op_name == "rename_column" and params.get("to_column"):
        target_cols = [str(params["to_column"])]
    compare_cols = [c for c in (target_cols or shared_cols[:6]) if c in shared_cols]

    cells_modified = 0
    if has_row_id and compare_cols:
        b_sub = before_clean.select(["__preview_row_id", *compare_cols])
        a_sub = after_clean.select(["__preview_row_id", *compare_cols])
        joined = b_sub.join(a_sub, on="__preview_row_id", how="inner", suffix="__after")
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
        cnt_df = joined.select(diff_exprs)
        cells_modified = sum(int(cnt_df[c][0] or 0) for c in compare_cols)
    if columns_added:
        cells_modified += rows_after * len(columns_added)

    # Windowed Ghost Diff for visible grid rows [offset, offset + limit)
    before_win = before_clean.filter(
        (pl.col("__preview_row_id") >= offset) & (pl.col("__preview_row_id") < offset + limit)
    )
    dropped_row_indices: list[int] = []
    modified_cells: list[dict[str, Any]] = []
    added_rows_map: dict[int, dict[str, Any]] = {}

    if has_row_id:
        after_win = after_clean.filter(
            (pl.col("__preview_row_id") >= offset) & (pl.col("__preview_row_id") < offset + limit)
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

    # Zero-copy Arrow profiling ONLY on impacted columns (<= 4)
    diff_cols = [c for c in (target_cols + columns_added) if c in after_cols][:4]
    if not diff_cols:
        diff_cols = [c for c in after_cols[:2]]

    before_target = [c for c in diff_cols if c in before_schema_names]
    before_arrow = before_clean.select(before_target).to_arrow() if before_target else None
    after_arrow = after_clean.select(diff_cols).to_arrow() if diff_cols else None

    before_profile = (
        compute_streaming_profile(before_arrow, target_columns=before_target)
        if before_arrow is not None
        else {"columns": []}
    )
    after_profile = (
        compute_streaming_profile(after_arrow, target_columns=diff_cols)
        if after_arrow is not None
        else {"columns": []}
    )
    b_map = {c["name"]: c for c in before_profile["columns"]}
    a_map = {c["name"]: c for c in after_profile["columns"]}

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

    candidate_nodes = [*(graph["nodes"] if graph else []), candidate_node]
    ordered, issues = validate_pipeline_dag(
        candidate_nodes,
        base_schema=base_schema or None,
        column_roles=col_roles,
        column_stats=col_stats,
    )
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
