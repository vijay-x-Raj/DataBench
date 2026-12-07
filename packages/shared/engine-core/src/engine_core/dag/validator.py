from __future__ import annotations

from collections import defaultdict, deque
import datetime as _dt
import math
from typing import Any

from engine_core.dag.operators import slugify_sentinel_token


class DAGValidationError(ValueError):
    """Raised when a pipeline DAG contains cycles, schema errors, sequence bugs, or data-leakage violations."""

    def __init__(self, issues: list[dict[str, Any]]) -> None:
        self.issues = issues
        super().__init__(issues[0]["message"] if issues else "Invalid pipeline DAG.")


NUMERIC_OPS = {"scale_numeric", "clip_outliers", "log_transform"}
STRING_OPS = {"clean_text"}


def _normalize_dtype_kind(raw: str | None) -> str:
    if not raw:
        return "unknown"
    u = str(raw).upper()
    if any(t in u for t in ("INT", "FLOAT", "DOUBLE", "DECIMAL", "REAL", "NUMERIC", "NUMBER")):
        return "numeric"
    if any(t in u for t in ("CHAR", "STR", "UTF8", "TEXT")):
        return "string"
    if any(t in u for t in ("DATE", "TIME")):
        return "datetime"
    if "BOOL" in u:
        return "boolean"
    return "unknown"


def schema_from_polars(schema: Any) -> dict[str, str]:
    """Convert a Polars Schema (lf.collect_schema()) into normalized compiler dtype kinds without scanning data."""
    return {
        str(name): _normalize_dtype_kind(str(dtype))
        for name, dtype in dict(schema).items()
        if str(name) != "__split"
    }


def schema_and_stats_from_report(
    report: dict[str, Any] | None,
) -> tuple[dict[str, str], dict[str, str], dict[str, dict[str, Any]]]:
    """Extract normalized physical dtype schema, semantic roles, and profiled min bounds from health_report."""
    if not report:
        return {}, {}, {}
    base_schema: dict[str, str] = {}
    roles: dict[str, str] = {}
    stats: dict[str, dict[str, Any]] = {}
    for col in report.get("columns", []):
        name = str(col["name"])
        base_schema[name] = _normalize_dtype_kind(col.get("physical_type"))
        roles[name] = str(col.get("semantic_role", "feature"))
        q = col.get("quantiles") or {}
        raw_min = q.get("min")
        min_val: float | None = None
        if isinstance(raw_min, (int, float)):
            min_val = float(raw_min)
        stats[name] = {
            "min": min_val,
            "null_count": col.get("null_count"),
            "logical_type": col.get("logical_type"),
        }
    return base_schema, roles, stats


def _node_requires_fit(node: dict[str, Any]) -> bool:
    if node.get("category") != "stateful_fit_transform":
        return False
    if node.get("op_name") == "fill_missing":
        strategy = str((node.get("params") or {}).get("strategy", "median"))
        if strategy in ("constant", "ffill", "bfill"):
            return False
    return True


def _extract_target_columns(node: dict[str, Any]) -> list[str]:
    p = node.get("params") or {}
    op = node.get("op_name", "")
    cols: list[str] = []
    if op == "rename_columns" and isinstance(p.get("mapping"), dict):
        return [str(k) for k in p["mapping"].keys() if k]
    if op == "patch_cells" and isinstance(p.get("patches"), list):
        seen: set[str] = set()
        for patch in p["patches"]:
            c = str(patch.get("column", ""))
            if c and c not in seen:
                seen.add(c)
                cols.append(c)
        return cols
    if isinstance(p.get("columns"), list):
        cols.extend(str(c) for c in p["columns"] if c)
    for key in ("column", "from_column", "left_column", "right_column"):
        if p.get(key):
            val = str(p[key])
            if val not in cols:
                cols.append(val)
    return cols


def _extract_referenced_columns(node: dict[str, Any]) -> list[str]:
    p = node.get("params") or {}
    op = node.get("op_name", "")
    if op in ("custom_code", "drop_rows") or node.get("category") in ("source", "sink"):
        return []
    cols: list[str] = []
    if op == "rename_columns" and isinstance(p.get("mapping"), dict):
        return [str(k) for k in p["mapping"].keys() if k]
    if op == "patch_cells" and isinstance(p.get("patches"), list):
        seen: set[str] = set()
        for patch in p["patches"]:
            c = str(patch.get("column", ""))
            if c and c not in seen:
                seen.add(c)
                cols.append(c)
        return cols
    if op == "reorder_columns" and isinstance(p.get("order"), list):
        return [str(c) for c in p["order"] if c]
    if isinstance(p.get("columns"), list):
        cols.extend(str(c) for c in p["columns"] if c)
    for key in ("column", "from_column", "left_column", "right_column", "target_column", "time_column"):
        if p.get(key):
            val = str(p[key])
            if val not in cols:
                cols.append(val)
    return cols


def topological_sort_nodes(nodes: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return topologically ordered active nodes plus any structural cycle/reference issues."""
    active_nodes = [n for n in nodes if not n.get("is_disabled", False)]
    by_key = {n["node_key"]: n for n in active_nodes}
    issues: list[dict[str, Any]] = []

    in_degree: dict[str, int] = {k: 0 for k in by_key}
    adj: dict[str, list[str]] = defaultdict(list)

    for node in active_nodes:
        nk = node["node_key"]
        seen_parents: set[str] = set()
        for edge in node.get("inputs", []):
            src = edge["source_node_key"]
            if src not in by_key:
                issues.append(
                    {
                        "code": "ERR_MISSING_UPSTREAM",
                        "node_key": nk,
                        "severity": "error",
                        "message": f"Node '{nk}' references missing or disabled upstream '{src}'.",
                    }
                )
                continue
            if src not in seen_parents:
                adj[src].append(nk)
                in_degree[nk] += 1
                seen_parents.add(src)

    queue: deque[str] = deque(k for k, deg in in_degree.items() if deg == 0)
    ordered: list[dict[str, Any]] = []

    while queue:
        curr = queue.popleft()
        ordered.append(by_key[curr])
        for nxt in adj[curr]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(ordered) != len(by_key):
        issues.append(
            {
                "code": "ERR_CYCLE_DETECTED",
                "node_key": None,
                "severity": "error",
                "message": "Pipeline contains a cycle; graphs must be strictly acyclic (DAG).",
            }
        )

    return ordered, issues


def validate_pipeline_dag(
    nodes: list[dict[str, Any]],
    *,
    base_schema: dict[str, str] | None = None,
    column_roles: dict[str, str] | None = None,
    column_stats: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Compiler-style static pre-execution validator:
      1. DAG topology & cycles
      2. Leakage prevention (pre-split stateful warning w/ auto-fix, hard block on fitting on val/test)
      3. Schema integrity (ERR_MISSING_COLUMN, ERR_INVALID_DTYPE) without data scan
      4. Sequence & domain rules (ERR_SCALE_BEFORE_CLIP, ERR_SCALE_BEFORE_IMPUTE, ERR_ENCODE_BEFORE_CLEAN, ERR_NEGATIVE_DOMAIN)
      5. Semantic ID/Target mutation warnings
    """
    ordered, issues = topological_sort_nodes(nodes)
    if any(i["code"] == "ERR_CYCLE_DETECTED" for i in issues):
        return ordered, issues

    norm_base: dict[str, str] | None = (
        {k: _normalize_dtype_kind(v) for k, v in base_schema.items() if k != "__split"}
        if base_schema is not None
        else None
    )
    init_mins: dict[str, float | None] = {}
    if column_stats:
        for col_name, st in column_stats.items():
            mv = st.get("min")
            init_mins[col_name] = float(mv) if isinstance(mv, (int, float)) else None

    state_by_node: dict[str, dict[str, Any]] = {}

    def _merge_upstream_state(inputs: list[dict[str, Any]]) -> dict[str, Any]:
        if not inputs:
            return {
                "columns": dict(norm_base) if norm_base is not None else {},
                "dropped": set(),
                "ops_history": defaultdict(list),
                "min_bounds": dict(init_mins),
                "has_split": False,
            }
        # Primary edge is non-fit_ref upstream (or first edge)
        primary_edges = [e for e in inputs if e.get("target_port") != "fit_ref"] or inputs
        merged_cols: dict[str, str] = {}
        merged_dropped: set[str] = set()
        merged_hist: dict[str, list[str]] = defaultdict(list)
        merged_mins: dict[str, float | None] = {}
        has_split = False

        for edge in primary_edges:
            src_st = state_by_node.get(edge["source_node_key"])
            if not src_st:
                continue
            has_split = has_split or src_st["has_split"]
            merged_cols.update(src_st["columns"])
            merged_dropped.update(src_st["dropped"])
            merged_mins.update(src_st["min_bounds"])
            for c, h in src_st["ops_history"].items():
                for item in h:
                    if item not in merged_hist[c]:
                        merged_hist[c].append(item)

        if not merged_cols and norm_base is not None:
            merged_cols = dict(norm_base)
            merged_mins = dict(init_mins)

        return {
            "columns": merged_cols,
            "dropped": merged_dropped,
            "ops_history": merged_hist,
            "min_bounds": merged_mins,
            "has_split": has_split,
        }

    for node in ordered:
        nk = node["node_key"]
        cat = node["category"]
        op = node.get("op_name", "")
        params = node.get("params") or {}
        inputs = node.get("inputs", [])

        st = _merge_upstream_state(inputs)
        has_split = st["has_split"]

        if cat == "split":
            if has_split:
                issues.append(
                    {
                        "code": "ERR_NESTED_SPLIT",
                        "node_key": nk,
                        "severity": "warning",
                        "message": f"Split node '{nk}' sits downstream of an existing split.",
                    }
                )
            has_split = True

        # Check Schema & Sequence & Domain for non-source/non-sink nodes
        if cat not in ("source", "sink"):
            ref_cols = _extract_referenced_columns(node)
            target_cols = _extract_target_columns(node)

            # 1) Schema Integrity: missing / dropped column & dtype verification
            for col in ref_cols:
                if col in st["dropped"] or (norm_base is not None and col not in st["columns"]):
                    issues.append(
                        {
                            "code": "ERR_MISSING_COLUMN",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                f"Column '{col}' referenced by '{node.get('label', nk)}' "
                                "was dropped upstream or does not exist in schema."
                            ),
                        }
                    )
                    continue

                if norm_base is not None and col in st["columns"]:
                    dtype_kind = st["columns"][col]
                    if op in NUMERIC_OPS and dtype_kind not in ("numeric", "unknown"):
                        issues.append(
                            {
                                "code": "ERR_INVALID_DTYPE",
                                "node_key": nk,
                                "severity": "error",
                                "message": (
                                    f"Operator '{op}' requires a numeric column, but '{col}' has type '{dtype_kind}'."
                                ),
                            }
                        )
                    elif op in STRING_OPS and dtype_kind not in ("string", "unknown"):
                        issues.append(
                            {
                                "code": "ERR_INVALID_DTYPE",
                                "node_key": nk,
                                "severity": "error",
                                "message": (
                                    f"Operator '{op}' requires a text/string column, but '{col}' has type '{dtype_kind}'."
                                ),
                            }
                        )
                    elif (
                        op == "fill_missing"
                        and str(params.get("strategy", "median")) in ("median", "mean")
                        and dtype_kind not in ("numeric", "unknown")
                    ):
                        issues.append(
                            {
                                "code": "ERR_INVALID_DTYPE",
                                "node_key": nk,
                                "severity": "error",
                                "message": (
                                    f"Operator 'fill_missing' with strategy '{params.get('strategy', 'median')}' "
                                    f"requires a numeric column, but '{col}' has type '{dtype_kind}'."
                                ),
                            }
                        )

            # Check duplicate / empty rename targets & patch_cells dtype compatibility
            if op == "rename_columns":
                raw_map = params.get("mapping") or {}
                cleaned_targets: list[str] = []
                renamed_keys: set[str] = set()
                has_empty = False
                for old_c, new_c in raw_map.items():
                    old_s = str(old_c)
                    new_s = str(new_c).strip()
                    if not new_s:
                        has_empty = True
                    elif old_s != new_s:
                        renamed_keys.add(old_s)
                        cleaned_targets.append(new_s)
                unrenamed = set(st["columns"].keys()) - renamed_keys
                has_dup = len(cleaned_targets) != len(set(cleaned_targets)) or any(
                    t in unrenamed for t in cleaned_targets
                )
                if has_empty or has_dup:
                    issues.append(
                        {
                            "code": "ERR_DUPLICATE_COLUMN",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                "Empty or duplicate column rename target detected; all output column names must be unique."
                            ),
                        }
                    )

            if op == "rename_column":
                old_c = str(params.get("from_column", ""))
                new_c = str(params.get("to_column", "")).strip()
                existing_other = set(st["columns"].keys()) - {old_c}
                if not new_c or new_c in existing_other:
                    issues.append(
                        {
                            "code": "ERR_DUPLICATE_COLUMN",
                            "node_key": nk,
                            "severity": "error",
                            "message": f"Invalid or duplicate target column name '{new_c}'.",
                        }
                    )

            if op == "patch_cells" and norm_base is not None:
                for patch in params.get("patches") or []:
                    col = str(patch.get("column", ""))
                    val = patch.get("value")
                    if col not in st["columns"] or val is None:
                        continue
                    dkind = st["columns"][col]
                    if dkind == "numeric":
                        try:
                            if isinstance(val, bool):
                                raise ValueError
                            fv = float(val.strip() if isinstance(val, str) else val)
                            if not math.isfinite(fv):
                                raise ValueError
                        except (TypeError, ValueError):
                            issues.append(
                                {
                                    "code": "ERR_INVALID_DTYPE",
                                    "node_key": nk,
                                    "severity": "error",
                                    "message": f"Cannot patch numeric column '{col}' with value {val!r}.",
                                }
                            )
                    elif dkind == "boolean":
                        if not isinstance(val, bool) and str(val).strip().lower() not in ("true", "false", "1", "0", "yes", "no"):
                            issues.append(
                                {
                                    "code": "ERR_INVALID_DTYPE",
                                    "node_key": nk,
                                    "severity": "error",
                                    "message": f"Cannot patch boolean column '{col}' with value {val!r}.",
                                }
                            )
                    elif dkind == "datetime":
                        try:
                            _dt.datetime.fromisoformat(str(val).strip().replace("Z", "+00:00"))
                        except ValueError:
                            issues.append(
                                {
                                    "code": "ERR_INVALID_DTYPE",
                                    "node_key": nk,
                                    "severity": "error",
                                    "message": f"Cannot patch datetime column '{col}' with value {val!r}.",
                                }
                            )

            # 2) Domain & Transformation Sequence rules per target column
            for col in target_cols:
                if col in st["dropped"]:
                    continue
                hist = st["ops_history"].get(col, [])

                if op == "clip_outliers" and "scale_numeric" in hist:
                    issues.append(
                        {
                            "code": "ERR_SCALE_BEFORE_CLIP",
                            "node_key": nk,
                            "severity": "error",
                            "suggested_fix": "swap_with_previous",
                            "message": (
                                f"Invalid sequence on '{col}': scale_numeric ran before clip_outliers "
                                "(outliers distort scaler bounds). Swap order so clipping runs first."
                            ),
                        }
                    )
                if op == "fill_missing" and "scale_numeric" in hist:
                    issues.append(
                        {
                            "code": "ERR_SCALE_BEFORE_IMPUTE",
                            "node_key": nk,
                            "severity": "error",
                            "suggested_fix": "swap_with_previous",
                            "message": (
                                f"Invalid sequence on '{col}': fill_missing cannot follow scale_numeric. "
                                "Impute missing values before scaling."
                            ),
                        }
                    )
                if op == "clean_text" and "encode_categorical" in hist:
                    issues.append(
                        {
                            "code": "ERR_ENCODE_BEFORE_CLEAN",
                            "node_key": nk,
                            "severity": "error",
                            "suggested_fix": "swap_with_previous",
                            "message": (
                                f"Invalid sequence on '{col}': clean_text cannot run after encode_categorical. "
                                "Normalize text before encoding categories."
                            ),
                        }
                    )
                if op == "normalize_sentinels" and "fill_missing" in hist:
                    issues.append(
                        {
                            "code": "ERR_IMPUTE_BEFORE_NORMALIZE",
                            "node_key": nk,
                            "severity": "error",
                            "suggested_fix": "swap_with_previous",
                            "message": (
                                f"Invalid sequence on '{col}': fill_missing ran before normalize_sentinels. "
                                "Normalize sentinel values before imputing missingness."
                            ),
                        }
                    )
                if op == "log_transform":
                    method = str(params.get("method", "log1p"))
                    min_v = st["min_bounds"].get(col)
                    if min_v is not None:
                        if method == "sqrt" and min_v < 0:
                            issues.append(
                                {
                                    "code": "ERR_NEGATIVE_DOMAIN",
                                    "node_key": nk,
                                    "severity": "error",
                                    "message": (
                                        f"Domain violation: sqrt transform on '{col}' has negative min ({min_v}). "
                                        "Filter or shift negative values first."
                                    ),
                                }
                            )
                        elif method != "sqrt" and min_v <= -1.0:
                            issues.append(
                                {
                                    "code": "ERR_NEGATIVE_DOMAIN",
                                    "node_key": nk,
                                    "severity": "error",
                                    "message": (
                                        f"Domain violation: log1p transform on '{col}' has min={min_v} <= -1. "
                                        "Shift values above -1 before applying log1p."
                                    ),
                                }
                            )

        # 3) Leakage & Split Isolation Rules
        if _node_requires_fit(node) and not has_split:
            issues.append(
                {
                    "code": "WARN_PRE_SPLIT_STATEFUL",
                    "node_key": nk,
                    "severity": "warning",
                    "suggested_fix": "insert_split_before",
                    "message": (
                        f"Data Leakage Risk: {node.get('label', nk)} is fitting on the full dataset. "
                        "Insert a Train/Test Split node upstream."
                    ),
                }
            )

        if cat == "stateful_fit_transform" and has_split:
            fit_edges = [e for e in inputs if e.get("target_port") == "fit_ref"]
            if fit_edges:
                bad_fits = [e for e in fit_edges if e.get("source_port") != "train"]
                if bad_fits:
                    issues.append(
                        {
                            "code": "ERR_DATA_LEAKAGE_DETECTED",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                f"Stateful node '{nk}' cannot fit on '{bad_fits[0]['source_port']}' port; "
                                "fit_ref must originate strictly from the 'train' split."
                            ),
                        }
                    )
            else:
                src_ports = {e.get("source_port", "out") for e in inputs}
                # Block explicit evaluation-only wiring ('val'/'test' without 'train' or virtual 'out')
                if src_ports and src_ports.issubset({"val", "test"}):
                    issues.append(
                        {
                            "code": "ERR_DATA_LEAKAGE_DETECTED",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                f"Stateful node '{nk}' cannot operate exclusively on evaluation branch {sorted(src_ports)} "
                                "without training data."
                            ),
                        }
                    )

        if cat == "resample":
            if not has_split:
                issues.append(
                    {
                        "code": "WARN_PRE_SPLIT_RESAMPLE",
                        "node_key": nk,
                        "severity": "warning",
                        "suggested_fix": "insert_split_before",
                        "message": f"Resampling node '{nk}' must sit downstream of a split node.",
                    }
                )
            eval_edges = [e for e in inputs if e.get("source_port") in ("val", "test")]
            if eval_edges:
                issues.append(
                    {
                        "code": "ERR_RESAMPLE_ON_EVAL_SPLIT",
                        "node_key": nk,
                        "severity": "error",
                        "message": (
                            f"Resampling node '{nk}' cannot run on '{eval_edges[0]['source_port']}' split; "
                            "resampling is strictly permitted on 'train' only."
                        ),
                    }
                )

        if column_roles and cat in ("stateful_fit_transform", "stateless_transform"):
            if op not in ("filter_rows", "drop_columns", "rename_column"):
                for col in _extract_target_columns(node):
                    role = column_roles.get(col)
                    if role in ("id", "target"):
                        issues.append(
                            {
                                "code": "WARN_MUTATING_ID_OR_TARGET",
                                "node_key": nk,
                                "severity": "warning",
                                "message": (
                                    f"Column '{col}' has semantic role '{role.upper()}'; "
                                    f"verify you intend to apply '{op}' to it."
                                ),
                            }
                        )

        if cat == "code_escape" and not has_split:
            issues.append(
                {
                    "code": "WARN_UNVERIFIED_CODE_PRE_SPLIT",
                    "node_key": nk,
                    "severity": "warning",
                    "message": (
                        f"Custom code node '{nk}' runs before a split; ensure it performs no "
                        "cross-row aggregations that leak target/distribution stats."
                    ),
                }
            )

        # Advance simulated schema + column op history for downstream nodes
        next_cols = dict(st["columns"])
        next_dropped = set(st["dropped"])
        next_hist: dict[str, list[str]] = defaultdict(list, {k: list(v) for k, v in st["ops_history"].items()})
        next_mins = dict(st["min_bounds"])

        tcols = _extract_target_columns(node)
        if op == "drop_columns":
            for c in tcols:
                next_cols.pop(c, None)
                next_dropped.add(c)
        elif op == "rename_column":
            old_c = str(params.get("from_column", ""))
            new_c = str(params.get("to_column", "")).strip()
            if old_c and new_c:
                next_cols[new_c] = next_cols.pop(old_c, "unknown")
                next_mins[new_c] = next_mins.pop(old_c, None)
                next_hist[new_c] = next_hist.pop(old_c, [])
                next_dropped.add(old_c)
        elif op == "rename_columns":
            raw_map = params.get("mapping") or {}
            saved_cols = {}
            saved_mins = {}
            saved_hist = {}
            for old_c, new_c in raw_map.items():
                old_s = str(old_c)
                new_s = str(new_c).strip()
                if old_s and new_s and old_s != new_s:
                    saved_cols[new_s] = next_cols.pop(old_s, "unknown")
                    saved_mins[new_s] = next_mins.pop(old_s, None)
                    saved_hist[new_s] = next_hist.pop(old_s, [])
                    next_dropped.add(old_s)
            for new_s, dtype_val in saved_cols.items():
                next_cols[new_s] = dtype_val
                next_mins[new_s] = saved_mins[new_s]
                next_hist[new_s] = saved_hist[new_s]
                next_dropped.discard(new_s)
        elif op == "reorder_columns":
            req_order = [str(c) for c in (params.get("order") or []) if str(c) in next_cols]
            rest = {c: next_cols[c] for c in next_cols if c not in req_order}
            reordered = {c: next_cols[c] for c in req_order}
            reordered.update(rest)
            next_cols = reordered
        elif op == "duplicate_column":
            src_c = str(params.get("column", ""))
            out_c = str(params.get("output_column") or f"{src_c}_copy").strip()
            if out_c:
                next_cols[out_c] = next_cols.get(src_c, "unknown")
                next_mins[out_c] = next_mins.get(src_c)
                next_dropped.discard(out_c)
        elif op == "formula_column":
            out_c = str(params.get("output_column", "")).strip()
            if out_c:
                next_cols[out_c] = "numeric"
                next_mins[out_c] = None
                next_dropped.discard(out_c)
        elif op == "cast_type":
            t_kind = _normalize_dtype_kind(str(params.get("target_type", "float64")))
            for c in tcols:
                next_cols[c] = t_kind
        elif op == "normalize_sentinels":
            add_ind = bool(params.get("add_indicators", False))
            tokens = [str(t) for t in (params.get("tokens") or []) if t is not None]
            cast_to = str(params.get("cast_to", "none") or "none").lower()
            target_kind = _normalize_dtype_kind(cast_to) if cast_to != "none" else None
            seen_ind: set[str] = set()
            for c in tcols:
                next_hist[c].append("normalize_sentinels")
                if add_ind and tokens:
                    for tok in tokens:
                        ind_col = f"{c}_was_{slugify_sentinel_token(tok)}"
                        if ind_col in seen_ind:
                            continue
                        seen_ind.add(ind_col)
                        next_cols[ind_col] = "boolean"
                        next_mins[ind_col] = 0.0
                        next_dropped.discard(ind_col)
                if target_kind and target_kind != "unknown":
                    next_cols[c] = target_kind
                    next_mins[c] = None
        elif op == "log_transform":
            out_c_single = str(params.get("output_column") or "")
            if len(tcols) == 1 and out_c_single and out_c_single != tcols[0]:
                next_cols[out_c_single] = "numeric"
                next_mins[out_c_single] = 0.0 if params.get("method") == "sqrt" else None
                next_dropped.discard(out_c_single)
            else:
                for c in tcols:
                    next_hist[c].append("log_transform")
        elif op == "fill_missing":
            add_ind = bool(params.get("add_indicator", False))
            for c in tcols:
                next_hist[c].append("fill_missing")
                if add_ind:
                    ind_col = f"{c}_is_missing"
                    next_cols[ind_col] = "numeric"
                    next_mins[ind_col] = 0.0
                    next_dropped.discard(ind_col)
        elif op == "clip_outliers":
            for c in tcols:
                next_hist[c].append("clip_outliers")
        elif op == "scale_numeric":
            for c in tcols:
                next_hist[c].append("scale_numeric")
                next_mins[c] = 0.0 if params.get("method") == "minmax" else None
        elif op == "encode_categorical":
            method = str(params.get("method", "onehot"))
            for c in tcols:
                next_hist[c].append("encode_categorical")
                if method == "frequency":
                    next_cols[f"{c}_freq"] = "numeric"
                elif method == "label":
                    next_cols[f"{c}_label"] = "numeric"
                elif method == "target_oof":
                    next_cols[f"{c}_target_enc"] = "numeric"
        elif op == "clean_text":
            for c in tcols:
                next_hist[c].append("clean_text")

        state_by_node[nk] = {
            "columns": next_cols,
            "dropped": next_dropped,
            "ops_history": next_hist,
            "min_bounds": next_mins,
            "has_split": has_split,
        }

    return ordered, issues


def compute_leakage_status(
    ordered: list[dict[str, Any]],
    issues: list[dict[str, Any]],
) -> str:
    """
    Classify overall DAG ML-safety state:
      - 'error_leakage': blocking cycle, schema error, sequence error, or fit_ref/resample leakage error
      - 'warning_pre_split': one or more stateful/resample nodes fit before any split
      - 'safe': split exists and all stateful/resample nodes sit safely post-split
      - 'stateless': no stateful fit nodes and no split exist yet
    """
    if any(i["severity"] == "error" for i in issues):
        return "error_leakage"
    if any(i["code"] in ("WARN_PRE_SPLIT_STATEFUL", "WARN_PRE_SPLIT_RESAMPLE") for i in issues):
        return "warning_pre_split"
    has_split = any(n.get("category") == "split" for n in ordered)
    if has_split:
        return "safe"
    return "stateless"
