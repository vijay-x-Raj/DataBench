from __future__ import annotations

import ast
import datetime as _dt
import math
import re
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from engine_core.profiling.sketches import quote_ident

FORBIDDEN_AST_NAMES = {
    "__import__",
    "eval",
    "exec",
    "compile",
    "open",
    "input",
    "getattr",
    "setattr",
    "delattr",
    "globals",
    "locals",
    "vars",
    "breakpoint",
}
ALLOWED_IMPORTS = {"polars", "math", "re", "datetime"}

FORBIDDEN_SQL_EXPR_PATTERN = re.compile(
    r"(;|--|/\*|\*/|\b(SELECT|INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|ATTACH|DETACH|COPY|PRAGMA|CALL|EXPORT|IMPORT|INSTALL|LOAD|READ_CSV|READ_PARQUET|READ_JSON)\b)",
    re.IGNORECASE,
)


def collect_lazy(lf: pl.LazyFrame) -> pl.DataFrame:
    """Materialize a Polars LazyFrame using the streaming engine with safe fallback."""
    try:
        return lf.collect(engine="streaming")
    except Exception:
        return lf.collect()


def slugify_sentinel_token(token: str) -> str:
    """Map a sentinel string token to a collision-free identifier suffix."""
    s = str(token).strip().lower()
    if s == "":
        return "empty"
    if s == "-":
        return "dash"
    if s == "--":
        return "double_dash"
    if s == "?":
        return "question"
    if s.startswith("-") and s[1:].replace(".", "", 1).isdigit():
        return "neg_" + re.sub(r"[^a-z0-9]+", "_", s[1:]).strip("_")
    slug = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    return slug or "sentinel"


def _parse_numeric_sentinel_token(token: str, *, trim_whitespace: bool = True) -> float | None:
    s = str(token).strip() if trim_whitespace else str(token)
    if s == "":
        return None
    try:
        v = float(s)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def resolve_param_columns(params: dict[str, Any]) -> list[str]:
    """Deterministically resolve multi-column `columns[]` or legacy single `column`."""
    if isinstance(params.get("columns"), list) and params["columns"]:
        return [str(c) for c in params["columns"]]
    if params.get("column"):
        return [str(params["column"])]
    return []


def validate_safe_sql_expression(expr: str) -> str:
    cleaned = expr.strip()
    if not cleaned:
        raise ValueError("Formula expression cannot be empty.")
    if len(cleaned) > 1000:
        raise ValueError("Formula expression exceeds 1000 characters.")
    match = FORBIDDEN_SQL_EXPR_PATTERN.search(cleaned)
    if match:
        raise ValueError(
            f"Disallowed SQL keyword or token '{match.group(0)}' inside formula expression."
        )
    return cleaned


def _validate_python_ast(source: str) -> None:
    tree = ast.parse(source, mode="exec")
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_pkg = alias.name.split(".")[0]
                if root_pkg not in ALLOWED_IMPORTS:
                    raise ValueError(f"Forbidden import '{alias.name}' in code escape hatch.")
        elif isinstance(node, ast.ImportFrom):
            root_pkg = (node.module or "").split(".")[0]
            if root_pkg not in ALLOWED_IMPORTS:
                raise ValueError(f"Forbidden import from '{node.module}' in code escape hatch.")
        elif isinstance(node, ast.Name) and node.id in FORBIDDEN_AST_NAMES:
            raise ValueError(f"Forbidden builtin '{node.id}' in code escape hatch.")
        elif isinstance(node, ast.Attribute) and node.attr.startswith("__"):
            raise ValueError(f"Dunder attribute access '{node.attr}' is blocked.")


def apply_stateless_polars(
    lf: pl.LazyFrame,
    op_name: str,
    params: dict[str, Any],
    code_spec: dict[str, Any] | None = None,
) -> pl.LazyFrame:
    """Apply pure row-independent or schema Polars LazyFrame transformation."""
    if op_name == "filter_rows":
        col = str(params["column"])
        op = str(params.get("operator", "is_not_null"))
        val = params.get("value")
        c = pl.col(col)
        if op == "is_not_null":
            return lf.filter(c.is_not_null())
        if op == "is_null":
            return lf.filter(c.is_null())
        if op == "eq":
            return lf.filter(c.cast(pl.String) == str(val))
        if op == "neq":
            return lf.filter((c.cast(pl.String) != str(val)) | c.is_null())
        if op == "gt":
            return lf.filter(c.cast(pl.Float64) > float(val))  # type: ignore[arg-type]
        if op == "gte":
            return lf.filter(c.cast(pl.Float64) >= float(val))  # type: ignore[arg-type]
        if op == "lt":
            return lf.filter(c.cast(pl.Float64) < float(val))  # type: ignore[arg-type]
        if op == "lte":
            return lf.filter(c.cast(pl.Float64) <= float(val))  # type: ignore[arg-type]
        if op == "contains":
            return lf.filter(c.cast(pl.String).str.contains(str(val or ""), literal=True))
        if op == "in" and isinstance(val, list):
            return lf.filter(c.cast(pl.String).is_in([str(v) for v in val]))
        if op in ("between", "range") and isinstance(val, list) and len(val) == 2:
            lo, hi = float(val[0]), float(val[1])
            return lf.filter((c.cast(pl.Float64) >= lo) & (c.cast(pl.Float64) <= hi))
        raise ValueError(f"Unsupported filter operator: {op}")

    if op_name == "drop_columns":
        cols = resolve_param_columns(params)
        existing = set(lf.collect_schema().names())
        to_drop = [c for c in cols if c in existing]
        return lf.drop(to_drop) if to_drop else lf

    if op_name == "rename_column":
        old_name = str(params["from_column"])
        new_name = str(params["to_column"]).strip()
        if not new_name:
            raise ValueError("New column name cannot be empty.")
        return lf.rename({old_name: new_name})

    if op_name == "rename_columns":
        raw_map = params.get("mapping") or {}
        existing = set(lf.collect_schema().names())
        cleaned: dict[str, str] = {}
        for old_c, new_c in raw_map.items():
            old_s = str(old_c)
            new_s = str(new_c).strip()
            if not new_s:
                raise ValueError(f"Target column name for '{old_s}' cannot be empty.")
            if old_s in existing and old_s != new_s:
                cleaned[old_s] = new_s
        if not cleaned:
            return lf
        targets = list(cleaned.values())
        unrenamed = existing - set(cleaned.keys())
        if len(targets) != len(set(targets)) or any(t in unrenamed for t in targets):
            raise ValueError("Duplicate or colliding target column names in rename_columns.")
        return lf.rename(cleaned)

    if op_name == "reorder_columns":
        schema_names = lf.collect_schema().names()
        existing = set(schema_names)
        requested = [
            str(c)
            for c in dict.fromkeys(params.get("order") or [])
            if str(c) in existing and str(c) != "__split"
        ]
        seen = set(requested)
        tail = [c for c in schema_names if c not in seen and c != "__split"]
        if "__split" in existing:
            tail.append("__split")
        return lf.select(requested + tail)

    if op_name == "drop_rows":
        indices = sorted({int(i) for i in (params.get("row_indices") or []) if int(i) >= 0})
        if not indices:
            return lf
        return (
            lf.with_row_index("__wb_rid_tmp")
            .filter(~pl.col("__wb_rid_tmp").is_in(indices))
            .drop("__wb_rid_tmp")
        )

    if op_name == "patch_cells":
        patches = params.get("patches") or []
        if not patches:
            return lf
        schema = lf.collect_schema()
        grouped: dict[str, dict[int, Any]] = {}
        for patch in patches:
            col = str(patch.get("column", ""))
            if col not in schema or col == "__split":
                continue
            r_idx = int(patch["row_index"])
            if r_idx < 0:
                continue
            grouped.setdefault(col, {})[r_idx] = patch.get("value")
        if not grouped:
            return lf

        def _patch_literal(val: Any, dtype: pl.DataType, col_name: str) -> pl.Expr:
            if val is None:
                return pl.lit(None, dtype=dtype)
            if dtype.is_integer():
                if isinstance(val, bool):
                    raise ValueError(f"Cannot patch integer column '{col_name}' with boolean {val!r}.")
                try:
                    if isinstance(val, str):
                        num = float(val.strip())
                        if not math.isfinite(num) or not num.is_integer():
                            raise ValueError
                        parsed = int(num)
                    else:
                        parsed = int(val)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"Cannot patch integer column '{col_name}' with {val!r}.") from exc
                return pl.lit(parsed, dtype=dtype)
            if dtype.is_float() or dtype.is_decimal():
                if isinstance(val, bool):
                    raise ValueError(f"Cannot patch float column '{col_name}' with boolean {val!r}.")
                try:
                    num = float(val.strip() if isinstance(val, str) else val)
                    if not math.isfinite(num):
                        raise ValueError
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"Cannot patch numeric column '{col_name}' with {val!r}.") from exc
                return pl.lit(num, dtype=dtype)
            if dtype == pl.Boolean:
                if isinstance(val, bool):
                    return pl.lit(val, dtype=pl.Boolean)
                s = str(val).strip().lower()
                if s in ("true", "1", "yes"):
                    return pl.lit(True, dtype=pl.Boolean)
                if s in ("false", "0", "no"):
                    return pl.lit(False, dtype=pl.Boolean)
                raise ValueError(f"Cannot patch boolean column '{col_name}' with {val!r}.")
            if dtype == pl.Date:
                try:
                    d_val = _dt.date.fromisoformat(str(val).strip()[:10])
                except ValueError as exc:
                    raise ValueError(f"Cannot patch date column '{col_name}' with {val!r}.") from exc
                return pl.lit(d_val, dtype=pl.Date)
            if isinstance(dtype, pl.Datetime):
                try:
                    dt_val = _dt.datetime.fromisoformat(str(val).strip().replace("Z", "+00:00")).replace(tzinfo=None)
                except ValueError as exc:
                    raise ValueError(f"Cannot patch datetime column '{col_name}' with {val!r}.") from exc
                return pl.lit(dt_val, dtype=dtype)
            return pl.lit(str(val), dtype=dtype)

        lf_with_idx = lf.with_row_index("__wb_rid_tmp")
        exprs: list[pl.Expr] = []
        for col, row_map in grouped.items():
            dtype = schema[col]
            col_expr = pl.col(col)
            for rid, pval in row_map.items():
                lit_expr = _patch_literal(pval, dtype, col)
                col_expr = pl.when(pl.col("__wb_rid_tmp") == rid).then(lit_expr).otherwise(col_expr)
            exprs.append(col_expr.alias(col))
        return lf_with_idx.with_columns(exprs).drop("__wb_rid_tmp")

    if op_name == "duplicate_column":
        src_col = str(params["column"])
        out_col = str(params.get("output_column") or f"{src_col}_copy").strip()
        if not out_col:
            raise ValueError("Output column name cannot be empty.")
        return lf.with_columns(pl.col(src_col).alias(out_col))

    if op_name == "replace_value":
        col = str(params["column"])
        old_val = params.get("old_value")
        new_val = params.get("new_value")
        if old_val is None or str(old_val) == "":
            return lf.with_columns(pl.col(col).fill_null(pl.lit(new_val)).alias(col))
        return lf.with_columns(
            pl.when(pl.col(col).cast(pl.String) == str(old_val))
            .then(pl.lit(new_val))
            .otherwise(pl.col(col).cast(pl.String))
            .alias(col)
        )

    if op_name == "cast_type":
        cols = resolve_param_columns(params)
        target = str(params.get("target_type", "float64"))
        dtype_map: dict[str, pl.DataType] = {
            "float64": pl.Float64(),
            "int64": pl.Int64(),
            "string": pl.String(),
            "boolean": pl.Boolean(),
            "datetime": pl.Datetime(),
        }
        if target not in dtype_map:
            raise ValueError(f"Unsupported cast target: {target}")
        return lf.with_columns([pl.col(c).cast(dtype_map[target], strict=False) for c in cols])

    if op_name == "normalize_sentinels":
        cols = resolve_param_columns(params)
        raw_tokens = [str(t) for t in (params.get("tokens") or []) if t is not None]
        case_insensitive = bool(params.get("case_insensitive", True))
        trim_whitespace = bool(params.get("trim_whitespace", True))
        add_indicators = bool(params.get("add_indicators", False))
        cast_to = str(params.get("cast_to", "none") or "none").lower()
        if cast_to not in ("none", "float64", "int64", "datetime", "date"):
            raise ValueError(f"Unsupported cast target for normalize_sentinels: {cast_to}")

        schema = lf.collect_schema()
        existing_set = set(schema.names())
        target_cols = [c for c in cols if c in existing_set]

        if add_indicators and raw_tokens and target_cols:
            ind_exprs: list[pl.Expr] = []
            seen_ind: set[str] = set()
            for col in target_cols:
                dtype = schema.get(col)
                is_num_col = dtype is not None and dtype.is_numeric()
                for tok in raw_tokens:
                    ind_name = f"{col}_was_{slugify_sentinel_token(tok)}"
                    if ind_name in seen_ind:
                        continue
                    seen_ind.add(ind_name)
                    if is_num_col:
                        num_val = _parse_numeric_sentinel_token(tok, trim_whitespace=trim_whitespace)
                        if num_val is None:
                            ind_expr = pl.lit(False).cast(pl.Boolean).alias(ind_name)
                        else:
                            ind_expr = (
                                (pl.col(col).is_not_null() & (pl.col(col).cast(pl.Float64) == num_val))
                                .fill_null(False)
                                .cast(pl.Boolean)
                                .alias(ind_name)
                            )
                    else:
                        base_str = pl.col(col).cast(pl.String)
                        if trim_whitespace:
                            base_str = base_str.str.strip_chars()
                        cmp_expr = base_str.str.to_lowercase() if case_insensitive else base_str
                        target_lit = tok.strip() if trim_whitespace else tok
                        if case_insensitive:
                            target_lit = target_lit.lower()
                        ind_expr = (
                            (pl.col(col).is_not_null() & (cmp_expr == target_lit))
                            .fill_null(False)
                            .cast(pl.Boolean)
                            .alias(ind_name)
                        )
                    ind_exprs.append(ind_expr)
            if ind_exprs:
                lf = lf.with_columns(ind_exprs)

        clean_exprs: list[pl.Expr] = []
        for col in target_cols:
            dtype = schema.get(col)
            is_num_col = dtype is not None and dtype.is_numeric()
            if is_num_col:
                num_targets = [
                    v
                    for t in raw_tokens
                    if (v := _parse_numeric_sentinel_token(t, trim_whitespace=trim_whitespace)) is not None
                ]
                num_targets = list(dict.fromkeys(num_targets))
                if num_targets:
                    cleaned = (
                        pl.when(pl.col(col).is_not_null() & pl.col(col).cast(pl.Float64).is_in(num_targets))
                        .then(None)
                        .otherwise(pl.col(col))
                    )
                else:
                    cleaned = pl.col(col)
                if cast_to == "float64":
                    cleaned = cleaned.cast(pl.Float64(), strict=False)
                elif cast_to == "int64":
                    cleaned = cleaned.cast(pl.Int64(), strict=False)
                elif cast_to == "datetime":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().str.to_datetime(strict=False)
                elif cast_to == "date":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().str.to_date(strict=False)
            else:
                norm_targets: list[str] = []
                for tok in raw_tokens:
                    t_lit = tok.strip() if trim_whitespace else tok
                    if case_insensitive:
                        t_lit = t_lit.lower()
                    norm_targets.append(t_lit)
                norm_targets = list(dict.fromkeys(norm_targets))
                if norm_targets:
                    base_str = pl.col(col).cast(pl.String)
                    if trim_whitespace:
                        base_str = base_str.str.strip_chars()
                    cmp_expr = base_str.str.to_lowercase() if case_insensitive else base_str
                    cleaned = (
                        pl.when(pl.col(col).is_not_null() & cmp_expr.is_in(norm_targets))
                        .then(None)
                        .otherwise(pl.col(col))
                    )
                else:
                    cleaned = pl.col(col)

                if cast_to == "float64":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().cast(pl.Float64(), strict=False)
                elif cast_to == "int64":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().cast(pl.Int64(), strict=False)
                elif cast_to == "datetime":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().str.to_datetime(strict=False)
                elif cast_to == "date":
                    cleaned = cleaned.cast(pl.String).str.strip_chars().str.to_date(strict=False)
            clean_exprs.append(cleaned.alias(col))
        return lf.with_columns(clean_exprs) if clean_exprs else lf

    if op_name == "clean_text":
        cols = resolve_param_columns(params)
        mode = str(params.get("mode", "strip_lower"))
        exprs: list[pl.Expr] = []
        for col in cols:
            expr = pl.col(col).cast(pl.String)
            if mode == "strip":
                expr = expr.str.strip_chars()
            elif mode == "strip_lower":
                expr = expr.str.strip_chars().str.to_lowercase()
            elif mode == "strip_upper":
                expr = expr.str.strip_chars().str.to_uppercase()
            elif mode == "regex_replace":
                pattern = str(params.get("pattern", ""))
                repl = str(params.get("replacement", ""))
                expr = expr.str.replace_all(pattern, repl)
            exprs.append(expr.alias(col))
        return lf.with_columns(exprs) if exprs else lf

    if op_name == "deduplicate":
        subset = params.get("columns") or None
        keep = str(params.get("keep", "first"))
        return lf.unique(subset=subset, keep=keep, maintain_order=False)  # type: ignore[arg-type]

    if op_name == "log_transform":
        cols = resolve_param_columns(params)
        method = str(params.get("method", "log1p"))
        exprs = []
        for col in cols:
            out_col = str(params.get("output_column") or col) if len(cols) == 1 else col
            if method == "sqrt":
                expr = pl.when(pl.col(col) >= 0).then(pl.col(col).cast(pl.Float64).sqrt()).otherwise(None)
            else:
                expr = pl.when(pl.col(col) >= 0).then((pl.col(col).cast(pl.Float64) + 1.0).log()).otherwise(None)
            exprs.append(expr.alias(out_col))
        return lf.with_columns(exprs) if exprs else lf

    if op_name == "formula_column":
        out_col = str(params["output_column"]).strip()
        if not out_col:
            raise ValueError("Output column name is required.")

        if params.get("expression"):
            safe_expr = validate_safe_sql_expression(str(params["expression"]))
            return lf.with_columns(pl.sql_expr(safe_expr).alias(out_col))

        col_a = str(params["left_column"])
        op = str(params.get("operator", "+"))
        right_col = params.get("right_column")
        scalar = params.get("scalar")

        lhs = pl.col(col_a).cast(pl.Float64)
        rhs = (
            pl.col(str(right_col)).cast(pl.Float64)
            if right_col
            else pl.lit(float(scalar if scalar is not None else 1.0))
        )
        if op == "+":
            res = lhs + rhs
        elif op == "-":
            res = lhs - rhs
        elif op == "*":
            res = lhs * rhs
        elif op == "/":
            res = pl.when(rhs != 0).then(lhs / rhs).otherwise(None)
        else:
            raise ValueError(f"Unsupported formula operator: {op}")
        return lf.with_columns(res.alias(out_col))

    if op_name == "custom_code" and code_spec:
        lang = code_spec.get("language")
        src = str(code_spec.get("source", ""))
        if lang == "polars_python":
            _validate_python_ast(src)
            safe_globals: dict[str, Any] = {
                "__builtins__": {
                    "len": len,
                    "min": min,
                    "max": max,
                    "sum": sum,
                    "abs": abs,
                    "round": round,
                    "range": range,
                    "str": str,
                    "int": int,
                    "float": float,
                    "bool": bool,
                    "list": list,
                    "dict": dict,
                },
                "pl": pl,
                "math": math,
                "re": re,
            }
            local_ns: dict[str, Any] = {}
            exec(src, safe_globals, local_ns)  # noqa: S102
            fn = local_ns.get("transform")
            if not callable(fn):
                raise ValueError("Polars code node must define `def transform(lf: pl.LazyFrame) -> pl.LazyFrame:`.")
            result = fn(lf)
            if not isinstance(result, pl.LazyFrame):
                raise ValueError("`transform(lf)` must return a polars.LazyFrame.")
            return result

    raise ValueError(f"Unknown stateless operator: {op_name}")


def apply_duckdb_sql_lazy(lf: pl.LazyFrame, sql_source: str) -> pl.LazyFrame:
    """Execute user SQL against zero-copy registered `input_table` Arrow view and return a LazyFrame."""
    cleaned = sql_source.strip().rstrip(";")
    upper = cleaned.upper()
    if not (upper.startswith("SELECT") or upper.startswith("WITH")):
        raise ValueError("DuckDB SQL code node must start with SELECT or WITH.")

    upstream_arrow = collect_lazy(lf).to_arrow()
    con = duckdb.connect(database=":memory:")
    try:
        con.register("input_table", upstream_arrow)
        result_arrow = con.execute(cleaned).arrow()
        # Normalize to pa.Table before converting back to Polars LazyFrame
        if not hasattr(result_arrow, "num_rows"):
            result_arrow = result_arrow.read_all()
        return pl.from_arrow(result_arrow).lazy()
    finally:
        con.close()


def apply_virtual_split_polars(lf: pl.LazyFrame, params: dict[str, Any]) -> pl.LazyFrame:
    """Attach lightweight Int8 virtual column `__split` (0=train, 1=val, 2=test) without duplicating data."""
    existing = lf.collect_schema().names()
    base = lf.drop("__split") if "__split" in existing else lf

    strategy = str(params.get("strategy", "random"))
    ratios = params.get("ratios") or {"train": 0.8, "val": 0.1, "test": 0.1}
    train_r = float(ratios.get("train", 0.8))
    val_r = float(ratios.get("val", 0.1))
    val_end = min(1.0, round(train_r + val_r, 8))
    seed = int(params.get("random_seed", 42))
    target_col = params.get("target_column")
    time_col = params.get("time_column")

    if strategy == "time_based" and time_col and str(time_col) in existing:
        planned = (
            base.sort(str(time_col), nulls_last=True)
            .with_row_index("__split_rn")
            .with_columns(pl.len().alias("__split_cnt"))
            .with_columns(
                (
                    pl.col("__split_rn").cast(pl.Float64)
                    / pl.max_horizontal(pl.col("__split_cnt").cast(pl.Float64), pl.lit(1.0))
                ).alias("__split_frac")
            )
            .drop(["__split_rn", "__split_cnt"])
        )
    elif strategy == "stratified" and target_col and str(target_col) in existing:
        tcol = str(target_col)
        planned = (
            base.with_row_index("__split_rid")
            .with_columns(pl.col("__split_rid").hash(seed).alias("__split_h"))
            .with_columns(
                [
                    (pl.col("__split_h").rank("ordinal").over(tcol) - 1).alias("__split_rn"),
                    pl.len().over(tcol).alias("__split_cnt"),
                ]
            )
            .with_columns(
                (
                    pl.col("__split_rn").cast(pl.Float64)
                    / pl.max_horizontal(pl.col("__split_cnt").cast(pl.Float64), pl.lit(1.0))
                ).alias("__split_frac")
            )
            .drop(["__split_rid", "__split_h", "__split_rn", "__split_cnt"])
        )
    else:
        planned = (
            base.with_row_index("__split_rid")
            .with_columns(
                [
                    (pl.col("__split_rid").hash(seed).rank("ordinal") - 1).alias("__split_rn"),
                    pl.len().alias("__split_cnt"),
                ]
            )
            .with_columns(
                (
                    pl.col("__split_rn").cast(pl.Float64)
                    / pl.max_horizontal(pl.col("__split_cnt").cast(pl.Float64), pl.lit(1.0))
                ).alias("__split_frac")
            )
            .drop(["__split_rid", "__split_rn", "__split_cnt"])
        )

    return planned.with_columns(
        pl.when(pl.col("__split_frac") < train_r)
        .then(0)
        .when(pl.col("__split_frac") < val_end)
        .then(1)
        .otherwise(2)
        .cast(pl.Int8)
        .alias("__split")
    ).drop("__split_frac")


def fit_stateful_operator(
    train_source: Path | pl.LazyFrame,
    op_name: str,
    params: dict[str, Any],
) -> dict[str, Any]:
    """Fit stateful parameters strictly on train rows across multiple columns in vectorized passes."""
    train_lf = pl.scan_parquet(train_source) if isinstance(train_source, Path) else train_source
    cols = resolve_param_columns(params)
    if not cols:
        return {}

    if op_name == "fill_missing":
        strategy = str(params.get("strategy", "median"))
        fill_map: dict[str, Any] = {}
        if strategy == "constant":
            val = params.get("fill_value", 0)
            return {"fill_values": {c: val for c in cols}}
        if strategy in ("ffill", "bfill"):
            return {"fill_values": {c: None for c in cols}}
        if strategy in ("mean", "median"):
            exprs = [
                (pl.col(c).cast(pl.Float64).mean() if strategy == "mean" else pl.col(c).cast(pl.Float64).median()).alias(c)
                for c in cols
            ]
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                v = row_df[c][0]
                fill_map[c] = float(v) if v is not None and not math.isnan(float(v)) else 0.0
            return {"fill_values": fill_map}
        if strategy == "mode":
            for c in cols:
                mdf = collect_lazy(train_lf.select(pl.col(c).drop_nulls().mode().first().alias("m")))
                v = mdf["m"][0] if mdf.height > 0 else None
                fill_map[c] = v.item() if hasattr(v, "item") else v
            return {"fill_values": fill_map}
        return {"fill_values": {c: None for c in cols}}

    if op_name == "clip_outliers":
        method = str(params.get("method", "iqr"))
        factor = float(params.get("factor", 1.5 if method == "iqr" else 3.0))
        bounds: dict[str, dict[str, float]] = {}
        if method == "zscore":
            exprs: list[pl.Expr] = []
            for c in cols:
                fc = pl.col(c).cast(pl.Float64)
                exprs.extend([fc.mean().alias(f"{c}__m"), fc.std().alias(f"{c}__s")])
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                mv = float(row_df[f"{c}__m"][0] or 0.0)
                sv = float(row_df[f"{c}__s"][0] or 0.0)
                bounds[c] = {"lower": round(mv - factor * sv, 6), "upper": round(mv + factor * sv, 6)}
        else:
            exprs = []
            for c in cols:
                fc = pl.col(c).cast(pl.Float64)
                exprs.extend([fc.quantile(0.25).alias(f"{c}__q1"), fc.quantile(0.75).alias(f"{c}__q3")])
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                q1 = float(row_df[f"{c}__q1"][0] or 0.0)
                q3 = float(row_df[f"{c}__q3"][0] or 0.0)
                iqr = q3 - q1
                bounds[c] = {"lower": round(q1 - factor * iqr, 6), "upper": round(q3 + factor * iqr, 6)}
        return {"bounds": bounds}

    if op_name == "scale_numeric":
        method = str(params.get("method", "robust"))
        stats: dict[str, dict[str, float]] = {}
        if method == "standard":
            exprs = []
            for c in cols:
                fc = pl.col(c).cast(pl.Float64)
                exprs.extend([fc.mean().alias(f"{c}__m"), fc.std().alias(f"{c}__s")])
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                mv = float(row_df[f"{c}__m"][0] or 0.0)
                sv = float(row_df[f"{c}__s"][0] or 1.0)
                stats[c] = {"center": mv, "scale": sv if sv != 0 else 1.0}
        elif method == "minmax":
            exprs = []
            for c in cols:
                fc = pl.col(c).cast(pl.Float64)
                exprs.extend([fc.min().alias(f"{c}__min"), fc.max().alias(f"{c}__max")])
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                mn = float(row_df[f"{c}__min"][0] or 0.0)
                mx = float(row_df[f"{c}__max"][0] or 1.0)
                sp = mx - mn
                stats[c] = {"center": mn, "scale": sp if sp != 0 else 1.0}
        else:
            exprs = []
            for c in cols:
                fc = pl.col(c).cast(pl.Float64)
                exprs.extend(
                    [
                        fc.quantile(0.25).alias(f"{c}__q1"),
                        fc.quantile(0.50).alias(f"{c}__med"),
                        fc.quantile(0.75).alias(f"{c}__q3"),
                    ]
                )
            row_df = collect_lazy(train_lf.select(exprs))
            for c in cols:
                q1 = float(row_df[f"{c}__q1"][0] or 0.0)
                med = float(row_df[f"{c}__med"][0] or 0.0)
                q3 = float(row_df[f"{c}__q3"][0] or 1.0)
                iqr = q3 - q1
                stats[c] = {"center": med, "scale": iqr if iqr != 0 else 1.0}
        return {"method": method, "columns": stats}

    if op_name == "encode_categorical":
        method = str(params.get("method", "onehot"))
        enc_map: dict[str, Any] = {}
        for col in cols:
            if method == "onehot":
                top_k = int(params.get("max_categories", 8))
                df_cats = collect_lazy(
                    train_lf.filter(pl.col(col).is_not_null())
                    .group_by(pl.col(col).cast(pl.String).alias("k"))
                    .len()
                    .sort("len", descending=True)
                    .limit(top_k)
                )
                enc_map[col] = {"categories": [str(v) for v in df_cats["k"].to_list()]}
            elif method == "frequency":
                df_freq = collect_lazy(
                    train_lf.filter(pl.col(col).is_not_null())
                    .group_by(pl.col(col).cast(pl.String).alias("k"))
                    .len()
                )
                tot = max(1, int(df_freq["len"].sum())) if df_freq.height > 0 else 1
                enc_map[col] = {
                    "freq_map": {str(r["k"]): float(r["len"]) / tot for r in df_freq.iter_rows(named=True)}
                }
            elif method == "label":
                df_lbl = collect_lazy(
                    train_lf.filter(pl.col(col).is_not_null())
                    .select(pl.col(col).cast(pl.String).unique().sort())
                    .limit(5000)
                )
                enc_map[col] = {"label_map": {str(v): idx for idx, v in enumerate(df_lbl[col].to_list())}}
            elif method == "target_oof":
                target_col = str(params["target_column"])
                smoothing = float(params.get("smoothing", 10.0))
                prior_df = collect_lazy(
                    train_lf.filter(pl.col(target_col).is_not_null())
                    .select(pl.col(target_col).cast(pl.Float64).mean().alias("gm"))
                )
                gm_raw = prior_df["gm"][0]
                global_mean = float(gm_raw) if gm_raw is not None else 0.0
                grp_df = collect_lazy(
                    train_lf.filter(pl.col(col).is_not_null() & pl.col(target_col).is_not_null())
                    .group_by(pl.col(col).cast(pl.String).alias("cat"))
                    .agg(
                        [
                            pl.len().alias("n"),
                            pl.col(target_col).cast(pl.Float64).mean().alias("cat_mean"),
                        ]
                    )
                )
                target_map = {
                    str(r["cat"]): round(
                        (int(r["n"]) * float(r["cat_mean"]) + smoothing * global_mean) / (int(r["n"]) + smoothing),
                        6,
                    )
                    for r in grp_df.iter_rows(named=True)
                }
                enc_map[col] = {"global_mean": global_mean, "smoothing": smoothing, "target_map": target_map}
        return {"method": method, "columns": enc_map}

    raise ValueError(f"Unknown stateful operator: {op_name}")


def apply_stateful_transform_polars(
    lf: pl.LazyFrame,
    op_name: str,
    params: dict[str, Any],
    fitted_state: dict[str, Any],
    *,
    is_train_fit_pass: bool = False,
) -> pl.LazyFrame:
    """Apply frozen fitted_state deterministically across one or more columns."""
    cols = resolve_param_columns(params)

    if op_name == "fill_missing":
        strategy = str(params.get("strategy", "median"))
        add_ind = bool(params.get("add_indicator", False))
        fill_values: dict[str, Any] = fitted_state.get("fill_values", {})
        # Backward compat with old single-col fit_state
        if not fill_values and "fill_value" in fitted_state and cols:
            fill_values = {cols[0]: fitted_state["fill_value"]}

        exprs: list[pl.Expr] = []
        for col in cols:
            if add_ind:
                exprs.append(pl.col(col).is_null().cast(pl.Int8).alias(f"{col}_is_missing"))
            if strategy == "ffill":
                exprs.append(pl.col(col).forward_fill().alias(col))
            elif strategy == "bfill":
                exprs.append(pl.col(col).backward_fill().alias(col))
            else:
                fill_val = fill_values.get(col)
                if fill_val is not None:
                    exprs.append(pl.col(col).fill_null(pl.lit(fill_val)).alias(col))
        return lf.with_columns(exprs) if exprs else lf

    if op_name == "clip_outliers":
        bounds: dict[str, dict[str, float]] = fitted_state.get("bounds", {})
        if not bounds and "lower" in fitted_state and cols:
            bounds = {cols[0]: {"lower": float(fitted_state["lower"]), "upper": float(fitted_state["upper"])}}
        exprs = [
            pl.col(col).cast(pl.Float64).clip(float(b["lower"]), float(b["upper"])).alias(col)
            for col, b in bounds.items()
        ]
        return lf.with_columns(exprs) if exprs else lf

    if op_name == "scale_numeric":
        col_stats: dict[str, dict[str, float]] = fitted_state.get("columns", {})
        exprs = [
            ((pl.col(col).cast(pl.Float64) - st["center"]) / st["scale"]).alias(col)
            for col, st in col_stats.items()
        ]
        return lf.with_columns(exprs) if exprs else lf

    if op_name == "encode_categorical":
        method = str(fitted_state.get("method", "onehot"))
        enc_cols: dict[str, Any] = fitted_state.get("columns", {})
        # Backward compat
        if not enc_cols and cols:
            enc_cols = {cols[0]: fitted_state}

        curr_lf = lf
        for col, st in enc_cols.items():
            if method == "onehot":
                cats = st.get("categories", [])
                exprs = [
                    (pl.col(col).cast(pl.String) == cat)
                    .fill_null(False)
                    .cast(pl.Int8)
                    .alias(f"{col}__{re.sub(r'[^a-zA-Z0-9_]', '_', cat)}")
                    for cat in cats
                ]
                if exprs:
                    curr_lf = curr_lf.with_columns(exprs)
            elif method == "frequency":
                fmap: dict[str, float] = st.get("freq_map", {})
                curr_lf = curr_lf.with_columns(
                    pl.col(col).cast(pl.String).replace_strict(fmap, default=0.0, return_dtype=pl.Float64).alias(f"{col}_freq")
                )
            elif method == "label":
                lmap: dict[str, int] = st.get("label_map", {})
                curr_lf = curr_lf.with_columns(
                    pl.col(col).cast(pl.String).replace_strict(lmap, default=-1, return_dtype=pl.Int64).alias(f"{col}_label")
                )
            elif method == "target_oof":
                target_col = str(params["target_column"])
                global_mean = float(st.get("global_mean", 0.0))
                smoothing = float(st.get("smoothing", 10.0))
                tmap: dict[str, float] = st.get("target_map", {})
                has_split = "__split" in curr_lf.collect_schema().names()

                def _apply_oof(train_slice: pl.LazyFrame) -> pl.LazyFrame:
                    folds = 5
                    lf_f = train_slice.with_row_index("__oof_idx").with_columns(
                        (pl.col("__oof_idx") % folds).alias("__fold")
                    )
                    fold_stats = lf_f.group_by([col, "__fold"]).agg(
                        [pl.len().alias("__fn"), pl.col(target_col).cast(pl.Float64).sum().alias("__fs")]
                    )
                    tot_stats = lf_f.group_by(col).agg(
                        [pl.len().alias("__tn"), pl.col(target_col).cast(pl.Float64).sum().alias("__ts")]
                    )
                    return (
                        lf_f.join(tot_stats, on=col, how="left")
                        .join(fold_stats, on=[col, "__fold"], how="left")
                        .with_columns(
                            (
                                ((pl.col("__ts") - pl.col("__fs").fill_null(0.0)) + smoothing * global_mean)
                                / ((pl.col("__tn") - pl.col("__fn").fill_null(0)) + smoothing)
                            )
                            .fill_null(global_mean)
                            .alias(f"{col}_target_enc")
                        )
                        .drop(["__oof_idx", "__fold", "__fn", "__fs", "__tn", "__ts"])
                    )

                if has_split:
                    train_oof = _apply_oof(curr_lf.filter(pl.col("__split") == 0))
                    eval_frozen = curr_lf.filter(pl.col("__split") != 0).with_columns(
                        pl.col(col)
                        .cast(pl.String)
                        .replace_strict(tmap, default=global_mean, return_dtype=pl.Float64)
                        .alias(f"{col}_target_enc")
                    )
                    curr_lf = pl.concat([train_oof, eval_frozen])
                elif is_train_fit_pass:
                    curr_lf = _apply_oof(curr_lf)
                else:
                    curr_lf = curr_lf.with_columns(
                        pl.col(col)
                        .cast(pl.String)
                        .replace_strict(tmap, default=global_mean, return_dtype=pl.Float64)
                        .alias(f"{col}_target_enc")
                    )
        return curr_lf

    raise ValueError(f"Unknown stateful operator: {op_name}")


def apply_resample_polars(
    lf: pl.LazyFrame,
    params: dict[str, Any],
) -> pl.LazyFrame:
    """Balance classes strictly on train split (__split == 0) in memory with zero Parquet duplication."""
    target_col = str(params["target_column"])
    method = str(params.get("method", "oversample"))
    seed = int(params.get("random_seed", 42))

    df = collect_lazy(lf)
    has_split = "__split" in df.columns
    train_df = df.filter(pl.col("__split") == 0) if has_split else df
    eval_df = df.filter(pl.col("__split") != 0) if has_split else None

    counts = train_df.group_by(target_col).len()
    if counts.height < 2:
        return df.lazy()

    target_n = int(counts["len"].max()) if method == "oversample" else int(counts["len"].min())
    parts: list[pl.DataFrame] = []
    for row in counts.iter_rows(named=True):
        cls_val = row[target_col]
        sub = (
            train_df.filter(pl.col(target_col) == cls_val)
            if cls_val is not None
            else train_df.filter(pl.col(target_col).is_null())
        )
        if sub.height == target_n:
            parts.append(sub)
        elif sub.height < target_n and method == "oversample":
            parts.append(sub.sample(n=target_n, with_replacement=True, seed=seed))
        elif sub.height > target_n and method == "undersample":
            parts.append(sub.sample(n=target_n, with_replacement=False, seed=seed))
        else:
            parts.append(sub)
    resampled_train = pl.concat(parts)
    if eval_df is not None and eval_df.height > 0:
        return pl.concat([resampled_train, eval_df]).lazy()
    return resampled_train.lazy()
