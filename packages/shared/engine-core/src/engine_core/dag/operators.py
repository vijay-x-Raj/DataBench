from __future__ import annotations

import ast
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


def execute_duckdb_sql_escape(
    input_parquet: Path,
    output_parquet: Path,
    sql_source: str,
) -> None:
    """Execute user SQL against virtual table `input_table` into compressed Parquet."""
    cleaned = sql_source.strip().rstrip(";")
    upper = cleaned.upper()
    if not (upper.startswith("SELECT") or upper.startswith("WITH")):
        raise ValueError("DuckDB SQL code node must start with SELECT or WITH.")

    escaped_out = str(output_parquet).replace("'", "''")
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            "CREATE OR REPLACE VIEW input_table AS SELECT * FROM read_parquet(?)",
            [str(input_parquet)],
        )
        con.execute(
            f"COPY ({cleaned}) TO '{escaped_out}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        con.close()


def execute_split_node(
    input_parquet: Path,
    out_paths: dict[str, Path],
    params: dict[str, Any],
) -> dict[str, int]:
    """Deterministically split dataset into train / val / test Parquet artifacts."""
    strategy = str(params.get("strategy", "random"))
    ratios = params.get("ratios") or {"train": 0.8, "val": 0.1, "test": 0.1}
    train_r = float(ratios.get("train", 0.8))
    val_r = float(ratios.get("val", 0.1))
    seed = int(params.get("random_seed", 42))
    target_col = params.get("target_column")
    time_col = params.get("time_column")

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE __split_raw AS SELECT *, ROW_NUMBER() OVER () AS __rid FROM read_parquet(?)",
            [str(input_parquet)],
        )
        if strategy == "time_based" and time_col:
            q_time = quote_ident(str(time_col))
            base_query = f"""
                SELECT *,
                    ROW_NUMBER() OVER (ORDER BY {q_time} ASC NULLS LAST) - 1 AS __rn,
                    COUNT(*) OVER () AS __cnt
                FROM __split_raw
            """
        elif strategy == "stratified" and target_col:
            q_tgt = quote_ident(str(target_col))
            base_query = f"""
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY {q_tgt}
                        ORDER BY hash(__rid, {seed})
                    ) - 1 AS __rn,
                    COUNT(*) OVER (PARTITION BY {q_tgt}) AS __cnt
                FROM __split_raw
            """
        else:
            base_query = f"""
                SELECT *,
                    ROW_NUMBER() OVER (ORDER BY hash(__rid, {seed})) - 1 AS __rn,
                    COUNT(*) OVER () AS __cnt
                FROM __split_raw
            """

        con.execute(f"CREATE OR REPLACE TEMP TABLE __split_src AS {base_query}")
        cols_desc = con.execute("DESCRIBE __split_src").fetchall()
        user_cols = [quote_ident(str(r[0])) for r in cols_desc if str(r[0]) not in ("__rid", "__rn", "__cnt")]
        col_list = ", ".join(user_cols)

        predicates = {
            "train": f"(__rn * 1.0 / GREATEST(__cnt, 1)) < {train_r}",
            "val": f"(__rn * 1.0 / GREATEST(__cnt, 1)) >= {train_r} AND (__rn * 1.0 / GREATEST(__cnt, 1)) < {train_r + val_r}",
            "test": f"(__rn * 1.0 / GREATEST(__cnt, 1)) >= {train_r + val_r}",
        }
        counts: dict[str, int] = {}
        for branch, pred in predicates.items():
            out_p = out_paths[branch]
            escaped = str(out_p).replace("'", "''")
            con.execute(
                f"COPY (SELECT {col_list} FROM __split_src WHERE {pred}) "
                f"TO '{escaped}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            cnt_row = con.execute(f"SELECT COUNT(*) FROM __split_src WHERE {pred}").fetchone()
            counts[branch] = int(cnt_row[0]) if cnt_row else 0
        return counts
    finally:
        con.close()


def fit_stateful_operator(
    train_parquet: Path,
    op_name: str,
    params: dict[str, Any],
) -> dict[str, Any]:
    """Fit stateful parameters strictly on train_parquet across one or more columns."""
    con = duckdb.connect(database=":memory:")
    pq = str(train_parquet)
    cols = resolve_param_columns(params)
    try:
        if op_name == "fill_missing":
            strategy = str(params.get("strategy", "median"))
            fill_map: dict[str, Any] = {}
            for col in cols:
                qcol = quote_ident(col)
                if strategy == "constant":
                    fill_map[col] = params.get("fill_value", 0)
                elif strategy == "mean":
                    row = con.execute(f"SELECT AVG(CAST({qcol} AS DOUBLE)) FROM read_parquet(?)", [pq]).fetchone()
                    fill_map[col] = float(row[0]) if row and row[0] is not None else 0.0
                elif strategy == "median":
                    row = con.execute(f"SELECT APPROX_QUANTILE(CAST({qcol} AS DOUBLE), 0.5) FROM read_parquet(?)", [pq]).fetchone()
                    fill_map[col] = float(row[0]) if row and row[0] is not None else 0.0
                elif strategy == "mode":
                    row = con.execute(
                        f"SELECT {qcol}, COUNT(*) AS c FROM read_parquet(?) WHERE {qcol} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 1",
                        [pq],
                    ).fetchone()
                    fill_map[col] = row[0] if row else None
                else:
                    fill_map[col] = None
            return {"fill_values": fill_map}

        if op_name == "clip_outliers":
            method = str(params.get("method", "iqr"))
            factor = float(params.get("factor", 1.5 if method == "iqr" else 3.0))
            bounds: dict[str, dict[str, float]] = {}
            for col in cols:
                qcol = quote_ident(col)
                if method == "zscore":
                    row = con.execute(
                        f"SELECT AVG(CAST({qcol} AS DOUBLE)), STDDEV_SAMP(CAST({qcol} AS DOUBLE)) FROM read_parquet(?)",
                        [pq],
                    ).fetchone()
                    mean_v = float(row[0] or 0.0) if row else 0.0
                    std_v = float(row[1] or 0.0) if row else 0.0
                    bounds[col] = {"lower": mean_v - factor * std_v, "upper": mean_v + factor * std_v}
                else:
                    row = con.execute(
                        f"SELECT APPROX_QUANTILE(CAST({qcol} AS DOUBLE), [0.25, 0.75]) FROM read_parquet(?)",
                        [pq],
                    ).fetchone()
                    qs = row[0] if row and row[0] else [0.0, 0.0]
                    q1, q3 = float(qs[0]), float(qs[1])
                    iqr = q3 - q1
                    bounds[col] = {"lower": q1 - factor * iqr, "upper": q3 + factor * iqr}
            return {"bounds": bounds}

        if op_name == "scale_numeric":
            method = str(params.get("method", "robust"))
            stats: dict[str, dict[str, float]] = {}
            for col in cols:
                qcol = quote_ident(col)
                if method == "standard":
                    row = con.execute(
                        f"SELECT AVG(CAST({qcol} AS DOUBLE)), STDDEV_SAMP(CAST({qcol} AS DOUBLE)) FROM read_parquet(?)",
                        [pq],
                    ).fetchone()
                    mean_v = float(row[0] or 0.0) if row else 0.0
                    std_v = float(row[1] or 1.0) if row and row[1] else 1.0
                    stats[col] = {"center": mean_v, "scale": std_v if std_v != 0 else 1.0}
                elif method == "minmax":
                    row = con.execute(
                        f"SELECT MIN(CAST({qcol} AS DOUBLE)), MAX(CAST({qcol} AS DOUBLE)) FROM read_parquet(?)",
                        [pq],
                    ).fetchone()
                    min_v = float(row[0] or 0.0) if row else 0.0
                    max_v = float(row[1] or 1.0) if row else 1.0
                    span = max_v - min_v
                    stats[col] = {"center": min_v, "scale": span if span != 0 else 1.0}
                else:
                    row = con.execute(
                        f"SELECT APPROX_QUANTILE(CAST({qcol} AS DOUBLE), [0.25, 0.50, 0.75]) FROM read_parquet(?)",
                        [pq],
                    ).fetchone()
                    qs = row[0] if row and row[0] else [0.0, 0.0, 1.0]
                    q1, med, q3 = float(qs[0]), float(qs[1]), float(qs[2])
                    iqr = q3 - q1
                    stats[col] = {"center": med, "scale": iqr if iqr != 0 else 1.0}
            return {"method": method, "columns": stats}

        if op_name == "encode_categorical":
            method = str(params.get("method", "onehot"))
            enc_map: dict[str, Any] = {}
            for col in cols:
                qcol = quote_ident(col)
                if method == "onehot":
                    top_k = int(params.get("max_categories", 8))
                    rows = con.execute(
                        f"SELECT CAST({qcol} AS VARCHAR), COUNT(*) FROM read_parquet(?) WHERE {qcol} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT ?",
                        [pq, top_k],
                    ).fetchall()
                    enc_map[col] = {"categories": [str(r[0]) for r in rows]}
                elif method == "frequency":
                    rows = con.execute(
                        f"SELECT CAST({qcol} AS VARCHAR), COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () FROM read_parquet(?) WHERE {qcol} IS NOT NULL GROUP BY 1",
                        [pq],
                    ).fetchall()
                    enc_map[col] = {"freq_map": {str(r[0]): float(r[1]) for r in rows}}
                elif method == "label":
                    rows = con.execute(
                        f"SELECT DISTINCT CAST({qcol} AS VARCHAR) FROM read_parquet(?) WHERE {qcol} IS NOT NULL ORDER BY 1 LIMIT 5000",
                        [pq],
                    ).fetchall()
                    enc_map[col] = {"label_map": {str(r[0]): idx for idx, r in enumerate(rows)}}
                elif method == "target_oof":
                    target_col = str(params["target_column"])
                    qtgt = quote_ident(target_col)
                    smoothing = float(params.get("smoothing", 10.0))
                    prior_row = con.execute(
                        f"SELECT AVG(CAST({qtgt} AS DOUBLE)) FROM read_parquet(?) WHERE {qtgt} IS NOT NULL",
                        [pq],
                    ).fetchone()
                    global_mean = float(prior_row[0] or 0.0) if prior_row else 0.0
                    rows = con.execute(
                        f"""
                        SELECT CAST({qcol} AS VARCHAR) AS cat,
                               COUNT(*) AS n,
                               AVG(CAST({qtgt} AS DOUBLE)) AS cat_mean
                        FROM read_parquet(?)
                        WHERE {qcol} IS NOT NULL AND {qtgt} IS NOT NULL
                        GROUP BY 1
                        """,
                        [pq],
                    ).fetchall()
                    target_map = {
                        str(r[0]): round((int(r[1]) * float(r[2]) + smoothing * global_mean) / (int(r[1]) + smoothing), 6)
                        for r in rows
                    }
                    enc_map[col] = {"global_mean": global_mean, "smoothing": smoothing, "target_map": target_map}
            return {"method": method, "columns": enc_map}

        raise ValueError(f"Unknown stateful operator: {op_name}")
    finally:
        con.close()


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
                    pl.col(col).cast(pl.String).replace_strict(fmap, default=0.0).alias(f"{col}_freq")
                )
            elif method == "label":
                lmap: dict[str, int] = st.get("label_map", {})
                curr_lf = curr_lf.with_columns(
                    pl.col(col).cast(pl.String).replace_strict(lmap, default=-1).alias(f"{col}_label")
                )
            elif method == "target_oof":
                target_col = str(params["target_column"])
                global_mean = float(st.get("global_mean", 0.0))
                smoothing = float(st.get("smoothing", 10.0))
                tmap: dict[str, float] = st.get("target_map", {})
                if is_train_fit_pass:
                    folds = 5
                    lf_f = curr_lf.with_row_index("__oof_idx").with_columns(
                        (pl.col("__oof_idx") % folds).alias("__fold")
                    )
                    fold_stats = lf_f.group_by([col, "__fold"]).agg(
                        [pl.len().alias("__fn"), pl.col(target_col).cast(pl.Float64).sum().alias("__fs")]
                    )
                    tot_stats = lf_f.group_by(col).agg(
                        [pl.len().alias("__tn"), pl.col(target_col).cast(pl.Float64).sum().alias("__ts")]
                    )
                    curr_lf = (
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
                else:
                    curr_lf = curr_lf.with_columns(
                        pl.col(col).cast(pl.String).replace_strict(tmap, default=global_mean).alias(f"{col}_target_enc")
                    )
        return curr_lf

    raise ValueError(f"Unknown stateful operator: {op_name}")


def execute_resample_train(
    train_parquet: Path,
    output_parquet: Path,
    params: dict[str, Any],
) -> None:
    """Balance classes on the training split via random oversampling or undersampling."""
    target_col = str(params["target_column"])
    method = str(params.get("method", "oversample"))
    seed = int(params.get("random_seed", 42))

    df = pl.read_parquet(train_parquet)
    counts = df.group_by(target_col).len()
    if counts.height < 2:
        df.write_parquet(output_parquet, compression="zstd")
        return

    target_n = int(counts["len"].max()) if method == "oversample" else int(counts["len"].min())
    parts: list[pl.DataFrame] = []
    for row in counts.iter_rows(named=True):
        cls_val = row[target_col]
        sub = (
            df.filter(pl.col(target_col) == cls_val)
            if cls_val is not None
            else df.filter(pl.col(target_col).is_null())
        )
        if sub.height == target_n:
            parts.append(sub)
        elif sub.height < target_n and method == "oversample":
            parts.append(sub.sample(n=target_n, with_replacement=True, seed=seed))
        elif sub.height > target_n and method == "undersample":
            parts.append(sub.sample(n=target_n, with_replacement=False, seed=seed))
        else:
            parts.append(sub)
    pl.concat(parts).write_parquet(output_parquet, compression="zstd")
