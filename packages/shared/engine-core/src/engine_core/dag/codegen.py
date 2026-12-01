from __future__ import annotations

import json
from typing import Any

from engine_core.dag.validator import validate_pipeline_dag


def _resolve_cols(p: dict[str, Any]) -> list[str]:
    if isinstance(p.get("columns"), list) and p["columns"]:
        return [str(c) for c in p["columns"]]
    if p.get("column"):
        return [str(p["column"])]
    return []


def export_polars_script(dataset_name: str, nodes: list[dict[str, Any]]) -> str:
    ordered, _ = validate_pipeline_dag(nodes)
    lines = [
        '"""Auto-generated reproducible Polars pipeline script."""',
        "import polars as pl",
        "",
        f'lf = pl.scan_parquet("{dataset_name}.parquet")',
        "",
    ]
    for node in ordered:
        cat = node["category"]
        op = node["op_name"]
        p = node.get("params", {})
        cols = _resolve_cols(p)
        lines.append(f"# Step: {node['label']} ({op})")
        if cat == "source":
            continue
        if op == "filter_rows":
            col = p["column"]
            fop = p.get("operator", "is_not_null")
            val = p.get("value")
            if fop == "is_not_null":
                lines.append(f'lf = lf.filter(pl.col("{col}").is_not_null())')
            elif fop == "is_null":
                lines.append(f'lf = lf.filter(pl.col("{col}").is_null())')
            elif fop in ("gt", "gte", "lt", "lte"):
                sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[fop]
                lines.append(f'lf = lf.filter(pl.col("{col}") {sym} {float(val or 0)})')
            elif fop == "neq":
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.String) != {str(val or "")!r})')
            elif fop == "contains":
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.String).str.contains({str(val or "")!r}, literal=True))')
            else:
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.String) == {str(val or "")!r})')
        elif op == "drop_columns" and cols:
            lines.append(f"lf = lf.drop({cols!r})")
        elif op == "rename_column":
            lines.append(f'lf = lf.rename({{{p["from_column"]!r}: {p["to_column"]!r}}})')
        elif op == "duplicate_column":
            lines.append(f'lf = lf.with_columns(pl.col({p["column"]!r}).alias({p["output_column"]!r}))')
        elif op == "cast_type":
            t_map = {
                "float64": "pl.Float64",
                "int64": "pl.Int64",
                "string": "pl.String",
                "boolean": "pl.Boolean",
                "datetime": "pl.Datetime",
            }
            dt = t_map.get(str(p.get("target_type", "float64")), "pl.Float64")
            for c in cols:
                lines.append(f'lf = lf.with_columns(pl.col({c!r}).cast({dt}, strict=False))')
        elif op == "clean_text":
            mode = p.get("mode", "strip_lower")
            for c in cols:
                if mode == "strip":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).cast(pl.String).str.strip_chars().alias({c!r}))')
                elif mode == "strip_upper":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).cast(pl.String).str.strip_chars().str.to_uppercase().alias({c!r}))')
                else:
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).cast(pl.String).str.strip_chars().str.to_lowercase().alias({c!r}))')
        elif op == "replace_value":
            c = p["column"]
            lines.append(
                f'lf = lf.with_columns(pl.when(pl.col({c!r}).cast(pl.String) == {str(p.get("old_value", ""))!r})'
                f'.then(pl.lit({p.get("new_value")!r})).otherwise(pl.col({c!r})).alias({c!r}))'
            )
        elif op == "log_transform":
            for c in cols:
                out_col = p.get("output_column") if len(cols) == 1 and p.get("output_column") else c
                if p.get("method") == "sqrt":
                    lines.append(f'lf = lf.with_columns(pl.when(pl.col({c!r}) >= 0).then(pl.col({c!r}).cast(pl.Float64).sqrt()).otherwise(None).alias({out_col!r}))')
                else:
                    lines.append(f'lf = lf.with_columns(pl.when(pl.col({c!r}) >= 0).then((pl.col({c!r}).cast(pl.Float64) + 1.0).log()).otherwise(None).alias({out_col!r}))')
        elif op == "formula_column":
            if p.get("expression"):
                lines.append(f'lf = lf.with_columns(pl.sql_expr({p["expression"]!r}).alias({p["output_column"]!r}))')
            else:
                rhs = f'pl.col({p["right_column"]!r}).cast(pl.Float64)' if p.get("right_column") else repr(float(p.get("scalar", 1.0)))
                lines.append(
                    f'lf = lf.with_columns((pl.col({p["left_column"]!r}).cast(pl.Float64) {p.get("operator", "+")} {rhs}).alias({p["output_column"]!r}))'
                )
        elif op == "fill_missing":
            strat = p.get("strategy", "median")
            for c in cols:
                if p.get("add_indicator"):
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).is_null().cast(pl.Int8).alias({f"{c}_is_missing"!r}))')
                if strat == "constant":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).fill_null({p.get("fill_value", 0)!r}))')
                elif strat == "ffill":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).forward_fill())')
                elif strat == "bfill":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).backward_fill())')
                elif strat == "mean":
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).fill_null(pl.col({c!r}).mean()))')
                else:
                    lines.append(f'lf = lf.with_columns(pl.col({c!r}).fill_null(pl.col({c!r}).median()))')
        elif op == "scale_numeric":
            method = p.get("method", "robust")
            for c in cols:
                if method == "standard":
                    lines.append(f'lf = lf.with_columns(((pl.col({c!r}).cast(pl.Float64) - pl.col({c!r}).mean()) / pl.col({c!r}).std()).alias({c!r}))')
                elif method == "minmax":
                    lines.append(f'lf = lf.with_columns(((pl.col({c!r}).cast(pl.Float64) - pl.col({c!r}).min()) / (pl.col({c!r}).max() - pl.col({c!r}).min())).alias({c!r}))')
                else:
                    lines.append(f'lf = lf.with_columns(((pl.col({c!r}).cast(pl.Float64) - pl.col({c!r}).median()) / (pl.col({c!r}).quantile(0.75) - pl.col({c!r}).quantile(0.25))).alias({c!r}))')
        elif op == "deduplicate":
            lines.append(f'lf = lf.unique(subset={p.get("columns")!r})')
        elif op == "custom_code" and node.get("code_spec", {}).get("language") == "polars_python":
            lines.append(node["code_spec"]["source"])
            lines.append("lf = transform(lf)")
        elif cat == "split":
            lines.append(f"# Split configured: {json.dumps(p)}")
        else:
            lines.append(f"# Step `{op}` params={json.dumps(p)}")
        lines.append("")
    lines.append('lf.sink_parquet("output.parquet", compression="zstd")')
    return "\n".join(lines)


def export_duckdb_sql(dataset_name: str, nodes: list[dict[str, Any]]) -> str:
    ordered, _ = validate_pipeline_dag(nodes)
    ctes: list[str] = [f"step_0 AS (SELECT * FROM read_parquet('{dataset_name}.parquet'))"]
    prev = "step_0"
    for idx, node in enumerate(ordered, start=1):
        if node["category"] == "source":
            continue
        op = node["op_name"]
        p = node.get("params", {})
        cols = _resolve_cols(p)
        curr = f"step_{idx}"
        if op == "filter_rows":
            col = p["column"]
            fop = p.get("operator", "is_not_null")
            val = p.get("value")
            if fop == "is_not_null":
                ctes.append(f'{curr} AS (SELECT * FROM {prev} WHERE "{col}" IS NOT NULL)')
            elif fop == "is_null":
                ctes.append(f'{curr} AS (SELECT * FROM {prev} WHERE "{col}" IS NULL)')
            elif fop in ("gt", "gte", "lt", "lte"):
                sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[fop]
                ctes.append(f'{curr} AS (SELECT * FROM {prev} WHERE CAST("{col}" AS DOUBLE) {sym} {float(val or 0)})')
            else:
                ctes.append(f'{curr} AS (SELECT * FROM {prev} WHERE CAST("{col}" AS VARCHAR) = {repr(str(val or ""))})')
        elif op == "drop_columns" and cols:
            excl = ", ".join(f'"{c}"' for c in cols)
            ctes.append(f"{curr} AS (SELECT * EXCLUDE ({excl}) FROM {prev})")
        elif op == "formula_column" and p.get("expression"):
            ctes.append(f'{curr} AS (SELECT *, ({p["expression"]}) AS "{p["output_column"]}" FROM {prev})')
        elif op == "deduplicate":
            ctes.append(f"{curr} AS (SELECT DISTINCT * FROM {prev})")
        elif op == "custom_code" and node.get("code_spec", {}).get("language") == "duckdb_sql":
            sql_src = node["code_spec"]["source"].strip().rstrip(";").replace("input_table", prev)
            ctes.append(f"{curr} AS ({sql_src})")
        else:
            ctes.append(f"{curr} AS (SELECT * FROM {prev} /* {op}: {json.dumps(p)} */)")
        prev = curr
    return "WITH\n  " + ",\n  ".join(ctes) + f"\nSELECT * FROM {prev};\n"


def export_sklearn_pipeline(
    dataset_name: str,
    nodes: list[dict[str, Any]],
    column_roles: dict[str, str] | None = None,
) -> str:
    """Generate a 100% runnable Scikit-learn Pipeline script respecting splits and semantic roles."""
    ordered, _ = validate_pipeline_dag(nodes, column_roles=column_roles)
    transformers: list[str] = []
    pre_lines: list[str] = []
    has_split = False
    split_params: dict[str, Any] = {}

    target_cols = [c for c, r in (column_roles or {}).items() if r == "target"]
    drop_role_cols = [c for c, r in (column_roles or {}).items() if r in ("id", "ignore")]

    for node in ordered:
        op = node["op_name"]
        p = node.get("params", {})
        cols = _resolve_cols(p)
        if node["category"] == "split":
            has_split = True
            split_params = p
        elif op == "drop_columns" and cols:
            pre_lines.append(f"df = df.drop(columns=[c for c in {cols!r} if c in df.columns])")
        elif op == "rename_column":
            pre_lines.append(f'df = df.rename(columns={{{p["from_column"]!r}: {p["to_column"]!r}}})')
        elif op == "filter_rows":
            col = p["column"]
            fop = p.get("operator", "is_not_null")
            if fop == "is_not_null":
                pre_lines.append(f"df = df[df[{col!r}].notna()]")
            elif fop == "is_null":
                pre_lines.append(f"df = df[df[{col!r}].isna()]")
        elif op == "log_transform" and cols:
            pre_lines.append(
                f'    ("{node["node_key"]}", FunctionTransformer(lambda X: np.log1p(np.clip(X, 0, None))), {cols!r})'
            )
            transformers.append(pre_lines.pop())
        elif op == "fill_missing" and cols:
            strat = p.get("strategy", "median")
            sk_strat = "most_frequent" if strat == "mode" else ("constant" if strat == "constant" else strat)
            if sk_strat in ("mean", "median", "most_frequent", "constant"):
                add_ind = bool(p.get("add_indicator", False))
                extra = f", fill_value={p.get('fill_value', 0)!r}" if sk_strat == "constant" else ""
                transformers.append(
                    f'    ("{node["node_key"]}", SimpleImputer(strategy="{sk_strat}", add_indicator={add_ind}{extra}), {cols!r})'
                )
        elif op == "scale_numeric" and cols:
            method = p.get("method", "robust")
            cls = {
                "standard": "StandardScaler()",
                "minmax": "MinMaxScaler()",
                "robust": "RobustScaler()",
            }.get(method, "RobustScaler()")
            transformers.append(f'    ("{node["node_key"]}", {cls}, {cols!r})')
        elif op == "encode_categorical" and cols:
            method = p.get("method", "onehot")
            if method == "onehot":
                transformers.append(
                    f'    ("{node["node_key"]}", OneHotEncoder(handle_unknown="ignore", max_categories={int(p.get("max_categories", 8))}), {cols!r})'
                )
            elif method == "label":
                transformers.append(
                    f'    ("{node["node_key"]}", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1), {cols!r})'
                )

    if not transformers:
        transformers.append('    ("passthrough", "passthrough", [])')

    chosen_target = split_params.get("target_column") or (target_cols[0] if target_cols else None)

    lines = [
        '"""Auto-generated reproducible Scikit-learn preprocessing Pipeline."""',
        "import numpy as np",
        "import pandas as pd",
        "from sklearn.compose import ColumnTransformer",
        "from sklearn.impute import SimpleImputer",
        "from sklearn.model_selection import train_test_split",
        "from sklearn.pipeline import Pipeline",
        "from sklearn.preprocessing import FunctionTransformer, MinMaxScaler, OneHotEncoder, OrdinalEncoder, RobustScaler, StandardScaler",
        "",
        f'df = pd.read_parquet("{dataset_name}.parquet")',
        *pre_lines,
    ]

    if drop_role_cols:
        lines.append(f"# Exclude ID / Ignore columns")
        lines.append(f"df = df.drop(columns=[c for c in {drop_role_cols!r} if c in df.columns])")

    if chosen_target:
        lines.append(f"target_col = {chosen_target!r}")
        lines.append("X = df.drop(columns=[target_col])")
        lines.append("y = df[target_col]")
    else:
        lines.append("X = df.copy()")
        lines.append("y = None")

    if has_split:
        ratios = split_params.get("ratios", {"train": 0.8, "val": 0.1, "test": 0.1})
        test_size = round(max(0.05, min(0.5, 1.0 - float(ratios.get("train", 0.8)))), 2)
        seed = int(split_params.get("random_seed", 42))
        strat_arg = ", stratify=y" if (split_params.get("strategy") == "stratified" and chosen_target) else ""
        if chosen_target:
            lines.append(
                f"X_train, X_test, y_train, y_test = train_test_split(X, y, test_size={test_size}, random_state={seed}{strat_arg})"
            )
        else:
            lines.append(
                f"X_train, X_test = train_test_split(X, test_size={test_size}, random_state={seed})"
            )
            lines.append("y_train, y_test = None, None")
    else:
        lines.append("# No Split node in DAG — using default 80/20 split so pipeline runs safely:")
        if chosen_target:
            lines.append("X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)")
        else:
            lines.append("X_train, X_test = train_test_split(X, test_size=0.2, random_state=42)")
            lines.append("y_train, y_test = None, None")

    lines.extend(
        [
            "",
            "preprocessor = ColumnTransformer(",
            "    transformers=[",
            ",\n".join(transformers),
            "    ],",
            '    remainder="passthrough",',
            ")",
            "",
            'pipeline = Pipeline([("preprocess", preprocessor)])',
            "",
            "X_train_processed = pipeline.fit_transform(X_train, y_train)",
            "X_test_processed = pipeline.transform(X_test)",
        ]
    )
    return "\n".join(lines)
