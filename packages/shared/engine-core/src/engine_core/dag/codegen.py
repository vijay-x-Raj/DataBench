from __future__ import annotations

import json
import math
from typing import Any

from engine_core.dag.operators import slugify_sentinel_token
from engine_core.dag.validator import validate_pipeline_dag


def _resolve_cols(p: dict[str, Any]) -> list[str]:
    if isinstance(p.get("columns"), list) and p["columns"]:
        return [str(c) for c in p["columns"] if c]
    if p.get("column"):
        return [str(p["column"])]
    return []


def export_polars_script(dataset_name: str, nodes: list[dict[str, Any]]) -> str:
    """Generate a deterministic, leakage-free multi-column Polars preprocessing script."""
    ordered, _ = validate_pipeline_dag(nodes)
    lines = [
        '"""Auto-generated reproducible, leakage-safe Polars pipeline script."""',
        "import polars as pl",
        "",
        f'lf = pl.scan_parquet("{dataset_name}.parquet")',
        "",
    ]
    has_split = False

    for node in ordered:
        cat = node["category"]
        op = node["op_name"]
        p = node.get("params", {})
        cols = _resolve_cols(p)
        lines.append(f"# Step: {node['label']} ({op})")
        if cat == "source":
            continue

        if cat == "split":
            has_split = True
            ratios = p.get("ratios") or {"train": 0.8, "val": 0.1, "test": 0.1}
            train_r = float(ratios.get("train", 0.8))
            val_r = float(ratios.get("val", 0.1))
            val_end = min(1.0, round(train_r + val_r, 8))
            seed = int(p.get("random_seed", 42))
            strat = str(p.get("strategy", "random"))
            if strat == "time_based" and p.get("time_column"):
                tcol = str(p["time_column"])
                lines.extend(
                    [
                        f"lf = lf.sort({tcol!r}, nulls_last=True).with_row_index('__split_rn').with_columns(",
                        "    (pl.col('__split_rn').cast(pl.Float64) / pl.max_horizontal(pl.len().cast(pl.Float64), pl.lit(1.0))).alias('__split_frac')",
                        ").with_columns(",
                        f"    pl.when(pl.col('__split_frac') < {train_r}).then(0).when(pl.col('__split_frac') < {val_end}).then(1).otherwise(2).cast(pl.Int8).alias('__split')",
                        ").drop(['__split_rn', '__split_frac'])",
                    ]
                )
            elif strat == "stratified" and p.get("target_column"):
                tcol = str(p["target_column"])
                lines.extend(
                    [
                        f"lf = lf.with_row_index('__split_rid').with_columns(pl.col('__split_rid').hash({seed}).alias('__split_h')).with_columns([",
                        f"    (pl.col('__split_h').rank('ordinal').over({tcol!r}) - 1).alias('__split_rn'),",
                        f"    pl.len().over({tcol!r}).alias('__split_cnt'),",
                        "]).with_columns(",
                        f"    pl.when((pl.col('__split_rn').cast(pl.Float64) / pl.max_horizontal(pl.col('__split_cnt').cast(pl.Float64), pl.lit(1.0))) < {train_r}).then(0)",
                        f"    .when((pl.col('__split_rn').cast(pl.Float64) / pl.max_horizontal(pl.col('__split_cnt').cast(pl.Float64), pl.lit(1.0))) < {val_end}).then(1)",
                        "    .otherwise(2).cast(pl.Int8).alias('__split')",
                        ").drop(['__split_rid', '__split_h', '__split_rn', '__split_cnt'])",
                    ]
                )
            else:
                lines.extend(
                    [
                        f"lf = lf.with_row_index('__split_rid').with_columns((pl.col('__split_rid').hash({seed}).rank('ordinal') - 1).alias('__split_rn')).with_columns(",
                        f"    pl.when((pl.col('__split_rn').cast(pl.Float64) / pl.max_horizontal(pl.len().cast(pl.Float64), pl.lit(1.0))) < {train_r}).then(0)",
                        f"    .when((pl.col('__split_rn').cast(pl.Float64) / pl.max_horizontal(pl.len().cast(pl.Float64), pl.lit(1.0))) < {val_end}).then(1)",
                        "    .otherwise(2).cast(pl.Int8).alias('__split')",
                        ").drop(['__split_rid', '__split_rn'])",
                    ]
                )

        elif op == "filter_rows":
            col = p["column"]
            fop = p.get("operator", "is_not_null")
            val = p.get("value")
            if fop == "is_not_null":
                lines.append(f'lf = lf.filter(pl.col("{col}").is_not_null())')
            elif fop == "is_null":
                lines.append(f'lf = lf.filter(pl.col("{col}").is_null())')
            elif fop in ("gt", "gte", "lt", "lte"):
                sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[fop]
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.Float64) {sym} {float(val or 0)})')
            elif fop == "neq":
                lines.append(f'lf = lf.filter((pl.col("{col}").cast(pl.String) != {str(val or "")!r}) | pl.col("{col}").is_null())')
            elif fop == "contains":
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.String).str.contains({str(val or "")!r}, literal=True))')
            else:
                lines.append(f'lf = lf.filter(pl.col("{col}").cast(pl.String) == {str(val or "")!r})')

        elif op == "drop_columns" and cols:
            lines.append(f"lf = lf.drop({cols!r})")
        elif op == "rename_column":
            lines.append(f'lf = lf.rename({{{p["from_column"]!r}: {p["to_column"]!r}}})')
        elif op == "rename_columns":
            mapping = {str(k): str(v).strip() for k, v in (p.get("mapping") or {}).items() if str(v).strip() and str(k) != str(v).strip()}
            if mapping:
                lines.append(f"_ex_r = set(lf.collect_schema().names())")
                lines.append(f"_rmap = {{k: v for k, v in {mapping!r}.items() if k in _ex_r}}")
                lines.append("if _rmap: lf = lf.rename(_rmap)")
        elif op == "reorder_columns":
            order = [str(c) for c in (p.get("order") or [])]
            lines.append("_ex_o = lf.collect_schema().names()")
            lines.append(f"_ord = [c for c in {order!r} if c in _ex_o and c != '__split']")
            lines.append("lf = lf.select(_ord + [c for c in _ex_o if c not in _ord])")
        elif op == "drop_rows":
            indices = sorted({int(i) for i in (p.get("row_indices") or []) if int(i) >= 0})
            if indices:
                lines.append(
                    f"lf = lf.with_row_index('__wb_rid_tmp').filter(~pl.col('__wb_rid_tmp').is_in({indices!r})).drop('__wb_rid_tmp')"
                )
        elif op == "patch_cells":
            patches = p.get("patches") or []
            grouped: dict[str, dict[int, Any]] = {}
            for pt in patches:
                grouped.setdefault(str(pt["column"]), {})[int(pt["row_index"])] = pt.get("value")
            if grouped:
                lines.append("_psc = lf.collect_schema()")
                lines.append("lf = lf.with_row_index('__wb_rid_tmp')")
                lines.append("_p_exprs = []")
                for col_name, rmap in grouped.items():
                    lines.append(f"_pe = pl.col({col_name!r})")
                    lines.append(f"_pdt = _psc[{col_name!r}]")
                    for rid, pval in rmap.items():
                        lines.append(
                            f"_pe = pl.when(pl.col('__wb_rid_tmp') == {rid!r}).then(pl.lit({pval!r}).cast(_pdt, strict=False)).otherwise(_pe)"
                        )
                    lines.append(f"_p_exprs.append(_pe.alias({col_name!r}))")
                lines.append("lf = lf.with_columns(_p_exprs).drop('__wb_rid_tmp')")
        elif op == "duplicate_column":
            lines.append(f'lf = lf.with_columns(pl.col({p["column"]!r}).alias({p["output_column"]!r}))')
        elif op == "cast_type" and cols:
            t_map = {
                "float64": "pl.Float64",
                "int64": "pl.Int64",
                "string": "pl.String",
                "boolean": "pl.Boolean",
                "datetime": "pl.Datetime",
            }
            dt = t_map.get(str(p.get("target_type", "float64")), "pl.Float64")
            exprs = ", ".join(f"pl.col({c!r}).cast({dt}, strict=False)" for c in cols)
            lines.append(f"lf = lf.with_columns([{exprs}])")

        elif op == "clean_text" and cols:
            mode = p.get("mode", "strip_lower")
            exprs = []
            for c in cols:
                if mode == "strip":
                    exprs.append(f"pl.col({c!r}).cast(pl.String).str.strip_chars().alias({c!r})")
                elif mode == "strip_upper":
                    exprs.append(f"pl.col({c!r}).cast(pl.String).str.strip_chars().str.to_uppercase().alias({c!r})")
                else:
                    exprs.append(f"pl.col({c!r}).cast(pl.String).str.strip_chars().str.to_lowercase().alias({c!r})")
            lines.append(f"lf = lf.with_columns([{', '.join(exprs)}])")

        elif op == "replace_value":
            c = p["column"]
            lines.append(
                f'lf = lf.with_columns(pl.when(pl.col({c!r}).cast(pl.String) == {str(p.get("old_value", ""))!r})'
                f'.then(pl.lit({p.get("new_value")!r})).otherwise(pl.col({c!r}).cast(pl.String)).alias({c!r}))'
            )

        elif op == "normalize_sentinels" and cols:
            raw_tokens = [str(t) for t in (p.get("tokens") or []) if t is not None]
            case_insensitive = bool(p.get("case_insensitive", True))
            trim_whitespace = bool(p.get("trim_whitespace", True))
            add_ind = bool(p.get("add_indicators", False))
            cast_to = str(p.get("cast_to", "none") or "none").lower()

            num_map: list[tuple[str, float]] = []
            for tok in raw_tokens:
                s_tok = tok.strip() if trim_whitespace else tok
                if s_tok != "":
                    try:
                        fv = float(s_tok)
                        if math.isfinite(fv):
                            num_map.append((tok, fv))
                    except (TypeError, ValueError):
                        pass
            num_targets = list(dict.fromkeys(v for _, v in num_map))
            norm_targets = list(
                dict.fromkeys(
                    (t.strip() if trim_whitespace else t).lower() if case_insensitive else (t.strip() if trim_whitespace else t)
                    for t in raw_tokens
                )
            )
            lines.append("_sc = lf.collect_schema()")
            if add_ind and raw_tokens:
                seen_ind: set[str] = set()
                lines.append("_ind_exprs = []")
                for c in cols:
                    base_s = f"pl.col({c!r}).cast(pl.String).str.strip_chars()" if trim_whitespace else f"pl.col({c!r}).cast(pl.String)"
                    cmp_s = f"{base_s}.str.to_lowercase()" if case_insensitive else base_s
                    lines.append(f"_is_num_{len(seen_ind)} = {c!r} in _sc and _sc[{c!r}].is_numeric()")
                    is_num_var = f"_is_num_{len(seen_ind)}"
                    for tok in raw_tokens:
                        ind_name = f"{c}_was_{slugify_sentinel_token(tok)}"
                        if ind_name in seen_ind:
                            continue
                        seen_ind.add(ind_name)
                        t_lit = tok.strip() if trim_whitespace else tok
                        if case_insensitive:
                            t_lit = t_lit.lower()
                        num_match = next((fv for tk, fv in num_map if tk == tok), None)
                        if num_match is not None:
                            lines.append(
                                f"_ind_exprs.append(((pl.col({c!r}).is_not_null() & (pl.col({c!r}).cast(pl.Float64) == {num_match!r})).fill_null(False).cast(pl.Boolean) if {is_num_var} else (pl.col({c!r}).is_not_null() & ({cmp_s} == {t_lit!r})).fill_null(False).cast(pl.Boolean)).alias({ind_name!r}))"
                            )
                        else:
                            lines.append(
                                f"_ind_exprs.append((pl.lit(False).cast(pl.Boolean) if {is_num_var} else (pl.col({c!r}).is_not_null() & ({cmp_s} == {t_lit!r})).fill_null(False).cast(pl.Boolean)).alias({ind_name!r}))"
                            )
                lines.append("lf = lf.with_columns(_ind_exprs)")

            lines.append("_clean_exprs = []")
            for idx_c, c in enumerate(cols):
                base_s = f"pl.col({c!r}).cast(pl.String).str.strip_chars()" if trim_whitespace else f"pl.col({c!r}).cast(pl.String)"
                cmp_s = f"{base_s}.str.to_lowercase()" if case_insensitive else base_s
                str_expr = (
                    f"pl.when(pl.col({c!r}).is_not_null() & {cmp_s}.is_in({norm_targets!r})).then(None).otherwise(pl.col({c!r}))"
                    if norm_targets
                    else f"pl.col({c!r})"
                )
                num_expr = (
                    f"pl.when(pl.col({c!r}).is_not_null() & pl.col({c!r}).cast(pl.Float64).is_in({num_targets!r})).then(None).otherwise(pl.col({c!r}))"
                    if num_targets
                    else f"pl.col({c!r})"
                )
                lines.append(f"_e_{idx_c} = ({num_expr}) if ({c!r} in _sc and _sc[{c!r}].is_numeric()) else ({str_expr})")
                if cast_to == "float64":
                    lines.append(
                        f"_e_{idx_c} = _e_{idx_c}.cast(pl.Float64(), strict=False) if ({c!r} in _sc and _sc[{c!r}].is_numeric()) else _e_{idx_c}.cast(pl.String).str.strip_chars().cast(pl.Float64(), strict=False)"
                    )
                elif cast_to == "int64":
                    lines.append(
                        f"_e_{idx_c} = _e_{idx_c}.cast(pl.Int64(), strict=False) if ({c!r} in _sc and _sc[{c!r}].is_numeric()) else _e_{idx_c}.cast(pl.String).str.strip_chars().cast(pl.Int64(), strict=False)"
                    )
                elif cast_to == "datetime":
                    lines.append(f"_e_{idx_c} = _e_{idx_c}.cast(pl.String).str.strip_chars().str.to_datetime(strict=False)")
                elif cast_to == "date":
                    lines.append(f"_e_{idx_c} = _e_{idx_c}.cast(pl.String).str.strip_chars().str.to_date(strict=False)")
                lines.append(f"_clean_exprs.append(_e_{idx_c}.alias({c!r}))")
            lines.append("lf = lf.with_columns(_clean_exprs)")

        elif op == "log_transform" and cols:
            exprs = []
            for c in cols:
                out_col = p.get("output_column") if len(cols) == 1 and p.get("output_column") else c
                if p.get("method") == "sqrt":
                    exprs.append(f"pl.when(pl.col({c!r}) >= 0).then(pl.col({c!r}).cast(pl.Float64).sqrt()).otherwise(None).alias({out_col!r})")
                else:
                    exprs.append(f"pl.when(pl.col({c!r}) >= 0).then((pl.col({c!r}).cast(pl.Float64) + 1.0).log()).otherwise(None).alias({out_col!r})")
            lines.append(f"lf = lf.with_columns([{', '.join(exprs)}])")

        elif op == "formula_column":
            out_col = p["output_column"]
            if p.get("expression"):
                lines.append(f"lf = lf.with_columns(pl.sql_expr({p['expression']!r}).alias({out_col!r}))")
            else:
                lcol = p["left_column"]
                f_op = p.get("operator", "+")
                rhs = f"pl.col({p['right_column']!r}).cast(pl.Float64)" if p.get("right_column") else f"pl.lit({float(p.get('scalar', 1.0))})"
                if f_op == "/":
                    lines.append(
                        f"lf = lf.with_columns(pl.when({rhs} != 0).then(pl.col({lcol!r}).cast(pl.Float64) / {rhs}).otherwise(None).alias({out_col!r}))"
                    )
                else:
                    lines.append(
                        f"lf = lf.with_columns((pl.col({lcol!r}).cast(pl.Float64) {f_op} {rhs}).alias({out_col!r}))"
                    )

        elif op == "fill_missing" and cols:
            strat = p.get("strategy", "median")
            add_ind = bool(p.get("add_indicator", False))
            if add_ind:
                ind_exprs = ", ".join(f"pl.col({c!r}).is_null().cast(pl.Int8).alias({f'{c}_is_missing'!r})" for c in cols)
                lines.append(f"lf = lf.with_columns([{ind_exprs}])")
            if strat == "constant":
                exprs = ", ".join(f"pl.col({c!r}).fill_null({p.get('fill_value', 0)!r}).alias({c!r})" for c in cols)
                lines.append(f"lf = lf.with_columns([{exprs}])")
            elif strat == "ffill":
                exprs = ", ".join(f"pl.col({c!r}).forward_fill().alias({c!r})" for c in cols)
                lines.append(f"lf = lf.with_columns([{exprs}])")
            elif strat == "bfill":
                exprs = ", ".join(f"pl.col({c!r}).backward_fill().alias({c!r})" for c in cols)
                lines.append(f"lf = lf.with_columns([{exprs}])")
            else:
                train_src = "lf.filter(pl.col('__split') == 0)" if has_split else "lf"
                fn = "mean()" if strat == "mean" else "median()"
                fit_exprs = ", ".join(f"pl.col({c!r}).cast(pl.Float64).{fn}.alias({c!r})" for c in cols)
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                apply_exprs = ", ".join(f"pl.col({c!r}).fill_null(pl.lit(_fit[{c!r}][0])).alias({c!r})" for c in cols)
                lines.append(f"lf = lf.with_columns([{apply_exprs}])")

        elif op == "clip_outliers" and cols:
            method = p.get("method", "iqr")
            factor = float(p.get("factor", 1.5 if method == "iqr" else 3.0))
            train_src = "lf.filter(pl.col('__split') == 0)" if has_split else "lf"
            if method == "zscore":
                fit_exprs = ", ".join(
                    f"pl.col({c!r}).cast(pl.Float64).mean().alias({f'{c}__m'!r}), pl.col({c!r}).cast(pl.Float64).std().alias({f'{c}__s'!r})"
                    for c in cols
                )
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                apply_exprs = []
                for c in cols:
                    lo_expr = f"float(_fit[{f'{c}__m'!r}][0] or 0.0) - {factor} * float(_fit[{f'{c}__s'!r}][0] or 0.0)"
                    hi_expr = f"float(_fit[{f'{c}__m'!r}][0] or 0.0) + {factor} * float(_fit[{f'{c}__s'!r}][0] or 0.0)"
                    apply_exprs.append(f"pl.col({c!r}).cast(pl.Float64).clip({lo_expr}, {hi_expr}).alias({c!r})")
                lines.append(f"lf = lf.with_columns([{', '.join(apply_exprs)}])")
            else:
                fit_exprs = ", ".join(
                    f"pl.col({c!r}).cast(pl.Float64).quantile(0.25).alias({f'{c}__q1'!r}), pl.col({c!r}).cast(pl.Float64).quantile(0.75).alias({f'{c}__q3'!r})"
                    for c in cols
                )
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                for c in cols:
                    lines.append(f"_iqr = float(_fit[{f'{c}__q3'!r}][0] or 0.0) - float(_fit[{f'{c}__q1'!r}][0] or 0.0)")
                    lines.append(
                        f"lf = lf.with_columns(pl.col({c!r}).cast(pl.Float64).clip("
                        f"float(_fit[{f'{c}__q1'!r}][0] or 0.0) - {factor} * _iqr, "
                        f"float(_fit[{f'{c}__q3'!r}][0] or 0.0) + {factor} * _iqr).alias({c!r}))"
                    )

        elif op == "scale_numeric" and cols:
            method = p.get("method", "robust")
            train_src = "lf.filter(pl.col('__split') == 0)" if has_split else "lf"
            if method == "standard":
                fit_exprs = ", ".join(
                    f"pl.col({c!r}).cast(pl.Float64).mean().alias({f'{c}__c'!r}), pl.col({c!r}).cast(pl.Float64).std().alias({f'{c}__s'!r})"
                    for c in cols
                )
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                apply_exprs = ", ".join(
                    f"((pl.col({c!r}).cast(pl.Float64) - float(_fit[{f'{c}__c'!r}][0] or 0.0)) / (float(_fit[{f'{c}__s'!r}][0] or 1.0) or 1.0)).alias({c!r})"
                    for c in cols
                )
                lines.append(f"lf = lf.with_columns([{apply_exprs}])")
            elif method == "minmax":
                fit_exprs = ", ".join(
                    f"pl.col({c!r}).cast(pl.Float64).min().alias({f'{c}__min'!r}), pl.col({c!r}).cast(pl.Float64).max().alias({f'{c}__max'!r})"
                    for c in cols
                )
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                apply_exprs = ", ".join(
                    f"((pl.col({c!r}).cast(pl.Float64) - float(_fit[{f'{c}__min'!r}][0] or 0.0)) / ((float(_fit[{f'{c}__max'!r}][0] or 1.0) - float(_fit[{f'{c}__min'!r}][0] or 0.0)) or 1.0)).alias({c!r})"
                    for c in cols
                )
                lines.append(f"lf = lf.with_columns([{apply_exprs}])")
            else:
                fit_exprs = ", ".join(
                    f"pl.col({c!r}).cast(pl.Float64).quantile(0.50).alias({f'{c}__med'!r}), "
                    f"(pl.col({c!r}).cast(pl.Float64).quantile(0.75) - pl.col({c!r}).cast(pl.Float64).quantile(0.25)).alias({f'{c}__iqr'!r})"
                    for c in cols
                )
                lines.append(f"_fit = {train_src}.select([{fit_exprs}]).collect()")
                apply_exprs = ", ".join(
                    f"((pl.col({c!r}).cast(pl.Float64) - float(_fit[{f'{c}__med'!r}][0] or 0.0)) / (float(_fit[{f'{c}__iqr'!r}][0] or 1.0) or 1.0)).alias({c!r})"
                    for c in cols
                )
                lines.append(f"lf = lf.with_columns([{apply_exprs}])")

        elif op == "encode_categorical" and cols:
            method = p.get("method", "onehot")
            train_src = "lf.filter(pl.col('__split') == 0)" if has_split else "lf"
            for c in cols:
                if method == "onehot":
                    top_k = int(p.get("max_categories", 8))
                    lines.append(
                        f"_cats = {train_src}.filter(pl.col({c!r}).is_not_null()).group_by(pl.col({c!r}).cast(pl.String)).len().sort('len', descending=True).limit({top_k}).collect()[{c!r}].to_list()"
                    )
                    lines.append(
                        f"lf = lf.with_columns([(pl.col({c!r}).cast(pl.String) == cat).fill_null(False).cast(pl.Int8).alias(f'{c}__{{cat}}') for cat in _cats])"
                    )
                elif method == "frequency":
                    lines.append(
                        f"_fdf = {train_src}.filter(pl.col({c!r}).is_not_null()).group_by(pl.col({c!r}).cast(pl.String).alias('k')).len().collect()"
                    )
                    lines.append("_tot = max(1, int(_fdf['len'].sum()))")
                    lines.append("_fmap = {str(r['k']): r['len'] / _tot for r in _fdf.iter_rows(named=True)}")
                    lines.append(f"lf = lf.with_columns(pl.col({c!r}).cast(pl.String).replace_strict(_fmap, default=0.0, return_dtype=pl.Float64).alias({f'{c}_freq'!r}))")
                else:
                    lines.append(
                        f"_lvals = {train_src}.filter(pl.col({c!r}).is_not_null()).select(pl.col({c!r}).cast(pl.String).unique().sort()).collect()[{c!r}].to_list()"
                    )
                    lines.append("_lmap = {str(v): i for i, v in enumerate(_lvals)}")
                    lines.append(f"lf = lf.with_columns(pl.col({c!r}).cast(pl.String).replace_strict(_lmap, default=-1, return_dtype=pl.Int64).alias({f'{c}_label'!r}))")

        elif op == "deduplicate":
            lines.append(f'lf = lf.unique(subset={p.get("columns")!r})')
        elif op == "custom_code" and node.get("code_spec", {}).get("language") == "polars_python":
            lines.append(node["code_spec"]["source"])
            lines.append("lf = transform(lf)")
        else:
            lines.append(f"# Step `{op}` params={json.dumps(p)}")
        lines.append("")

    if has_split:
        lines.append("lf.filter(pl.col('__split') == 0).drop('__split').sink_parquet('train_output.parquet', compression='zstd')")
        lines.append("lf.filter(pl.col('__split') == 1).drop('__split').sink_parquet('val_output.parquet', compression='zstd')")
        lines.append("lf.filter(pl.col('__split') == 2).drop('__split').sink_parquet('test_output.parquet', compression='zstd')")
    else:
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
        elif op == "rename_columns":
            mapping = {str(k): str(v).strip() for k, v in (p.get("mapping") or {}).items() if str(v).strip() and str(k) != str(v).strip()}
            if mapping:
                renames = ", ".join(f'"{k}" AS "{v}"' for k, v in mapping.items())
                ctes.append(f"{curr} AS (SELECT * RENAME ({renames}) FROM {prev})")
            else:
                ctes.append(f"{curr} AS (SELECT * FROM {prev})")
        elif op == "reorder_columns":
            order = [str(c) for c in (p.get("order") or []) if str(c)]
            if order:
                sel = ", ".join(f'"{c}"' for c in order)
                excl = ", ".join(f'"{c}"' for c in order)
                ctes.append(f"{curr} AS (SELECT {sel}, * EXCLUDE ({excl}) FROM {prev})")
            else:
                ctes.append(f"{curr} AS (SELECT * FROM {prev})")
        elif op == "drop_rows":
            indices = sorted({int(i) for i in (p.get("row_indices") or []) if int(i) >= 0})
            if indices:
                in_list = ", ".join(str(i) for i in indices)
                ctes.append(
                    f"{curr} AS (SELECT * EXCLUDE (__rid) FROM (SELECT *, (ROW_NUMBER() OVER () - 1) AS __rid FROM {prev}) WHERE __rid NOT IN ({in_list}))"
                )
            else:
                ctes.append(f"{curr} AS (SELECT * FROM {prev})")
        elif op == "patch_cells":
            patches = p.get("patches") or []
            grouped_sql: dict[str, dict[int, Any]] = {}
            for pt in patches:
                grouped_sql.setdefault(str(pt["column"]), {})[int(pt["row_index"])] = pt.get("value")
            if grouped_sql:
                repl_sql = []
                for col_name, rmap in grouped_sql.items():
                    whens = " ".join(
                        f"WHEN __rid = {rid} THEN {('NULL' if pval is None else repr(pval))}"
                        for rid, pval in rmap.items()
                    )
                    repl_sql.append(f'CASE {whens} ELSE "{col_name}" END AS "{col_name}"')
                ctes.append(
                    f"{curr} AS (SELECT * EXCLUDE (__rid) REPLACE ({', '.join(repl_sql)}) FROM (SELECT *, (ROW_NUMBER() OVER () - 1) AS __rid FROM {prev}))"
                )
            else:
                ctes.append(f"{curr} AS (SELECT * FROM {prev})")
        elif op == "normalize_sentinels" and cols:
            raw_tokens = [str(t) for t in (p.get("tokens") or []) if t is not None]
            case_insensitive = bool(p.get("case_insensitive", True))
            trim_whitespace = bool(p.get("trim_whitespace", True))
            add_ind = bool(p.get("add_indicators", False))
            cast_to = str(p.get("cast_to", "none") or "none").lower()
            extra_cols: list[str] = []
            repl_exprs: list[str] = []
            norm_targets = list(
                dict.fromkeys(
                    (t.strip() if trim_whitespace else t).lower() if case_insensitive else (t.strip() if trim_whitespace else t)
                    for t in raw_tokens
                )
            )
            num_targets: list[float] = []
            for tok in raw_tokens:
                s_tok = tok.strip() if trim_whitespace else tok
                if s_tok != "":
                    try:
                        fv = float(s_tok)
                        if math.isfinite(fv) and fv not in num_targets:
                            num_targets.append(fv)
                    except (TypeError, ValueError):
                        pass
            sql_in = ", ".join(repr(t) for t in norm_targets)
            num_in = ", ".join(repr(v) for v in num_targets)
            cast_sql_map = {"float64": "DOUBLE", "int64": "BIGINT", "datetime": "TIMESTAMP", "date": "DATE"}
            seen_ind: set[str] = set()
            for c in cols:
                trim_sql = f'TRIM(CAST("{c}" AS VARCHAR))' if trim_whitespace else f'CAST("{c}" AS VARCHAR)'
                cmp_sql = f"LOWER({trim_sql})" if case_insensitive else trim_sql
                if add_ind and raw_tokens:
                    for tok in raw_tokens:
                        ind_name = f"{c}_was_{slugify_sentinel_token(tok)}"
                        if ind_name in seen_ind:
                            continue
                        seen_ind.add(ind_name)
                        t_lit = tok.strip() if trim_whitespace else tok
                        if case_insensitive:
                            t_lit = t_lit.lower()
                        s_tok = tok.strip() if trim_whitespace else tok
                        fv_match: float | None = None
                        if s_tok != "":
                            try:
                                fv = float(s_tok)
                                if math.isfinite(fv):
                                    fv_match = fv
                            except (TypeError, ValueError):
                                fv_match = None
                        cond_ind = f"{cmp_sql} = {t_lit!r}"
                        if fv_match is not None:
                            cond_ind = f"({cond_ind} OR TRY_CAST(\"{c}\" AS DOUBLE) = {fv_match!r})"
                        extra_cols.append(
                            f'COALESCE("{c}" IS NOT NULL AND {cond_ind}, FALSE) AS "{ind_name}"'
                        )
                conds: list[str] = []
                if norm_targets:
                    conds.append(f"{cmp_sql} IN ({sql_in})")
                if num_targets:
                    conds.append(f'TRY_CAST("{c}" AS DOUBLE) IN ({num_in})')
                nullified = (
                    f'CASE WHEN "{c}" IS NOT NULL AND ({" OR ".join(conds)}) THEN NULL ELSE "{c}" END'
                    if conds
                    else f'"{c}"'
                )
                if cast_to in cast_sql_map:
                    nullified = f"TRY_CAST(TRIM(CAST(({nullified}) AS VARCHAR)) AS {cast_sql_map[cast_to]})"
                repl_exprs.append(f'({nullified}) AS "{c}"')
            select_head = f"* REPLACE ({', '.join(repl_exprs)})" if repl_exprs else "*"
            if extra_cols:
                select_head += ", " + ", ".join(extra_cols)
            ctes.append(f"{curr} AS (SELECT {select_head} FROM {prev})")
        elif op == "formula_column":
            out_c = p["output_column"]
            if p.get("expression"):
                ctes.append(f'{curr} AS (SELECT *, ({p["expression"]}) AS "{out_c}" FROM {prev})')
            else:
                lcol = p["left_column"]
                f_op = p.get("operator", "+")
                rhs = f'CAST("{p["right_column"]}" AS DOUBLE)' if p.get("right_column") else str(float(p.get("scalar", 1.0)))
                expr = f'CASE WHEN {rhs} != 0 THEN CAST("{lcol}" AS DOUBLE) / {rhs} ELSE NULL END' if f_op == "/" else f'CAST("{lcol}" AS DOUBLE) {f_op} {rhs}'
                ctes.append(f'{curr} AS (SELECT *, ({expr}) AS "{out_c}" FROM {prev})')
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
        elif op == "rename_columns":
            mapping = {str(k): str(v).strip() for k, v in (p.get("mapping") or {}).items() if str(v).strip() and str(k) != str(v).strip()}
            if mapping:
                pre_lines.append(f"df = df.rename(columns={mapping!r})")
        elif op == "reorder_columns":
            order = [str(c) for c in (p.get("order") or [])]
            if order:
                pre_lines.append(
                    f"_ord = [c for c in {order!r} if c in df.columns]\ndf = df[_ord + [c for c in df.columns if c not in _ord]]"
                )
        elif op == "drop_rows":
            indices = sorted({int(i) for i in (p.get("row_indices") or []) if int(i) >= 0})
            if indices:
                pre_lines.append(f"df = df.drop(index=[i for i in {indices!r} if i in df.index]).reset_index(drop=True)")
        elif op == "patch_cells":
            for pt in p.get("patches") or []:
                pval = pt.get("value")
                lit = "np.nan" if pval is None else repr(pval)
                pre_lines.append(f"df.at[{int(pt['row_index'])!r}, {str(pt['column'])!r}] = {lit}")
        elif op == "normalize_sentinels" and cols:
            raw_tokens = [str(t) for t in (p.get("tokens") or []) if t is not None]
            case_insensitive = bool(p.get("case_insensitive", True))
            trim_whitespace = bool(p.get("trim_whitespace", True))
            add_ind = bool(p.get("add_indicators", False))
            cast_to = str(p.get("cast_to", "none") or "none").lower()
            norm_targets = list(
                dict.fromkeys(
                    (t.strip() if trim_whitespace else t).lower() if case_insensitive else (t.strip() if trim_whitespace else t)
                    for t in raw_tokens
                )
            )
            num_map = []
            for tok in raw_tokens:
                s_tok = tok.strip() if trim_whitespace else tok
                if s_tok != "":
                    try:
                        fv = float(s_tok)
                        if math.isfinite(fv):
                            num_map.append((tok, fv))
                    except (TypeError, ValueError):
                        pass
            num_targets = list(dict.fromkeys(v for _, v in num_map))
            seen_ind: set[str] = set()
            for c in cols:
                s_expr = f"df[{c!r}].astype(str).str.strip()" if trim_whitespace else f"df[{c!r}].astype(str)"
                cmp_s = f"{s_expr}.str.lower()" if case_insensitive else s_expr
                if add_ind and raw_tokens:
                    for tok in raw_tokens:
                        ind_name = f"{c}_was_{slugify_sentinel_token(tok)}"
                        if ind_name in seen_ind:
                            continue
                        seen_ind.add(ind_name)
                        t_lit = tok.strip() if trim_whitespace else tok
                        if case_insensitive:
                            t_lit = t_lit.lower()
                        num_match = next((fv for tk, fv in num_map if tk == tok), None)
                        if num_match is not None:
                            pre_lines.append(
                                f"df[{ind_name!r}] = (df[{c!r}].notna() & (pd.to_numeric(df[{c!r}], errors='coerce').eq({num_match!r}) if pd.api.types.is_numeric_dtype(df[{c!r}]) else ({cmp_s} == {t_lit!r}))).astype(bool)"
                            )
                        else:
                            pre_lines.append(
                                f"df[{ind_name!r}] = (np.zeros(len(df), dtype=bool) if pd.api.types.is_numeric_dtype(df[{c!r}]) else (df[{c!r}].notna() & ({cmp_s} == {t_lit!r}))).astype(bool)"
                            )
                if norm_targets or num_targets:
                    str_cond = f"(df[{c!r}].notna() & {cmp_s}.isin({norm_targets!r}))"
                    if num_targets:
                        num_cond = f"(df[{c!r}].notna() & pd.to_numeric(df[{c!r}], errors='coerce').isin({num_targets!r}))"
                        pre_lines.append(
                            f"df[{c!r}] = df[{c!r}].where(~({num_cond} if pd.api.types.is_numeric_dtype(df[{c!r}]) else {str_cond}), np.nan)"
                        )
                    else:
                        pre_lines.append(
                            f"df[{c!r}] = df[{c!r}].where(~{str_cond}, np.nan)"
                        )
                if cast_to == "float64":
                    pre_lines.append(f"df[{c!r}] = pd.to_numeric(df[{c!r}], errors='coerce')")
                elif cast_to == "int64":
                    pre_lines.append(f"df[{c!r}] = pd.to_numeric(df[{c!r}], errors='coerce').astype('Int64')")
                elif cast_to in ("datetime", "date"):
                    pre_lines.append(f"df[{c!r}] = pd.to_datetime(df[{c!r}], errors='coerce')")
        elif op == "formula_column" and not p.get("expression"):
            lcol = p["left_column"]
            out_col = p["output_column"]
            f_op = p.get("operator", "+")
            rhs = f"df[{p['right_column']!r}].astype(float)" if p.get("right_column") else repr(float(p.get("scalar", 1.0)))
            if f_op == "/":
                pre_lines.append(f"df[{out_col!r}] = np.where(({rhs}) != 0, df[{lcol!r}].astype(float) / ({rhs}), np.nan)")
            else:
                pre_lines.append(f"df[{out_col!r}] = df[{lcol!r}].astype(float) {f_op} ({rhs})")
        elif op == "filter_rows":
            col = p["column"]
            fop = p.get("operator", "is_not_null")
            if fop == "is_not_null":
                pre_lines.append(f"df = df[df[{col!r}].notna()]")
            elif fop == "is_null":
                pre_lines.append(f"df = df[df[{col!r}].isna()]")
        elif op == "log_transform" and cols:
            transformers.append(
                f'    ("{node["node_key"]}", FunctionTransformer(lambda X: np.log1p(np.clip(X, 0, None))), {cols!r})'
            )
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
        lines.append("# Exclude ID / Ignore columns")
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
