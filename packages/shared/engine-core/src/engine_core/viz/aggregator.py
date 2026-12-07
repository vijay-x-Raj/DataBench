from __future__ import annotations

import math
import time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from engine_core.profiling.sketches import quote_ident
from engine_core.storage.local_store import prepare_duckdb_source, read_source_row_count

SCATTER_RASTER_THRESHOLD = 50_000


def _build_where_clause(
    filters: list[dict[str, Any]],
    allowed_columns: set[str],
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    for f in filters:
        col = str(f.get("column", ""))
        if col not in allowed_columns:
            continue
        qcol = quote_ident(col)
        op = str(f.get("op", "eq"))
        val = f.get("value")
        if op == "eq":
            clauses.append(f"CAST({qcol} AS VARCHAR) = ?")
            params.append(str(val))
        elif op == "in" and isinstance(val, list) and val:
            placeholders = ", ".join("?" for _ in val)
            clauses.append(f"CAST({qcol} AS VARCHAR) IN ({placeholders})")
            params.extend(str(v) for v in val)
        elif op == "gt":
            clauses.append(f"TRY_CAST({qcol} AS DOUBLE) > ?")
            params.append(float(val))
        elif op == "lt":
            clauses.append(f"TRY_CAST({qcol} AS DOUBLE) < ?")
            params.append(float(val))
        elif op in ("range", "between") and isinstance(val, list) and len(val) == 2:
            clauses.append(f"TRY_CAST({qcol} AS DOUBLE) BETWEEN ? AND ?")
            params.extend([float(val[0]), float(val[1])])
    if not clauses:
        return "", []
    return " WHERE " + " AND ".join(clauses), params


def _safe_num(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
        return None if (math.isnan(f) or math.isinf(f)) else round(f, 6)
    except (TypeError, ValueError):
        return None


def compute_viz_aggregation(
    *,
    source: Path | pa.Table | None = None,
    parquet_path: Path | None = None,
    allowed_columns: list[str],
    chart_type: str,
    encodings: dict[str, Any],
    filters: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    resolved = source if source is not None else parquet_path
    if resolved is None:
        raise ValueError("Either source or parquet_path is required.")
    allowed_set = set(allowed_columns)
    where_sql, where_params = _build_where_clause(filters or [], allowed_set)

    con = duckdb.connect(database=":memory:")
    try:
        from_sql, from_params = prepare_duckdb_source(con, resolved, "__wb_viz_src")
        if where_sql:
            cnt_row = con.execute(
                f"SELECT COUNT(*) FROM {from_sql}{where_sql}",
                [*from_params, *where_params],
            ).fetchone()
            total_points = int(cnt_row[0]) if cnt_row else 0
        else:
            total_points = read_source_row_count(resolved)

        if chart_type == "histogram":
            x_cfg = encodings.get("x", {})
            col = str(x_cfg.get("column", ""))
            if col not in allowed_set:
                raise ValueError(f"Unknown column '{col}'.")
            bins = max(4, min(64, int(x_cfg.get("bins", 24))))
            qcol = quote_ident(col)
            bounds = con.execute(
                f"""
                SELECT COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND TRY_CAST({qcol} AS DOUBLE) IS NOT NULL AND ISFINITE(TRY_CAST({qcol} AS DOUBLE))),
                       MIN(TRY_CAST({qcol} AS DOUBLE)),
                       MAX(TRY_CAST({qcol} AS DOUBLE))
                FROM {from_sql}{where_sql}
                """,
                [*from_params, *where_params],
            ).fetchone()
            valid_num_cnt = int(bounds[0] or 0) if bounds else 0
            if total_points > 0 and valid_num_cnt == 0:
                raise ValueError(f"Column '{col}' contains zero valid numeric values for a histogram.")
            lo = _safe_num(bounds[1]) if bounds else None
            hi = _safe_num(bounds[2]) if bounds else None
            if lo is None or hi is None or hi <= lo:
                return {
                    "chart_type": chart_type,
                    "render_strategy": "vector",
                    "total_points": total_points,
                    "threshold_triggered": False,
                    "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "data": {"column": col, "edges": [], "counts": []},
                }
            step = (hi - lo) / bins
            edges = [round(lo + i * step, 6) for i in range(bins + 1)]
            num_valid = f"{qcol} IS NOT NULL AND TRY_CAST({qcol} AS DOUBLE) IS NOT NULL AND ISFINITE(TRY_CAST({qcol} AS DOUBLE))"
            extra_null = f"{' AND ' if where_sql else ' WHERE '}{num_valid}"
            rows = con.execute(
                f"""
                SELECT LEAST(GREATEST(CAST(FLOOR((TRY_CAST({qcol} AS DOUBLE) - ?) / ?) AS INTEGER), 0), ?) AS b,
                       COUNT(*) AS cnt
                FROM {from_sql}
                {where_sql}{extra_null}
                GROUP BY 1 ORDER BY 1
                """,
                [lo, step, bins - 1, *from_params, *where_params],
            ).fetchall()
            counts = [0] * bins
            for b_idx, c in rows:
                counts[max(0, min(bins - 1, int(b_idx)))] += int(c)
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"column": col, "edges": edges, "counts": counts},
            }

        if chart_type == "bar":
            x_col = str(encodings.get("x", {}).get("column", ""))
            y_cfg = encodings.get("y") or {}
            y_col = y_cfg.get("column")
            agg = str(y_cfg.get("agg", "count"))
            color_col = (encodings.get("color") or {}).get("column")
            if x_col not in allowed_set:
                raise ValueError(f"Unknown column '{x_col}'.")
            qx = quote_ident(x_col)
            if y_col and str(y_col) in allowed_set and agg in ("avg", "sum", "median"):
                qy = quote_ident(str(y_col))
                ycnt_row = con.execute(
                    f"SELECT COUNT(*) FILTER (WHERE {qy} IS NOT NULL AND TRY_CAST({qy} AS DOUBLE) IS NOT NULL) FROM {from_sql}{where_sql}",
                    [*from_params, *where_params],
                ).fetchone()
                if total_points > 0 and int(ycnt_row[0] or 0 if ycnt_row else 0) == 0:
                    raise ValueError(f"Column '{y_col}' contains zero valid numeric values for {agg}.")
                if agg == "avg":
                    metric_sql = f"AVG(TRY_CAST({qy} AS DOUBLE))"
                elif agg == "sum":
                    metric_sql = f"SUM(TRY_CAST({qy} AS DOUBLE))"
                else:
                    metric_sql = f"APPROX_QUANTILE(TRY_CAST({qy} AS DOUBLE), 0.5)"
            else:
                metric_sql = "COUNT(*)"
                agg = "count"

            limit_k = max(5, min(20, int(encodings.get("x", {}).get("limit", 12))))

            if color_col and str(color_col) in allowed_set and str(color_col) != x_col:
                qc = quote_ident(str(color_col))
                grouped_rows = con.execute(
                    f"""
                    SELECT COALESCE(CAST({qx} AS VARCHAR), '(null)') AS x_lbl,
                           COALESCE(CAST({qc} AS VARCHAR), '(null)') AS c_lbl,
                           COUNT(*) AS cnt,
                           {metric_sql} AS val
                    FROM {from_sql}{where_sql}
                    GROUP BY 1, 2
                    """,
                    [*from_params, *where_params],
                ).fetchall()
                x_counts: dict[str, int] = {}
                c_counts: dict[str, int] = {}
                lookup: dict[tuple[str, str], float] = {}
                for r in grouped_rows:
                    xl, cl, cnt = str(r[0]), str(r[1]), int(r[2])
                    x_counts[xl] = x_counts.get(xl, 0) + cnt
                    c_counts[cl] = c_counts.get(cl, 0) + cnt
                    lookup[(xl, cl)] = _safe_num(r[3]) or 0.0
                x_labels = [k for k, _ in sorted(x_counts.items(), key=lambda kv: kv[1], reverse=True)[:limit_k]]
                series_names = [k for k, _ in sorted(c_counts.items(), key=lambda kv: kv[1], reverse=True)[:6]]
                items = [
                    {
                        "label": xl,
                        "value": sum(lookup.get((xl, sn), 0.0) for sn in series_names),
                        "breakdown": {sn: lookup.get((xl, sn), 0.0) for sn in series_names},
                    }
                    for xl in x_labels
                ]
                return {
                    "chart_type": chart_type,
                    "render_strategy": "vector",
                    "total_points": total_points,
                    "threshold_triggered": False,
                    "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "data": {
                        "column": x_col,
                        "color_column": str(color_col),
                        "series": series_names,
                        "metric": f"{agg}({y_col})" if y_col and agg != "count" else "count",
                        "items": items,
                    },
                }

            rows = con.execute(
                f"""
                SELECT COALESCE(CAST({qx} AS VARCHAR), '(null)') AS lbl, {metric_sql} AS val
                FROM {from_sql}{where_sql}
                GROUP BY 1 ORDER BY 2 DESC LIMIT ?
                """,
                [*from_params, *where_params, limit_k],
            ).fetchall()
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "column": x_col,
                    "series": [],
                    "metric": f"{agg}({y_col})" if y_col and agg != "count" else "count",
                    "items": [{"label": str(r[0]), "value": _safe_num(r[1]) or 0} for r in rows],
                },
            }

        if chart_type == "scatter":
            x_col = str(encodings.get("x", {}).get("column", ""))
            y_col = str(encodings.get("y", {}).get("column", ""))
            color_col = (encodings.get("color") or {}).get("column")
            if x_col not in allowed_set or y_col not in allowed_set:
                raise ValueError("Both X and Y numeric columns are required.")
            qx, qy = quote_ident(x_col), quote_ident(y_col)
            num_pair_cond = (
                f"TRY_CAST({qx} AS DOUBLE) IS NOT NULL AND TRY_CAST({qy} AS DOUBLE) IS NOT NULL "
                f"AND ISFINITE(TRY_CAST({qx} AS DOUBLE)) AND ISFINITE(TRY_CAST({qy} AS DOUBLE))"
            )
            non_null_clause = f"{' AND ' if where_sql else ' WHERE '}{num_pair_cond}"

            stats_row = con.execute(
                f"""
                SELECT COUNT(*),
                       MIN(TRY_CAST({qx} AS DOUBLE)), MAX(TRY_CAST({qx} AS DOUBLE)),
                       MIN(TRY_CAST({qy} AS DOUBLE)), MAX(TRY_CAST({qy} AS DOUBLE)),
                       REGR_SLOPE(TRY_CAST({qy} AS DOUBLE), TRY_CAST({qx} AS DOUBLE)),
                       REGR_INTERCEPT(TRY_CAST({qy} AS DOUBLE), TRY_CAST({qx} AS DOUBLE)),
                       CORR(TRY_CAST({qx} AS DOUBLE), TRY_CAST({qy} AS DOUBLE))
                FROM {from_sql}{where_sql}{non_null_clause}
                """,
                [*from_params, *where_params],
            ).fetchone()

            valid_cnt = int(stats_row[0]) if stats_row else 0
            if total_points > 0 and valid_cnt == 0:
                raise ValueError(
                    f"Scatter plot requires numeric values, but '{x_col}' and '{y_col}' have zero valid numeric pairs."
                )
            x_min, x_max = _safe_num(stats_row[1]), _safe_num(stats_row[2])
            y_min, y_max = _safe_num(stats_row[3]), _safe_num(stats_row[4])
            r_val = _safe_num(stats_row[7])
            reg = {
                "slope": _safe_num(stats_row[5]),
                "intercept": _safe_num(stats_row[6]),
                "r": r_val,
                "r2": round(r_val * r_val, 6) if r_val is not None else None,
            }

            if valid_cnt == 0 or x_min is None or x_max is None or y_min is None or y_max is None:
                return {
                    "chart_type": chart_type,
                    "render_strategy": "vector",
                    "total_points": 0,
                    "threshold_triggered": False,
                    "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "data": {"points": [], "regression": reg},
                }

            if valid_cnt > SCATTER_RASTER_THRESHOLD:
                grid_n = 48
                x_step = max((x_max - x_min) / grid_n, 1e-9)
                y_step = max((y_max - y_min) / grid_n, 1e-9)
                cells_rows = con.execute(
                    f"""
                    SELECT
                        LEAST(GREATEST(CAST(FLOOR((TRY_CAST({qx} AS DOUBLE) - ?) / ?) AS INTEGER), 0), ?) AS bx,
                        LEAST(GREATEST(CAST(FLOOR((TRY_CAST({qy} AS DOUBLE) - ?) / ?) AS INTEGER), 0), ?) AS by,
                        COUNT(*) AS cnt
                    FROM {from_sql}{where_sql}{non_null_clause}
                    GROUP BY 1, 2
                    """,
                    [x_min, x_step, grid_n - 1, y_min, y_step, grid_n - 1, *from_params, *where_params],
                ).fetchall()
                cells = [[int(r[0]), int(r[1]), int(r[2])] for r in cells_rows]
                max_density = max((c[2] for c in cells), default=1)
                return {
                    "chart_type": chart_type,
                    "render_strategy": "binned_2d",
                    "total_points": valid_cnt,
                    "threshold_triggered": True,
                    "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "data": {
                        "x_column": x_col,
                        "y_column": y_col,
                        "grid_size": grid_n,
                        "x_domain": [x_min, x_max],
                        "y_domain": [y_min, y_max],
                        "max_density": max_density,
                        "cells": cells,
                        "regression": reg,
                    },
                }

            has_color = bool(color_col and str(color_col) in allowed_set)
            color_expr = f", COALESCE(CAST({quote_ident(str(color_col))} AS VARCHAR), '(null)')" if has_color else ""
            sample_clause = "USING SAMPLE 3500 ROWS (reservoir, 42)" if valid_cnt > 3500 else ""
            pts_rows = con.execute(
                f"""
                SELECT TRY_CAST({qx} AS DOUBLE), TRY_CAST({qy} AS DOUBLE){color_expr}
                FROM {from_sql}{where_sql}{non_null_clause}
                {sample_clause}
                """,
                [*from_params, *where_params],
            ).fetchall()

            categories: list[str] = []
            if has_color:
                cat_counts: dict[str, int] = {}
                for r in pts_rows:
                    c_lbl = str(r[2])
                    cat_counts[c_lbl] = cat_counts.get(c_lbl, 0) + 1
                categories = [k for k, _ in sorted(cat_counts.items(), key=lambda kv: kv[1], reverse=True)[:6]]

            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": valid_cnt,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "x_column": x_col,
                    "y_column": y_col,
                    "color_column": str(color_col) if has_color else None,
                    "categories": categories,
                    "x_domain": [x_min, x_max],
                    "y_domain": [y_min, y_max],
                    "points": [
                        [_safe_num(r[0]), _safe_num(r[1]), str(r[2]) if has_color else None]
                        for r in pts_rows
                    ],
                    "regression": reg,
                },
            }

        if chart_type == "heatmap_corr":
            req_cols = [str(c) for c in encodings.get("columns", []) if str(c) in allowed_set][:12]
            method = str(encodings.get("method", "pearson"))
            if len(req_cols) < 2:
                raise ValueError("Select at least 2 numeric columns for correlation matrix.")

            if total_points > 0:
                cnt_checks = ", ".join(
                    f"COUNT(*) FILTER (WHERE TRY_CAST({quote_ident(c)} AS DOUBLE) IS NOT NULL)" for c in req_cols
                )
                chk_row = con.execute(f"SELECT {cnt_checks} FROM {from_sql}{where_sql}", [*from_params, *where_params]).fetchone()
                for idx_c, cname in enumerate(req_cols):
                    if int(chk_row[idx_c] or 0 if chk_row else 0) == 0:
                        raise ValueError(f"Column '{cname}' has zero valid numeric values.")

            if method == "spearman":
                rank_exprs = ", ".join(
                    f"RANK() OVER (ORDER BY TRY_CAST({quote_ident(c)} AS DOUBLE)) AS r_{i}"
                    for i, c in enumerate(req_cols)
                )
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE __corr_ranks AS SELECT {rank_exprs} FROM {from_sql}{where_sql} LIMIT 50000",
                    [*from_params, *where_params],
                )
                src_ref = "__corr_ranks"
                col_refs = [f"r_{i}" for i in range(len(req_cols))]
                extra_args: list[Any] = []
            else:
                src_ref = f"{from_sql}{where_sql}"
                col_refs = [f"TRY_CAST({quote_ident(c)} AS DOUBLE)" for c in req_cols]
                extra_args = [*from_params, *where_params]

            exprs: list[str] = []
            pairs: list[tuple[int, int]] = []
            for i in range(len(req_cols)):
                for j in range(i + 1, len(req_cols)):
                    exprs.append(f"CORR({col_refs[i]}, {col_refs[j]}) AS c_{i}_{j}")
                    pairs.append((i, j))

            row = con.execute(f"SELECT {', '.join(exprs)} FROM {src_ref}", extra_args).fetchone()
            n = len(req_cols)
            matrix = [[1.0 if i == j else 0.0 for j in range(n)] for i in range(n)]
            for idx, (i, j) in enumerate(pairs):
                val = _safe_num(row[idx]) if row else 0.0
                v = val if val is not None else 0.0
                matrix[i][j] = v
                matrix[j][i] = v
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"columns": req_cols, "method": method, "matrix": matrix},
            }

        if chart_type == "boxplot":
            val_col = str(encodings.get("y", {}).get("column", ""))
            grp_col = encodings.get("x", {}).get("column")
            if val_col not in allowed_set:
                raise ValueError("Numeric value column is required for box plot.")
            qv = quote_ident(val_col)
            chk_box = con.execute(
                f"SELECT COUNT(*) FILTER (WHERE {qv} IS NOT NULL AND TRY_CAST({qv} AS DOUBLE) IS NOT NULL) FROM {from_sql}{where_sql}",
                [*from_params, *where_params],
            ).fetchone()
            if total_points > 0 and int(chk_box[0] or 0 if chk_box else 0) == 0:
                raise ValueError(f"Column '{val_col}' has zero valid numeric values for box plot.")
            if grp_col and str(grp_col) in allowed_set:
                qg = quote_ident(str(grp_col))
                rows = con.execute(
                    f"""
                    SELECT COALESCE(CAST({qg} AS VARCHAR), '(null)') AS grp,
                           COUNT({qv}),
                           MIN(TRY_CAST({qv} AS DOUBLE)),
                           APPROX_QUANTILE(TRY_CAST({qv} AS DOUBLE), [0.25, 0.5, 0.75]),
                           MAX(TRY_CAST({qv} AS DOUBLE)),
                           AVG(TRY_CAST({qv} AS DOUBLE))
                    FROM {from_sql}{where_sql}
                    GROUP BY 1 ORDER BY 2 DESC LIMIT 12
                    """,
                    [*from_params, *where_params],
                ).fetchall()
            else:
                rows = con.execute(
                    f"""
                    SELECT 'all' AS grp,
                           COUNT({qv}),
                           MIN(TRY_CAST({qv} AS DOUBLE)),
                           APPROX_QUANTILE(TRY_CAST({qv} AS DOUBLE), [0.25, 0.5, 0.75]),
                           MAX(TRY_CAST({qv} AS DOUBLE)),
                           AVG(TRY_CAST({qv} AS DOUBLE))
                    FROM {from_sql}{where_sql}
                    """,
                    [*from_params, *where_params],
                ).fetchall()

            groups = []
            for r in rows:
                qs = r[3] if isinstance(r[3], (list, tuple)) and len(r[3]) == 3 else [None, None, None]
                groups.append(
                    {
                        "group": str(r[0]),
                        "count": int(r[1]),
                        "min": _safe_num(r[2]),
                        "p25": _safe_num(qs[0]),
                        "p50": _safe_num(qs[1]),
                        "p75": _safe_num(qs[2]),
                        "max": _safe_num(r[4]),
                        "mean": _safe_num(r[5]),
                    }
                )
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"column": val_col, "group_by": grp_col, "groups": groups},
            }

        if chart_type == "contingency":
            x_col = str(encodings.get("x", {}).get("column", ""))
            y_col = str(encodings.get("y", {}).get("column", ""))
            if x_col not in allowed_set or y_col not in allowed_set:
                raise ValueError("Both X and Y categorical columns are required.")
            qx, qy = quote_ident(x_col), quote_ident(y_col)
            ct_rows = con.execute(
                f"""
                SELECT COALESCE(CAST({qx} AS VARCHAR), '(null)'),
                       COALESCE(CAST({qy} AS VARCHAR), '(null)'),
                       COUNT(*)
                FROM {from_sql}{where_sql}
                GROUP BY 1, 2
                """,
                [*from_params, *where_params],
            ).fetchall()
            x_totals: dict[str, int] = {}
            y_totals: dict[str, int] = {}
            counts_map: dict[tuple[str, str], int] = {}
            for r in ct_rows:
                xr, yr, c_val = str(r[0]), str(r[1]), int(r[2])
                x_totals[xr] = x_totals.get(xr, 0) + c_val
                y_totals[yr] = y_totals.get(yr, 0) + c_val
                counts_map[(xr, yr)] = c_val
            x_cats = [k for k, _ in sorted(x_totals.items(), key=lambda kv: kv[1], reverse=True)[:8]]
            y_cats = [k for k, _ in sorted(y_totals.items(), key=lambda kv: kv[1], reverse=True)[:8]]
            matrix = [[counts_map.get((xc, yc), 0) for xc in x_cats] for yc in y_cats]
            max_cnt = max((max(row) for row in matrix), default=1)
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "x_column": x_col,
                    "y_column": y_col,
                    "x_categories": x_cats,
                    "y_categories": y_cats,
                    "matrix": matrix,
                    "max_count": max_cnt,
                },
            }

        if chart_type == "pairplot":
            req_cols = [str(c) for c in encodings.get("columns", []) if str(c) in allowed_set][:5]
            color_col = (encodings.get("color") or {}).get("column")
            if len(req_cols) < 2:
                raise ValueError("Select 2 to 5 numeric columns for Pairplot Matrix.")

            has_color = bool(color_col and str(color_col) in allowed_set)
            sel_exprs = [f"TRY_CAST({quote_ident(c)} AS DOUBLE)" for c in req_cols]
            if has_color:
                sel_exprs.append(f"COALESCE(CAST({quote_ident(str(color_col))} AS VARCHAR), '(null)')")
            non_nulls = " AND ".join(f"TRY_CAST({quote_ident(c)} AS DOUBLE) IS NOT NULL" for c in req_cols)
            nn_clause = f"{' AND ' if where_sql else ' WHERE '}{non_nulls}"

            sample_rows = con.execute(
                f"""
                SELECT {', '.join(sel_exprs)}
                FROM {from_sql}{where_sql}{nn_clause}
                USING SAMPLE 600 ROWS (reservoir, 42)
                """,
                [*from_params, *where_params],
            ).fetchall()
            if total_points > 0 and not sample_rows:
                raise ValueError("Selected pairplot columns contain zero valid numeric rows.")

            domains: dict[str, list[float]] = {}
            for idx, cname in enumerate(req_cols):
                vals = [_safe_num(r[idx]) for r in sample_rows if r[idx] is not None]
                lo = min(vals) if vals else 0.0
                hi = max(vals) if vals else 1.0
                domains[cname] = [lo, hi if hi > lo else lo + 1.0]

            histograms: dict[str, list[int]] = {}
            for idx, cname in enumerate(req_cols):
                lo, hi = domains[cname]
                step = (hi - lo) / 12.0
                bins_c = [0] * 12
                for r in sample_rows:
                    v = _safe_num(r[idx])
                    if v is not None:
                        b = max(0, min(11, int((v - lo) / step)))
                        bins_c[b] += 1
                histograms[cname] = bins_c

            categories: list[str] = []
            if has_color:
                c_idx = len(req_cols)
                freq: dict[str, int] = {}
                for r in sample_rows:
                    lbl = str(r[c_idx])
                    freq[lbl] = freq.get(lbl, 0) + 1
                categories = [k for k, _ in sorted(freq.items(), key=lambda kv: kv[1], reverse=True)[:5]]

            corr_pairs: dict[str, float | None] = {}
            pair_exprs: list[str] = []
            pair_coords: list[tuple[int, int]] = []
            for i in range(len(req_cols)):
                for j in range(i + 1, len(req_cols)):
                    qi, qj = quote_ident(req_cols[i]), quote_ident(req_cols[j])
                    pair_exprs.append(f"CORR(TRY_CAST({qi} AS DOUBLE), TRY_CAST({qj} AS DOUBLE))")
                    pair_coords.append((i, j))
            if pair_exprs:
                corr_row = con.execute(
                    f"SELECT {', '.join(pair_exprs)} FROM {from_sql}{where_sql}",
                    [*from_params, *where_params],
                ).fetchone()
                for idx, (i, j) in enumerate(pair_coords):
                    r_v = _safe_num(corr_row[idx]) if corr_row else None
                    corr_pairs[f"{i}_{j}"] = r_v
                    corr_pairs[f"{j}_{i}"] = r_v

            records = [
                {
                    **{cname: _safe_num(r[idx]) for idx, cname in enumerate(req_cols)},
                    "__color": str(r[len(req_cols)]) if has_color else None,
                }
                for r in sample_rows
            ]

            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "columns": req_cols,
                    "color_column": str(color_col) if has_color else None,
                    "categories": categories,
                    "domains": domains,
                    "histograms": histograms,
                    "correlations": corr_pairs,
                    "rows": records,
                },
            }

        if chart_type == "parallel_coords":
            req_cols = [str(c) for c in encodings.get("columns", []) if str(c) in allowed_set][:6]
            color_col = (encodings.get("color") or {}).get("column")
            if len(req_cols) < 3:
                raise ValueError("Select at least 3 numeric columns for Parallel Coordinates.")

            has_color = bool(color_col and str(color_col) in allowed_set)
            sel_exprs = [f"TRY_CAST({quote_ident(c)} AS DOUBLE)" for c in req_cols]
            if has_color:
                sel_exprs.append(f"COALESCE(CAST({quote_ident(str(color_col))} AS VARCHAR), '(null)')")
            non_nulls = " AND ".join(f"TRY_CAST({quote_ident(c)} AS DOUBLE) IS NOT NULL" for c in req_cols)
            nn_clause = f"{' AND ' if where_sql else ' WHERE '}{non_nulls}"

            sample_rows = con.execute(
                f"""
                SELECT {', '.join(sel_exprs)}
                FROM {from_sql}{where_sql}{nn_clause}
                USING SAMPLE 280 ROWS (reservoir, 42)
                """,
                [*from_params, *where_params],
            ).fetchall()
            if total_points > 0 and not sample_rows:
                raise ValueError("Selected parallel coordinates columns contain zero valid numeric rows.")

            domains = {}
            for idx, cname in enumerate(req_cols):
                vals = [_safe_num(r[idx]) for r in sample_rows if r[idx] is not None]
                lo = min(vals) if vals else 0.0
                hi = max(vals) if vals else 1.0
                domains[cname] = [lo, hi if hi > lo else lo + 1.0]

            categories: list[str] = []
            if has_color:
                c_idx = len(req_cols)
                freq: dict[str, int] = {}
                for r in sample_rows:
                    lbl = str(r[c_idx])
                    freq[lbl] = freq.get(lbl, 0) + 1
                categories = [k for k, _ in sorted(freq.items(), key=lambda kv: kv[1], reverse=True)[:5]]

            lines = [
                {
                    "values": [_safe_num(r[idx]) for idx in range(len(req_cols))],
                    "category": str(r[len(req_cols)]) if has_color else None,
                }
                for r in sample_rows
            ]

            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "columns": req_cols,
                    "color_column": str(color_col) if has_color else None,
                    "categories": categories,
                    "domains": domains,
                    "lines": lines,
                },
            }

        if chart_type == "timeseries":
            x_col = str(encodings.get("x", {}).get("column", ""))
            y_col = str(encodings.get("y", {}).get("column", ""))
            if x_col not in allowed_set or y_col not in allowed_set:
                raise ValueError("Datetime X and Numeric Y columns are required.")
            qx, qy = quote_ident(x_col), quote_ident(y_col)
            nn = f"{' AND ' if where_sql else ' WHERE '}TRY_CAST({qx} AS TIMESTAMP) IS NOT NULL AND TRY_CAST({qy} AS DOUBLE) IS NOT NULL"
            span_row = con.execute(
                f"SELECT COUNT(*), EPOCH(MAX(TRY_CAST({qx} AS TIMESTAMP))) - EPOCH(MIN(TRY_CAST({qx} AS TIMESTAMP))) FROM {from_sql}{where_sql}{nn}",
                [*from_params, *where_params],
            ).fetchone()
            if total_points > 0 and int(span_row[0] or 0 if span_row else 0) == 0:
                raise ValueError(f"Time-series requires valid datetime '{x_col}' and numeric '{y_col}' values.")
            span_s = float(span_row[1] or 0) if span_row else 0.0
            trunc_unit = "month" if span_s > 86400 * 365 * 2 else ("week" if span_s > 86400 * 90 else ("day" if span_s > 86400 * 3 else "hour"))

            rows = con.execute(
                f"""
                SELECT DATE_TRUNC('{trunc_unit}', TRY_CAST({qx} AS TIMESTAMP)) AS bucket,
                       COUNT({qy}) AS cnt,
                       AVG(TRY_CAST({qy} AS DOUBLE)) AS mean_v,
                       APPROX_QUANTILE(TRY_CAST({qy} AS DOUBLE), [0.25, 0.50, 0.75]) AS qs
                FROM {from_sql}{where_sql}{nn}
                GROUP BY 1 ORDER BY 1 ASC LIMIT 180
                """,
                [*from_params, *where_params],
            ).fetchall()

            series = []
            for r in rows:
                qs = r[3] if isinstance(r[3], (list, tuple)) and len(r[3]) == 3 else [None, None, None]
                series.append(
                    {
                        "ts": str(r[0]),
                        "count": int(r[1]),
                        "mean": _safe_num(r[2]),
                        "p25": _safe_num(qs[0]),
                        "p50": _safe_num(qs[1]),
                        "p75": _safe_num(qs[2]),
                    }
                )
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"x_column": x_col, "y_column": y_col, "interval": trunc_unit, "series": series},
            }

        if chart_type == "qq":
            from scipy import stats as sp_stats

            col = str(encodings.get("x", {}).get("column", ""))
            if col not in allowed_set:
                raise ValueError(f"Unknown column '{col}'.")
            qcol = quote_ident(col)
            chk_qq = con.execute(
                f"SELECT COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND TRY_CAST({qcol} AS DOUBLE) IS NOT NULL) FROM {from_sql}{where_sql}",
                [*from_params, *where_params],
            ).fetchone()
            if total_points > 0 and int(chk_qq[0] or 0 if chk_qq else 0) == 0:
                raise ValueError(f"Column '{col}' contains zero valid numeric values for Q-Q plot.")
            probs = [round((i + 0.5) / 40.0, 4) for i in range(40)]
            row = con.execute(
                f"SELECT APPROX_QUANTILE(TRY_CAST({qcol} AS DOUBLE), ?) FROM {from_sql}{where_sql}",
                [probs, *from_params, *where_params],
            ).fetchone()
            emp = [_safe_num(v) for v in (row[0] if row and row[0] else [])]
            theo = [_safe_num(float(sp_stats.norm.ppf(p))) for p in probs]
            pts = [[t, e] for t, e in zip(theo, emp) if t is not None and e is not None]
            return {
                "chart_type": chart_type,
                "render_strategy": "vector",
                "total_points": total_points,
                "threshold_triggered": False,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"column": col, "points": pts},
            }

        raise ValueError(f"Unsupported chart_type '{chart_type}'.")
    finally:
        con.close()


def query_mosaic_cube(
    *,
    source: Path | pa.Table | None = None,
    parquet_path: Path | None = None,
    allowed_columns: list[str],
    active_brush: dict[str, Any] | None,
    views: list[dict[str, Any]],
) -> dict[str, Any]:
    """Execute linked Mosaic-style cross-filtering across multiple chart views."""
    t0 = time.perf_counter()
    resolved = source if source is not None else parquet_path
    if resolved is None:
        raise ValueError("Either source or parquet_path is required.")
    filters: list[dict[str, Any]] = []
    if active_brush and active_brush.get("column"):
        if "range" in active_brush:
            filters.append({"column": active_brush["column"], "op": "range", "value": active_brush["range"]})
        elif "values" in active_brush:
            filters.append({"column": active_brush["column"], "op": "in", "value": active_brush["values"]})

    allowed_set = set(allowed_columns)
    where_sql, where_params = _build_where_clause(filters, allowed_set)
    con = duckdb.connect(database=":memory:")
    results: dict[str, list[dict[str, Any]]] = {}
    try:
        from_sql, from_params = prepare_duckdb_source(con, resolved, "__wb_cube_src")
        valid_views: list[tuple[str, str]] = []
        for view in views:
            vid = str(view["view_id"])
            group_by = [str(c) for c in view.get("group_by", []) if str(c) in allowed_set]
            if not group_by:
                results[vid] = []
            else:
                valid_views.append((vid, group_by[0]))

        if len(valid_views) == 1:
            vid, gcol = valid_views[0]
            qg = quote_ident(gcol)
            rows = con.execute(
                f"""
                SELECT COALESCE(CAST({qg} AS VARCHAR), '(null)') AS key, COUNT(*) AS count
                FROM {from_sql}{where_sql}
                GROUP BY 1 ORDER BY 2 DESC LIMIT 16
                """,
                [*from_params, *where_params],
            ).fetchall()
            results[vid] = [{"key": str(r[0]), "count": int(r[1])} for r in rows]
        elif len(valid_views) > 1:
            # Batch multiple cube views into a single scan via GROUPING SETS
            m = len(valid_views)
            aliases = [f"k{i}" for i in range(m)]
            proj = [
                f"COALESCE(CAST({quote_ident(gcol)} AS VARCHAR), '(null)') AS k{i}"
                for i, (_, gcol) in enumerate(valid_views)
            ]
            gid_args = ", ".join(aliases)
            grouping_sets = ", ".join(f"({a})" for a in aliases)
            rows = con.execute(
                f"""
                SELECT GROUPING_ID({gid_args}) AS gid, {gid_args}, COUNT(*) AS count
                FROM (
                    SELECT {', '.join(proj)}
                    FROM {from_sql}{where_sql}
                ) sub
                GROUP BY GROUPING SETS ({grouping_sets})
                """,
                [*from_params, *where_params],
            ).fetchall()
            all_ones = (1 << m) - 1
            gid_to_idx = {all_ones ^ (1 << (m - 1 - i)): i for i in range(m)}
            buckets: list[list[dict[str, Any]]] = [[] for _ in range(m)]
            for row in rows:
                idx = gid_to_idx.get(int(row[0]))
                if idx is None:
                    continue
                buckets[idx].append({"key": str(row[1 + idx]), "count": int(row[-1])})
            for i, (vid, _) in enumerate(valid_views):
                buckets[i].sort(key=lambda item: item["count"], reverse=True)
                results[vid] = buckets[i][:16]
    finally:
        con.close()

    return {
        "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "views": results,
    }
