from __future__ import annotations

import math
import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
from scipy import stats as sp_stats
from sklearn.decomposition import PCA
from sklearn.feature_selection import mutual_info_classif, mutual_info_regression
from sklearn.preprocessing import StandardScaler
from statsmodels.stats.outliers_influence import variance_inflation_factor

from engine_core.profiling.sketches import quote_ident
from engine_core.storage.local_store import prepare_duckdb_source


def _clean_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else round(f, 6)
    except (TypeError, ValueError):
        return None


def run_hypothesis_test(
    *,
    source: Path | pa.Table | None = None,
    parquet_path: Path | None = None,
    allowed_columns: list[str],
    test: str,
    params: dict[str, Any],
) -> dict[str, Any]:
    t0 = time.perf_counter()
    resolved = source if source is not None else parquet_path
    if resolved is None:
        raise ValueError("Either source or parquet_path is required.")
    allowed_set = set(allowed_columns)
    alpha = float(params.get("alpha", 0.05))
    con = duckdb.connect(database=":memory:")

    try:
        from_sql, from_params = prepare_duckdb_source(con, resolved, "__wb_stats_src")
        if test in ("shapiro_wilk", "ks_normal", "anderson_darling"):
            col = str(params["value_column"])
            if col not in allowed_set:
                raise ValueError(f"Unknown column '{col}'.")
            qcol = quote_ident(col)
            rows = con.execute(
                f"SELECT CAST({qcol} AS DOUBLE) FROM {from_sql} WHERE {qcol} IS NOT NULL USING SAMPLE 5000 ROWS",
                [*from_params],
            ).fetchall()
            arr = np.array([float(r[0]) for r in rows], dtype=np.float64)
            if len(arr) < 8:
                raise ValueError("At least 8 non-null numeric observations are required.")

            if test == "shapiro_wilk":
                stat, pval = sp_stats.shapiro(arr)
                sig = bool(pval < alpha)
                interp = (
                    f"Rejects normality at α={alpha} (p={pval:.4g}); distribution departs from Gaussian."
                    if sig
                    else f"Does not reject normality at α={alpha} (p={pval:.4g})."
                )
            elif test == "ks_normal":
                z = (arr - arr.mean()) / (arr.std(ddof=1) or 1.0)
                stat, pval = sp_stats.kstest(z, "norm")
                sig = bool(pval < alpha)
                interp = (
                    f"KS test rejects standardized normality at α={alpha} (p={pval:.4g})."
                    if sig
                    else f"KS test consistent with normality at α={alpha} (p={pval:.4g})."
                )
            else:
                res = sp_stats.anderson(arr, dist="norm")
                stat = float(res.statistic)
                crit_5 = float(res.critical_values[2])
                pval = None
                sig = bool(stat > crit_5)
                interp = (
                    f"Anderson-Darling A²={stat:.4f} > 5% critical value ({crit_5:.4f}); rejects normality."
                    if sig
                    else f"Anderson-Darling A²={stat:.4f} <= 5% critical value ({crit_5:.4f}); consistent with normality."
                )

            return {
                "test": test,
                "statistic": _clean_float(stat),
                "p_value": _clean_float(pval),
                "significant": sig,
                "alpha": alpha,
                "effect_size": None,
                "interpretation": interp,
                "group_summaries": {
                    col: {
                        "n": int(len(arr)),
                        "mean": _clean_float(arr.mean()),
                        "std": _clean_float(arr.std(ddof=1)),
                        "median": _clean_float(np.median(arr)),
                    }
                },
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        if test in ("t_test_ind", "mann_whitney_u", "anova_oneway", "kruskal_wallis"):
            val_col = str(params["value_column"])
            grp_col = str(params["group_column"])
            if val_col not in allowed_set or grp_col not in allowed_set:
                raise ValueError("Both value_column and group_column are required.")
            qv, qg = quote_ident(val_col), quote_ident(grp_col)

            top_groups = con.execute(
                f"""
                SELECT CAST({qg} AS VARCHAR) AS g, COUNT(*) AS c
                FROM {from_sql}
                WHERE {qv} IS NOT NULL AND {qg} IS NOT NULL
                GROUP BY 1 ORDER BY 2 DESC LIMIT 8
                """,
                [*from_params],
            ).fetchall()
            group_names = [str(r[0]) for r in top_groups]

            if test in ("t_test_ind", "mann_whitney_u"):
                ga = str(params.get("group_a") or (group_names[0] if len(group_names) > 0 else ""))
                gb = str(params.get("group_b") or (group_names[1] if len(group_names) > 1 else ""))
                selected = [ga, gb]
            else:
                selected = group_names

            if len(selected) < 2:
                raise ValueError("Need at least 2 distinct non-null groups to run comparison test.")

            arrays: dict[str, np.ndarray] = {}
            summaries: dict[str, dict[str, Any]] = {}
            for g in selected:
                g_rows = con.execute(
                    f"""
                    SELECT CAST({qv} AS DOUBLE)
                    FROM {from_sql}
                    WHERE CAST({qg} AS VARCHAR) = ? AND {qv} IS NOT NULL
                    LIMIT 50000
                    """,
                    [*from_params, g],
                ).fetchall()
                arr = np.array([float(r[0]) for r in g_rows], dtype=np.float64)
                if len(arr) >= 2:
                    arrays[g] = arr
                    q1, med, q3 = np.percentile(arr, [25, 50, 75])
                    summaries[g] = {
                        "n": int(len(arr)),
                        "mean": _clean_float(arr.mean()),
                        "std": _clean_float(arr.std(ddof=1)),
                        "median": _clean_float(med),
                        "iqr": _clean_float(q3 - q1),
                    }

            valid_groups = list(arrays.values())
            if len(valid_groups) < 2:
                raise ValueError("Selected groups must each contain at least 2 observations.")

            effect = None
            if test == "t_test_ind":
                stat, pval = sp_stats.ttest_ind(valid_groups[0], valid_groups[1], equal_var=False)
                pooled_sd = math.sqrt(((valid_groups[0].var(ddof=1)) + (valid_groups[1].var(ddof=1))) / 2.0) or 1.0
                cohen_d = (valid_groups[0].mean() - valid_groups[1].mean()) / pooled_sd
                effect = {"name": "cohens_d", "value": _clean_float(cohen_d)}
            elif test == "mann_whitney_u":
                stat, pval = sp_stats.mannwhitneyu(valid_groups[0], valid_groups[1], alternative="two-sided")
                n1, n2 = len(valid_groups[0]), len(valid_groups[1])
                rb = 1.0 - (2.0 * float(stat)) / (n1 * n2)
                effect = {"name": "rank_biserial_r", "value": _clean_float(rb)}
            elif test == "anova_oneway":
                stat, pval = sp_stats.f_oneway(*valid_groups)
            else:
                stat, pval = sp_stats.kruskal(*valid_groups)

            sig = bool(pval < alpha)
            interp = (
                f"Statistically significant difference across groups at α={alpha} (p={pval:.4g})."
                if sig
                else f"No statistically significant difference at α={alpha} (p={pval:.4g})."
            )
            return {
                "test": test,
                "statistic": _clean_float(stat),
                "p_value": _clean_float(pval),
                "significant": sig,
                "alpha": alpha,
                "effect_size": effect,
                "interpretation": interp,
                "group_summaries": summaries,
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        if test in ("chi_square", "fisher_exact"):
            col_a = str(params["column_a"])
            col_b = str(params["column_b"])
            if col_a not in allowed_set or col_b not in allowed_set:
                raise ValueError("Two categorical columns are required.")
            qa, qb = quote_ident(col_a), quote_ident(col_b)
            ct_rows = con.execute(
                f"""
                SELECT CAST({qa} AS VARCHAR), CAST({qb} AS VARCHAR), COUNT(*)
                FROM {from_sql}
                WHERE {qa} IS NOT NULL AND {qb} IS NOT NULL
                GROUP BY 1, 2
                LIMIT 100
                """,
                [*from_params],
            ).fetchall()
            cats_a = sorted({str(r[0]) for r in ct_rows})[:10]
            cats_b = sorted({str(r[1]) for r in ct_rows})[:10]
            idx_a = {c: i for i, c in enumerate(cats_a)}
            idx_b = {c: j for j, c in enumerate(cats_b)}
            table = np.zeros((len(cats_a), len(cats_b)), dtype=np.int64)
            for ra, rb, cnt in ct_rows:
                if str(ra) in idx_a and str(rb) in idx_b:
                    table[idx_a[str(ra)], idx_b[str(rb)]] += int(cnt)

            if table.shape[0] < 2 or table.shape[1] < 2:
                raise ValueError("Contingency table requires at least a 2x2 matrix.")

            if test == "fisher_exact":
                table_2x2 = table[:2, :2]
                stat, pval = sp_stats.fisher_exact(table_2x2)
                cramer_v = None
            else:
                stat, pval, _, _ = sp_stats.chi2_contingency(table)
                n_total = int(table.sum())
                min_dim = min(table.shape) - 1
                cramer_v = math.sqrt(float(stat) / (n_total * min_dim)) if n_total > 0 and min_dim > 0 else 0.0

            sig = bool(pval < alpha)
            return {
                "test": test,
                "statistic": _clean_float(stat),
                "p_value": _clean_float(pval),
                "significant": sig,
                "alpha": alpha,
                "effect_size": {"name": "cramers_v", "value": _clean_float(cramer_v)} if cramer_v is not None else None,
                "interpretation": (
                    f"Significant association between '{col_a}' and '{col_b}' at α={alpha}."
                    if sig
                    else f"No significant association detected between '{col_a}' and '{col_b}' at α={alpha}."
                ),
                "group_summaries": {"contingency_shape": {"rows": table.shape[0], "cols": table.shape[1], "n": int(table.sum())}},
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        raise ValueError(f"Unsupported hypothesis test '{test}'.")
    finally:
        con.close()


def run_diagnostics(
    *,
    source: Path | pa.Table | None = None,
    parquet_path: Path | None = None,
    allowed_columns: list[str],
    kind: str,
    columns: list[str],
    target_column: str | None = None,
    n_components: int = 4,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    resolved = source if source is not None else parquet_path
    if resolved is None:
        raise ValueError("Either source or parquet_path is required.")
    allowed_set = set(allowed_columns)
    cols = [c for c in columns if c in allowed_set][:12]
    if len(cols) < 2:
        raise ValueError("Select at least 2 numeric columns.")

    con = duckdb.connect(database=":memory:")
    try:
        from_sql, from_params = prepare_duckdb_source(con, resolved, "__wb_diag_src")
        select_exprs = ", ".join(f"CAST({quote_ident(c)} AS DOUBLE)" for c in cols)
        not_nulls = " AND ".join(f"{quote_ident(c)} IS NOT NULL" for c in cols)

        if kind == "mutual_info":
            if not target_column or target_column not in allowed_set:
                raise ValueError("target_column is required for Mutual Information.")
            qtgt = quote_ident(target_column)
            rows = con.execute(
                f"SELECT {select_exprs}, CAST({qtgt} AS DOUBLE) FROM {from_sql} WHERE {not_nulls} AND {qtgt} IS NOT NULL LIMIT 25000",
                [*from_params],
            ).fetchall()
            if len(rows) < 20:
                raise ValueError("At least 20 complete rows are required.")
            mat = np.array(rows, dtype=np.float64)
            X, y = mat[:, :-1], mat[:, -1]
            is_discrete = len(np.unique(y)) <= 15
            scores = (
                mutual_info_classif(X, y.astype(int), random_state=42)
                if is_discrete
                else mutual_info_regression(X, y, random_state=42)
            )
            items = sorted(
                [{"column": c, "mi_score": _clean_float(s) or 0.0} for c, s in zip(cols, scores)],
                key=lambda x: x["mi_score"],
                reverse=True,
            )
            return {
                "kind": "mutual_info",
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"target": target_column, "task": "classification" if is_discrete else "regression", "scores": items},
            }

        rows = con.execute(
            f"SELECT {select_exprs} FROM {from_sql} WHERE {not_nulls} LIMIT 25000",
            [*from_params],
        ).fetchall()
        if len(rows) < 20:
            raise ValueError("At least 20 complete rows are required.")
        X = np.array(rows, dtype=np.float64)

        if kind == "vif":
            # Add intercept column for statsmodels VIF
            X_std = StandardScaler().fit_transform(X)
            X_with_const = np.column_stack([np.ones(X_std.shape[0]), X_std])
            vifs = []
            for idx, col_name in enumerate(cols):
                v = float(variance_inflation_factor(X_with_const, idx + 1))
                vifs.append(
                    {
                        "column": col_name,
                        "vif": _clean_float(v),
                        "severity": "critical" if (not math.isnan(v) and v >= 10) else ("warning" if (not math.isnan(v) and v >= 5) else "ok"),
                    }
                )
            vifs.sort(key=lambda x: x["vif"] or 0, reverse=True)
            return {
                "kind": "vif",
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {"items": vifs},
            }

        if kind == "pca":
            k = max(2, min(n_components, len(cols)))
            X_std = StandardScaler().fit_transform(X)
            pca = PCA(n_components=k, random_state=42)
            coords = pca.fit_transform(X_std)
            # Sample up to 1,500 points for interactive browser scatter
            step = max(1, len(coords) // 1500)
            sampled = coords[::step][:1500]
            return {
                "kind": "pca",
                "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "data": {
                    "columns": cols,
                    "explained_variance_ratio": [round(float(x), 5) for x in pca.explained_variance_ratio_],
                    "cumulative_variance": [round(float(x), 5) for x in np.cumsum(pca.explained_variance_ratio_)],
                    "loadings": [
                        {
                            "component": f"PC{i + 1}",
                            "weights": {col_name: round(float(w), 4) for col_name, w in zip(cols, comp)},
                        }
                        for i, comp in enumerate(pca.components_)
                    ],
                    "projection_2d": [[round(float(p[0]), 4), round(float(p[1]), 4)] for p in sampled],
                },
            }

        raise ValueError(f"Unsupported diagnostics kind '{kind}'.")
    finally:
        con.close()
