from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import duckdb

NUMERIC_PHYSICAL_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "INT",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
    "REAL",
)

INTEGER_PHYSICAL_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "INT",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
)

DATETIME_PHYSICAL_PREFIXES = ("DATE", "TIME", "TIMESTAMP")
GEO_COLUMN_HINTS = ("lat", "latitude", "lon", "lng", "longitude", "geo", "zip", "postal")
TARGET_NAME_HINTS = {
    "target",
    "label",
    "class",
    "y",
    "is_fraud",
    "is_flagged",
    "churn",
    "outcome",
    "default",
}
ID_NAME_EXACT = {"id", "uuid", "guid", "row_id", "record_id"}


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def classify_logical_type(
    col_name: str,
    physical_type: str,
    unique_est: int,
    row_count: int,
) -> str:
    upper = physical_type.upper()
    lower_name = col_name.lower()

    if any(upper.startswith(p) for p in DATETIME_PHYSICAL_PREFIXES):
        return "datetime"
    if upper == "BOOLEAN":
        return "categorical"
    if any(upper.startswith(p) for p in NUMERIC_PHYSICAL_PREFIXES):
        if any(
            h == lower_name or lower_name.endswith(f"_{h}")
            for h in ("lat", "latitude", "lon", "lng", "longitude")
        ):
            return "geo"
        is_int = any(upper.startswith(p) for p in INTEGER_PHYSICAL_PREFIXES)
        if row_count >= 50 and ((is_int and 2 <= unique_est <= 10) or unique_est == 2):
            return "categorical"
        return "numeric"
    if any(h in lower_name for h in GEO_COLUMN_HINTS) and unique_est < max(500, row_count * 0.25):
        return "geo"
    if row_count == 0 or unique_est <= min(250, max(20, int(row_count * 0.05))):
        return "categorical"
    return "text"


def infer_semantic_role(
    col_name: str,
    physical_type: str,
    logical_type: str,
    unique_est: int,
    unique_pct: float,
    row_count: int,
) -> str:
    lower = col_name.lower()
    upper = physical_type.upper()
    is_int = any(upper.startswith(p) for p in INTEGER_PHYSICAL_PREFIXES)

    if lower in TARGET_NAME_HINTS and unique_est <= 25:
        return "target"
    if row_count >= 50 and unique_pct >= 0.98:
        if lower in ID_NAME_EXACT or lower.endswith("_id") or lower.endswith("id"):
            if is_int or logical_type in ("text", "categorical"):
                return "id"
        if is_int and unique_est >= row_count * 0.99:
            return "id"
    return "feature"


def _safe_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else round(f, 6)
    except (TypeError, ValueError):
        return None


def _compute_numeric_histogram(
    con: duckdb.DuckDBPyConnection,
    parquet_str: str,
    col_name: str,
    min_val: float,
    max_val: float,
    bins: int = 16,
) -> dict[str, Any]:
    qcol = quote_ident(col_name)
    if max_val <= min_val:
        count_row = con.execute(
            f"SELECT COUNT({qcol}) FROM read_parquet(?)",
            [parquet_str],
        ).fetchone()
        cnt = int(count_row[0]) if count_row else 0
        return {"kind": "numeric", "edges": [min_val, max_val], "counts": [cnt]}

    step = (max_val - min_val) / bins
    edges = [round(min_val + i * step, 6) for i in range(bins + 1)]
    rows = con.execute(
        f"""
        SELECT
            LEAST(GREATEST(CAST(FLOOR((CAST({qcol} AS DOUBLE) - ?) / ?) AS INTEGER), 0), ?) AS bucket,
            COUNT(*) AS cnt
        FROM read_parquet(?)
        WHERE {qcol} IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """,
        [min_val, step, bins - 1, parquet_str],
    ).fetchall()

    counts = [0] * bins
    for bucket_idx, cnt in rows:
        if bucket_idx is not None:
            idx = max(0, min(bins - 1, int(bucket_idx)))
            counts[idx] += int(cnt)
    return {"kind": "numeric", "edges": edges, "counts": counts}


def _compute_categorical_histogram(
    con: duckdb.DuckDBPyConnection,
    parquet_str: str,
    col_name: str,
    top_k: int = 8,
) -> dict[str, Any]:
    qcol = quote_ident(col_name)
    rows = con.execute(
        f"""
        SELECT CAST({qcol} AS VARCHAR) AS lbl, COUNT(*) AS cnt
        FROM read_parquet(?)
        WHERE {qcol} IS NOT NULL
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT ?
        """,
        [parquet_str, top_k],
    ).fetchall()
    return {
        "kind": "categorical",
        "labels": [str(r[0])[:32] for r in rows],
        "counts": [int(r[1]) for r in rows],
    }


def compute_streaming_profile(parquet_path: Path) -> dict[str, Any]:
    """Compute streaming column sketches, histograms, semantic roles, and health alerts via DuckDB."""
    parquet_str = str(parquet_path)
    con = duckdb.connect(database=":memory:")
    try:
        desc_rows = con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [parquet_str],
        ).fetchall()
        schema_cols = [(str(r[0]), str(r[1])) for r in desc_rows]

        total_row = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [parquet_str],
        ).fetchone()
        row_count = int(total_row[0]) if total_row else 0

        if not schema_cols:
            return {"row_count": row_count, "column_count": 0, "columns": [], "alerts": []}

        raw_stats: dict[str, dict[str, Any]] = {}
        chunk_size = 20
        for i in range(0, len(schema_cols), chunk_size):
            chunk = schema_cols[i : i + chunk_size]
            select_exprs: list[str] = []
            for idx, (col_name, phys_type) in enumerate(chunk):
                qcol = quote_ident(col_name)
                alias_prefix = f"c{idx}"
                select_exprs.append(f"COUNT({qcol}) AS {alias_prefix}_nn")
                select_exprs.append(f"APPROX_COUNT_DISTINCT({qcol}) AS {alias_prefix}_uniq")
                select_exprs.append(f"CAST(MIN({qcol}) AS VARCHAR) AS {alias_prefix}_min_s")
                select_exprs.append(f"CAST(MAX({qcol}) AS VARCHAR) AS {alias_prefix}_max_s")

                upper = phys_type.upper()
                is_num = any(upper.startswith(p) for p in NUMERIC_PHYSICAL_PREFIXES)
                if is_num:
                    select_exprs.append(f"CAST(MIN({qcol}) AS DOUBLE) AS {alias_prefix}_min_d")
                    select_exprs.append(f"CAST(MAX({qcol}) AS DOUBLE) AS {alias_prefix}_max_d")
                    select_exprs.append(f"AVG(CAST({qcol} AS DOUBLE)) AS {alias_prefix}_mean")
                    select_exprs.append(f"STDDEV_SAMP(CAST({qcol} AS DOUBLE)) AS {alias_prefix}_std")
                    select_exprs.append(f"SKEWNESS(CAST({qcol} AS DOUBLE)) AS {alias_prefix}_skew")
                    select_exprs.append(f"KURTOSIS(CAST({qcol} AS DOUBLE)) AS {alias_prefix}_kurt")
                    select_exprs.append(
                        f"APPROX_QUANTILE(CAST({qcol} AS DOUBLE), [0.25, 0.50, 0.75]) AS {alias_prefix}_qs"
                    )

            sql = f"SELECT {', '.join(select_exprs)} FROM read_parquet(?)"
            cur = con.execute(sql, [parquet_str])
            col_names_out = [d[0] for d in cur.description]
            values_out = cur.fetchone()
            row_map = dict(zip(col_names_out, values_out or ()))

            for idx, (col_name, phys_type) in enumerate(chunk):
                ap = f"c{idx}"
                raw_stats[col_name] = {
                    "physical_type": phys_type,
                    "non_null": int(row_map.get(f"{ap}_nn") or 0),
                    "unique_est": int(row_map.get(f"{ap}_uniq") or 0),
                    "min_display": row_map.get(f"{ap}_min_s"),
                    "max_display": row_map.get(f"{ap}_max_s"),
                    "min_d": _safe_float(row_map.get(f"{ap}_min_d")),
                    "max_d": _safe_float(row_map.get(f"{ap}_max_d")),
                    "mean": _safe_float(row_map.get(f"{ap}_mean")),
                    "std": _safe_float(row_map.get(f"{ap}_std")),
                    "skewness": _safe_float(row_map.get(f"{ap}_skew")),
                    "kurtosis": _safe_float(row_map.get(f"{ap}_kurt")),
                    "qs": row_map.get(f"{ap}_qs"),
                }

        columns_out: list[dict[str, Any]] = []
        alerts: list[dict[str, Any]] = []

        for col_name, phys_type in schema_cols:
            st = raw_stats[col_name]
            non_null = st["non_null"]
            null_count = max(0, row_count - non_null)
            null_pct = round((null_count / row_count), 4) if row_count > 0 else 0.0
            unique_est = min(st["unique_est"], non_null) if non_null > 0 else 0
            unique_pct = round((unique_est / non_null), 4) if non_null > 0 else 0.0
            logical_type = classify_logical_type(col_name, phys_type, unique_est, row_count)
            semantic_role = infer_semantic_role(
                col_name, phys_type, logical_type, unique_est, unique_pct, row_count
            )

            is_num_phys = any(phys_type.upper().startswith(p) for p in NUMERIC_PHYSICAL_PREFIXES)
            qs = st["qs"] if isinstance(st["qs"], (list, tuple)) and len(st["qs"]) == 3 else None
            p25 = _safe_float(qs[0]) if qs else None
            p50 = _safe_float(qs[1]) if qs else None
            p75 = _safe_float(qs[2]) if qs else None
            iqr = round(p75 - p25, 6) if (p25 is not None and p75 is not None) else None

            if logical_type == "numeric" and st["min_d"] is not None and st["max_d"] is not None and non_null > 0:
                histogram = _compute_numeric_histogram(
                    con, parquet_str, col_name, st["min_d"], st["max_d"], bins=16
                )
            else:
                histogram = _compute_categorical_histogram(con, parquet_str, col_name, top_k=8)

            inferred_format = None
            if "usd" in col_name.lower() or "price" in col_name.lower() or "amount" in col_name.lower():
                if is_num_phys:
                    inferred_format = "currency_usd"
            elif logical_type == "datetime":
                inferred_format = "iso_timestamp"

            columns_out.append(
                {
                    "name": col_name,
                    "logical_type": logical_type,
                    "semantic_role": semantic_role,
                    "type_override": None,
                    "physical_type": phys_type.lower(),
                    "inferred_format": inferred_format,
                    "null_count": null_count,
                    "null_pct": null_pct,
                    "unique_est": unique_est,
                    "unique_pct": unique_pct,
                    "min_display": st["min_display"],
                    "max_display": st["max_display"],
                    "moments": {
                        "mean": st["mean"],
                        "std": st["std"],
                        "skewness": st["skewness"],
                        "kurtosis": st["kurtosis"],
                    },
                    "quantiles": {
                        "min": st["min_d"] if is_num_phys else st["min_display"],
                        "p25": p25,
                        "p50": p50,
                        "p75": p75,
                        "max": st["max_d"] if is_num_phys else st["max_display"],
                        "iqr": iqr,
                    },
                    "histogram": histogram,
                }
            )

            if null_pct >= 0.30:
                alerts.append(
                    {
                        "code": "HIGH_MISSINGNESS",
                        "severity": "critical" if null_pct >= 0.80 else "warning",
                        "column": col_name,
                        "metric": round(null_pct * 100, 1),
                        "message": f"{null_pct * 100:.1f}% missing values detected.",
                    }
                )
            if non_null > 0 and unique_est <= 1:
                alerts.append(
                    {
                        "code": "CONSTANT_COLUMN",
                        "severity": "warning",
                        "column": col_name,
                        "metric": unique_est,
                        "message": "Constant or zero-variance column carries no predictive signal.",
                    }
                )
            if logical_type in ("categorical", "text") and row_count >= 100 and unique_pct >= 0.90:
                alerts.append(
                    {
                        "code": "HIGH_CARDINALITY",
                        "severity": "info",
                        "column": col_name,
                        "metric": round(unique_pct * 100, 1),
                        "message": f"High cardinality ({unique_pct * 100:.1f}% unique); treat as identifier or hash.",
                    }
                )
            if logical_type == "numeric" and st["skewness"] is not None and abs(st["skewness"]) >= 2.0:
                alerts.append(
                    {
                        "code": "HIGH_SKEWNESS",
                        "severity": "warning",
                        "column": col_name,
                        "metric": round(st["skewness"], 2),
                        "message": f"Skewed distribution (skew={st['skewness']:.2f}); consider Log or Yeo-Johnson.",
                    }
                )

        return {
            "row_count": row_count,
            "column_count": len(columns_out),
            "columns": columns_out,
            "alerts": alerts,
        }
    finally:
        con.close()


def apply_schema_overrides(
    parquet_path: Path,
    report: dict[str, Any],
    overrides: dict[str, dict[str, str | None]],
) -> dict[str, Any]:
    """Apply manual logical_type and semantic_role overrides to a dataset health report."""
    parquet_str = str(parquet_path)
    con = duckdb.connect(database=":memory:")
    try:
        updated_cols: list[dict[str, Any]] = []
        for col in report.get("columns", []):
            cname = col["name"]
            ov = overrides.get(cname)
            if not ov:
                updated_cols.append(col)
                continue

            new_col = {**col}
            if ov.get("semantic_role") in ("feature", "target", "id", "ignore"):
                new_col["semantic_role"] = ov["semantic_role"]

            new_type = ov.get("logical_type")
            if new_type in ("numeric", "categorical", "datetime", "text", "geo", "boolean"):
                mapped_type = "categorical" if new_type == "boolean" else new_type
                if mapped_type != new_col["logical_type"]:
                    new_col["logical_type"] = mapped_type
                    new_col["type_override"] = new_type
                    qcol = quote_ident(cname)
                    if mapped_type == "numeric":
                        try:
                            row = con.execute(
                                f"""
                                SELECT MIN(TRY_CAST({qcol} AS DOUBLE)),
                                       MAX(TRY_CAST({qcol} AS DOUBLE)),
                                       AVG(TRY_CAST({qcol} AS DOUBLE)),
                                       STDDEV_SAMP(TRY_CAST({qcol} AS DOUBLE)),
                                       SKEWNESS(TRY_CAST({qcol} AS DOUBLE)),
                                       KURTOSIS(TRY_CAST({qcol} AS DOUBLE)),
                                       APPROX_QUANTILE(TRY_CAST({qcol} AS DOUBLE), [0.25, 0.5, 0.75])
                                FROM read_parquet(?)
                                """,
                                [parquet_str],
                            ).fetchone()
                            if row and row[0] is not None and row[1] is not None:
                                lo, hi = float(row[0]), float(row[1])
                                qs = row[6] if isinstance(row[6], (list, tuple)) and len(row[6]) == 3 else [None, None, None]
                                p25, p50, p75 = _safe_float(qs[0]), _safe_float(qs[1]), _safe_float(qs[2])
                                new_col["moments"] = {
                                    "mean": _safe_float(row[2]),
                                    "std": _safe_float(row[3]),
                                    "skewness": _safe_float(row[4]),
                                    "kurtosis": _safe_float(row[5]),
                                }
                                new_col["quantiles"] = {
                                    "min": _safe_float(lo),
                                    "p25": p25,
                                    "p50": p50,
                                    "p75": p75,
                                    "max": _safe_float(hi),
                                    "iqr": round(p75 - p25, 6) if (p25 is not None and p75 is not None) else None,
                                }
                                new_col["histogram"] = _compute_numeric_histogram(
                                    con, parquet_str, cname, lo, hi, bins=16
                                )
                        except Exception:
                            pass
                    else:
                        new_col["histogram"] = _compute_categorical_histogram(
                            con, parquet_str, cname, top_k=8
                        )

            updated_cols.append(new_col)

        return {**report, "columns": updated_cols}
    finally:
        con.close()
