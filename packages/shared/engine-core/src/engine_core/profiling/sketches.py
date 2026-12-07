from __future__ import annotations

import math
import time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from engine_core.storage.local_store import prepare_duckdb_source, read_source_row_count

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
STRING_PHYSICAL_PREFIXES = ("VARCHAR", "TEXT", "STRING", "CHAR", "UTF8")
SENTINEL_TOKENS = (
    "unknown",
    "error",
    "n/a",
    "na",
    "#n/a",
    "#value!",
    "not available",
    "not applicable",
    "nil",
    "tbd",
    "none",
    "null",
    "nan",
    "missing",
    "-",
    "--",
    "?",
    "",
)
_SENTINEL_SQL_LIST = ", ".join(f"'{t}'" for t in SENTINEL_TOKENS)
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
    from_sql: str,
    from_params: list[Any],
    col_name: str,
    min_val: float,
    max_val: float,
    bins: int = 16,
) -> dict[str, Any]:
    qcol = quote_ident(col_name)
    if max_val <= min_val:
        count_row = con.execute(
            f"SELECT COUNT({qcol}) FROM {from_sql}",
            [*from_params],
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
        FROM {from_sql}
        WHERE {qcol} IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """,
        [min_val, step, bins - 1, *from_params],
    ).fetchall()

    counts = [0] * bins
    for bucket_idx, cnt in rows:
        if bucket_idx is not None:
            idx = max(0, min(bins - 1, int(bucket_idx)))
            counts[idx] += int(cnt)
    return {"kind": "numeric", "edges": edges, "counts": counts}


def _compute_categorical_histogram(
    con: duckdb.DuckDBPyConnection,
    from_sql: str,
    from_params: list[Any],
    col_name: str,
    top_k: int = 8,
) -> dict[str, Any]:
    qcol = quote_ident(col_name)
    rows = con.execute(
        f"""
        SELECT CAST({qcol} AS VARCHAR) AS lbl, COUNT(*) AS cnt
        FROM {from_sql}
        WHERE {qcol} IS NOT NULL
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT ?
        """,
        [*from_params, top_k],
    ).fetchall()
    return {
        "kind": "categorical",
        "labels": [str(r[0])[:32] for r in rows],
        "counts": [int(r[1]) for r in rows],
    }


def _compute_numeric_histograms_batch(
    con: duckdb.DuckDBPyConnection,
    from_sql: str,
    from_params: list[Any],
    specs: list[tuple[str, float, float]],
    bins: int = 16,
) -> dict[str, dict[str, Any]]:
    """Compute numeric histograms for multiple columns in a single scan via GROUPING SETS."""
    out: dict[str, dict[str, Any]] = {}
    multi_specs: list[tuple[str, float, float, float, list[float]]] = []

    for col_name, min_val, max_val in specs:
        if max_val <= min_val:
            qcol = quote_ident(col_name)
            count_row = con.execute(
                f"SELECT COUNT({qcol}) FROM {from_sql}",
                [*from_params],
            ).fetchone()
            cnt = int(count_row[0]) if count_row else 0
            out[col_name] = {"kind": "numeric", "edges": [min_val, max_val], "counts": [cnt]}
        else:
            step = (max_val - min_val) / bins
            edges = [round(min_val + i * step, 6) for i in range(bins + 1)]
            multi_specs.append((col_name, min_val, max_val, step, edges))

    chunk_size = 8
    for i in range(0, len(multi_specs), chunk_size):
        chunk = multi_specs[i : i + chunk_size]
        if len(chunk) == 1:
            col_name, min_val, _, step, edges = chunk[0]
            out[col_name] = _compute_numeric_histogram(con, from_sql, from_params, col_name, min_val, min_val + step * bins, bins)
            out[col_name]["edges"] = edges
            continue

        m = len(chunk)
        aliases = [f"b{k}" for k in range(m)]
        case_exprs: list[str] = []
        params: list[Any] = []
        for k, (col_name, min_val, _, step, _) in enumerate(chunk):
            qcol = quote_ident(col_name)
            case_exprs.append(
                f"CASE WHEN {qcol} IS NOT NULL THEN LEAST(GREATEST(CAST(FLOOR((CAST({qcol} AS DOUBLE) - ?) / ?) AS INTEGER), 0), ?) END AS b{k}"
            )
            params.extend([min_val, step, bins - 1])

        params.extend(from_params)
        gid_args = ", ".join(aliases)
        grouping_sets = ", ".join(f"({a})" for a in aliases)
        sql = f"""
            SELECT GROUPING_ID({gid_args}) AS gid, {', '.join(aliases)}, COUNT(*) AS cnt
            FROM (
                SELECT {', '.join(case_exprs)}
                FROM {from_sql}
            ) sub
            GROUP BY GROUPING SETS ({grouping_sets})
        """
        rows = con.execute(sql, params).fetchall()
        all_ones = (1 << m) - 1
        gid_to_idx = {all_ones ^ (1 << (m - 1 - k)): k for k in range(m)}
        counts_by_col = [[0] * bins for _ in range(m)]

        for row in rows:
            gid = int(row[0])
            col_idx = gid_to_idx.get(gid)
            if col_idx is None:
                continue
            b_val = row[1 + col_idx]
            if b_val is None:
                continue
            b_idx = max(0, min(bins - 1, int(b_val)))
            counts_by_col[col_idx][b_idx] += int(row[-1])

        for k, (col_name, _, _, _, edges) in enumerate(chunk):
            out[col_name] = {"kind": "numeric", "edges": edges, "counts": counts_by_col[k]}

    return out


def _detect_sentinels_and_polluted_type(
    con: duckdb.DuckDBPyConnection,
    from_sql: str,
    from_params: list[Any],
    col_name: str,
    row_count: int,
) -> tuple[list[dict[str, Any]], str | None]:
    """Scan a string column via parse-failure discovery + dictionary matching for suspected sentinels."""
    if row_count <= 0:
        return [], None

    qcol = quote_ident(col_name)
    trimmed_expr = f"TRIM(CAST({qcol} AS VARCHAR))"
    num_valid_cond = (
        f"(TRY_CAST({trimmed_expr} AS DOUBLE) IS NOT NULL "
        f"AND ISFINITE(TRY_CAST({trimmed_expr} AS DOUBLE)))"
    )
    dt_valid_cond = (
        f"(TRY_CAST({trimmed_expr} AS TIMESTAMP) IS NOT NULL "
        f"OR TRY_CAST({trimmed_expr} AS DATE) IS NOT NULL)"
    )
    non_dict_non_empty = f"({trimmed_expr} != '' AND LOWER({trimmed_expr}) NOT IN ({_SENTINEL_SQL_LIST}))"

    summary_sql = f"""
        SELECT
            COUNT(*) AS nn,
            COALESCE(SUM(CASE WHEN {num_valid_cond} THEN 1 ELSE 0 END), 0) AS num_all,
            COALESCE(SUM(CASE WHEN {dt_valid_cond} THEN 1 ELSE 0 END), 0) AS dt_all,
            COALESCE(SUM(CASE WHEN LOWER({trimmed_expr}) IN ({_SENTINEL_SQL_LIST}) THEN 1 ELSE 0 END), 0) AS dict_cnt,
            COALESCE(SUM(CASE WHEN {non_dict_non_empty} THEN 1 ELSE 0 END), 0) AS rem_cnt,
            COALESCE(SUM(CASE WHEN {non_dict_non_empty} AND {num_valid_cond} THEN 1 ELSE 0 END), 0) AS rem_num_ok,
            COALESCE(SUM(CASE WHEN {non_dict_non_empty} AND {dt_valid_cond} THEN 1 ELSE 0 END), 0) AS rem_dt_ok
        FROM {from_sql}
        WHERE {qcol} IS NOT NULL
    """
    summary = con.execute(summary_sql, [*from_params]).fetchone()
    if not summary or int(summary[0] or 0) == 0:
        return [], None

    nn = int(summary[0])
    num_all = int(summary[1] or 0)
    dt_all = int(summary[2] or 0)
    dict_cnt = int(summary[3] or 0)
    rem_cnt = int(summary[4] or 0)
    rem_num_ok = int(summary[5] or 0)
    rem_dt_ok = int(summary[6] or 0)

    polluted_target_type: str | None = None
    fetch_sql: str | None = None

    if num_all / nn >= 0.85 and num_all < nn:
        # Tier 1: Parse-failure discovery on numeric-like string column
        polluted_target_type = "numeric"
        fetch_sql = f"""
            SELECT {trimmed_expr} AS tok, COUNT(*) AS cnt
            FROM {from_sql}
            WHERE {qcol} IS NOT NULL AND NOT {num_valid_cond}
            GROUP BY {trimmed_expr}
            ORDER BY cnt DESC, tok ASC
            LIMIT 15
        """
    elif dt_all / nn >= 0.85 and dt_all < nn:
        # Tier 1b: Parse-failure discovery on datetime-like string column
        polluted_target_type = "datetime"
        fetch_sql = f"""
            SELECT {trimmed_expr} AS tok, COUNT(*) AS cnt
            FROM {from_sql}
            WHERE {qcol} IS NOT NULL AND NOT {dt_valid_cond}
            GROUP BY {trimmed_expr}
            ORDER BY cnt DESC, tok ASC
            LIMIT 15
        """
    elif dict_cnt > 0:
        # Tier 2: Dictionary sentinel hits (also check remaining non-sentinel values for polluted type)
        if rem_cnt > 0:
            if rem_num_ok / rem_cnt >= 0.85:
                polluted_target_type = "numeric"
                fetch_sql = f"""
                    SELECT {trimmed_expr} AS tok, COUNT(*) AS cnt
                    FROM {from_sql}
                    WHERE {qcol} IS NOT NULL AND NOT {num_valid_cond}
                    GROUP BY {trimmed_expr}
                    ORDER BY cnt DESC, tok ASC
                    LIMIT 15
                """
            elif rem_dt_ok / rem_cnt >= 0.85:
                polluted_target_type = "datetime"
                fetch_sql = f"""
                    SELECT {trimmed_expr} AS tok, COUNT(*) AS cnt
                    FROM {from_sql}
                    WHERE {qcol} IS NOT NULL AND NOT {dt_valid_cond}
                    GROUP BY {trimmed_expr}
                    ORDER BY cnt DESC, tok ASC
                    LIMIT 15
                """
        if fetch_sql is None:
            fetch_sql = f"""
                SELECT {trimmed_expr} AS tok, COUNT(*) AS cnt
                FROM {from_sql}
                WHERE {qcol} IS NOT NULL
                  AND LOWER({trimmed_expr}) IN ({_SENTINEL_SQL_LIST})
                GROUP BY {trimmed_expr}
                ORDER BY cnt DESC, tok ASC
                LIMIT 25
            """

    if fetch_sql is None:
        return [], None

    rows = con.execute(fetch_sql, [*from_params]).fetchall()
    suspected_sentinels = [
        {
            "token": str(tok),
            "count": int(cnt),
            "pct": round(int(cnt) / row_count, 4),
        }
        for tok, cnt in rows
        if tok is not None and int(cnt) > 0
    ]
    if not suspected_sentinels:
        return [], None

    return suspected_sentinels, polluted_target_type


def preview_sentinel_matches(
    source: Path | pa.Table,
    *,
    columns: list[str],
    tokens: list[str],
    case_insensitive: bool = True,
    trim_whitespace: bool = True,
) -> dict[str, Any]:
    """Compute zero-copy DuckDB match counts per column & per token for candidate sentinel values."""
    t0 = time.perf_counter()
    total_rows = read_source_row_count(source)
    con = duckdb.connect(database=":memory:")
    try:
        from_sql, from_params = prepare_duckdb_source(con, source, "__wb_sentinel_prev")
        desc_rows = con.execute(
            f"DESCRIBE SELECT * FROM {from_sql}",
            [*from_params],
        ).fetchall()
        phys_by_col = {
            str(r[0]): str(r[1]) for r in desc_rows if str(r[0]) != "__split"
        }

        target_cols = [c for c in dict.fromkeys(columns) if c in phys_by_col]
        raw_tokens = [str(t) for t in dict.fromkeys(tokens) if t is not None]

        cols_out: dict[str, Any] = {}
        for col_name in target_cols:
            if not raw_tokens or total_rows <= 0:
                cols_out[col_name] = {
                    "matched_rows": 0,
                    "matched_pct": 0.0,
                    "per_token": {
                        t: {"count": 0, "pct": 0.0} for t in raw_tokens
                    },
                }
                continue

            qcol = quote_ident(col_name)
            phys = phys_by_col[col_name].upper()
            is_num = any(phys.startswith(p) for p in NUMERIC_PHYSICAL_PREFIXES)

            if is_num:
                parsed_toks: list[tuple[str, float | None]] = []
                valid_nums: list[float] = []
                for tok in raw_tokens:
                    s = tok.strip() if trim_whitespace else tok
                    num_val: float | None = None
                    if s != "":
                        try:
                            f = float(s)
                            if math.isfinite(f):
                                num_val = f
                                valid_nums.append(f)
                        except (TypeError, ValueError):
                            num_val = None
                    parsed_toks.append((tok, num_val))

                uniq_nums = list(dict.fromkeys(valid_nums))
                if not uniq_nums:
                    cols_out[col_name] = {
                        "matched_rows": 0,
                        "matched_pct": 0.0,
                        "per_token": {
                            tok: {"count": 0, "pct": 0.0} for tok in raw_tokens
                        },
                    }
                    continue

                placeholders = ", ".join(["?"] * len(uniq_nums))
                select_parts = [
                    f"COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND CAST({qcol} AS DOUBLE) IN ({placeholders})) AS total_matched"
                ]
                bind_params: list[Any] = [*uniq_nums]
                num_tok_indices: list[tuple[int, str]] = []
                for idx, (tok, num_val) in enumerate(parsed_toks):
                    if num_val is not None:
                        select_parts.append(
                            f"COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND CAST({qcol} AS DOUBLE) = ?) AS t_{idx}"
                        )
                        bind_params.append(num_val)
                        num_tok_indices.append((idx, tok))

                sql = f"SELECT {', '.join(select_parts)} FROM {from_sql}"
                row = con.execute(sql, [*bind_params, *from_params]).fetchone()
                matched_rows = int(row[0] or 0) if row else 0
                per_token: dict[str, dict[str, Any]] = {
                    tok: {"count": 0, "pct": 0.0} for tok in raw_tokens
                }
                if row:
                    for pos, (_, tok) in enumerate(num_tok_indices, start=1):
                        cnt = int(row[pos] or 0)
                        per_token[tok] = {
                            "count": cnt,
                            "pct": round(cnt / total_rows, 4),
                        }
                cols_out[col_name] = {
                    "matched_rows": matched_rows,
                    "matched_pct": round(matched_rows / total_rows, 4),
                    "per_token": per_token,
                }
            else:
                base_expr = (
                    f"TRIM(CAST({qcol} AS VARCHAR))"
                    if trim_whitespace
                    else f"CAST({qcol} AS VARCHAR)"
                )
                cmp_expr = f"LOWER({base_expr})" if case_insensitive else base_expr

                norm_targets: list[tuple[str, str]] = []
                for tok in raw_tokens:
                    t_cmp = tok.strip() if trim_whitespace else tok
                    if case_insensitive:
                        t_cmp = t_cmp.lower()
                    norm_targets.append((tok, t_cmp))

                uniq_cmp = list(dict.fromkeys(t_cmp for _, t_cmp in norm_targets))
                placeholders = ", ".join(["?"] * len(uniq_cmp))
                select_parts = [
                    f"COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND {cmp_expr} IN ({placeholders})) AS total_matched"
                ]
                bind_params = [*uniq_cmp]
                for idx, (_, t_cmp) in enumerate(norm_targets):
                    select_parts.append(
                        f"COUNT(*) FILTER (WHERE {qcol} IS NOT NULL AND {cmp_expr} = ?) AS t_{idx}"
                    )
                    bind_params.append(t_cmp)

                sql = f"SELECT {', '.join(select_parts)} FROM {from_sql}"
                row = con.execute(sql, [*bind_params, *from_params]).fetchone()
                matched_rows = int(row[0] or 0) if row else 0
                per_token = {}
                for idx, (tok, _) in enumerate(norm_targets):
                    cnt = int(row[1 + idx] or 0) if row else 0
                    per_token[tok] = {
                        "count": cnt,
                        "pct": round(cnt / total_rows, 4),
                    }
                cols_out[col_name] = {
                    "matched_rows": matched_rows,
                    "matched_pct": round(matched_rows / total_rows, 4),
                    "per_token": per_token,
                }

        return {
            "total_rows": total_rows,
            "query_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "columns": cols_out,
        }
    finally:
        con.close()


def compute_streaming_profile(
    source: Path | pa.Table,
    target_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Compute streaming column sketches, histograms, semantic roles, and health alerts via DuckDB (Parquet or zero-copy Arrow)."""
    row_count = read_source_row_count(source)
    con = duckdb.connect(database=":memory:")
    try:
        from_sql, from_params = prepare_duckdb_source(con, source, "__wb_prof_src")
        desc_rows = con.execute(
            f"DESCRIBE SELECT * FROM {from_sql}",
            [*from_params],
        ).fetchall()
        all_schema_cols = [(str(r[0]), str(r[1])) for r in desc_rows if str(r[0]) != "__split"]
        if target_columns is not None:
            wanted = set(target_columns)
            schema_cols = [c for c in all_schema_cols if c[0] in wanted]
        else:
            schema_cols = all_schema_cols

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

            sql = f"SELECT {', '.join(select_exprs)} FROM {from_sql}"
            cur = con.execute(sql, [*from_params])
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
        col_meta: list[tuple[str, str, int, int, int, float, float, str, str, bool, float | None, float | None, float | None, float | None]] = []
        numeric_hist_specs: list[tuple[str, float, float]] = []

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
                numeric_hist_specs.append((col_name, st["min_d"], st["max_d"]))

            col_meta.append(
                (col_name, phys_type, non_null, null_count, unique_est, null_pct, unique_pct, logical_type, semantic_role, is_num_phys, p25, p50, p75, iqr)
            )

        numeric_histograms = (
            _compute_numeric_histograms_batch(con, from_sql, from_params, numeric_hist_specs, bins=16)
            if numeric_hist_specs
            else {}
        )

        for (
            col_name,
            phys_type,
            non_null,
            null_count,
            unique_est,
            null_pct,
            unique_pct,
            logical_type,
            semantic_role,
            is_num_phys,
            p25,
            p50,
            p75,
            iqr,
        ) in col_meta:
            st = raw_stats[col_name]
            if col_name in numeric_histograms:
                histogram = numeric_histograms[col_name]
            else:
                histogram = _compute_categorical_histogram(con, from_sql, from_params, col_name, top_k=8)

            inferred_format = None
            if "usd" in col_name.lower() or "price" in col_name.lower() or "amount" in col_name.lower():
                if is_num_phys:
                    inferred_format = "currency_usd"
            elif logical_type == "datetime":
                inferred_format = "iso_timestamp"

            is_string_phys = any(phys_type.upper().startswith(p) for p in STRING_PHYSICAL_PREFIXES)
            suspected_sentinels: list[dict[str, Any]] = []
            polluted_target_type: str | None = None
            if is_string_phys:
                suspected_sentinels, polluted_target_type = _detect_sentinels_and_polluted_type(
                    con, from_sql, from_params, col_name, row_count
                )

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
                    "suspected_sentinels": suspected_sentinels,
                    "polluted_target_type": polluted_target_type,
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

            if suspected_sentinels:
                sentinel_count = sum(int(s["count"]) for s in suspected_sentinels)
                sentinel_pct = round(sentinel_count / row_count, 4) if row_count > 0 else 0.0
                top_tokens = suspected_sentinels[:3]
                tok_desc = " and ".join(
                    f"'{s['token']}' ({s['pct'] * 100:.1f}%)" for s in top_tokens
                )
                if len(suspected_sentinels) > 3:
                    tok_desc += f" (+{len(suspected_sentinels) - 3} more)"
                if polluted_target_type in ("numeric", "datetime"):
                    type_label = "Numeric" if polluted_target_type == "numeric" else "Datetime"
                    alerts.append(
                        {
                            "code": "POLLUTED_TYPE_SENTINELS",
                            "severity": "warning",
                            "column": col_name,
                            "metric": round(sentinel_pct * 100, 1),
                            "message": f"{type_label} column stored as text due to {tok_desc}.",
                        }
                    )
                else:
                    alerts.append(
                        {
                            "code": "SUSPECTED_SENTINELS",
                            "severity": "info",
                            "column": col_name,
                            "metric": round(sentinel_pct * 100, 1),
                            "message": f"Categorical column contains sentinel tokens: {tok_desc}.",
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
                                    con, "read_parquet(?)", [parquet_str], cname, lo, hi, bins=16
                                )
                        except Exception:
                            pass
                    else:
                        new_col["histogram"] = _compute_categorical_histogram(
                            con, "read_parquet(?)", [parquet_str], cname, top_k=8
                        )

            updated_cols.append(new_col)

        return {**report, "columns": updated_cols}
    finally:
        con.close()
