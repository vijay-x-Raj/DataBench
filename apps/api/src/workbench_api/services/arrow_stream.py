from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Literal

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc

from engine_core.profiling.sketches import quote_ident
from engine_core.viz.aggregator import _build_where_clause


def _normalize_arrow_for_browser(table: pa.Table) -> pa.Table:
    """Normalize Arrow column types (e.g. large_string -> string, decimal -> float64) for apache-arrow JS."""
    new_arrays: list[pa.Array | pa.ChunkedArray] = []
    new_fields: list[pa.Field] = []
    for field, col in zip(table.schema, table.columns):
        t = field.type
        if pa.types.is_large_string(t):
            casted = col.cast(pa.string())
            new_arrays.append(casted)
            new_fields.append(pa.field(field.name, pa.string(), nullable=field.nullable))
        elif pa.types.is_large_binary(t):
            casted = col.cast(pa.binary())
            new_arrays.append(casted)
            new_fields.append(pa.field(field.name, pa.binary(), nullable=field.nullable))
        elif pa.types.is_decimal(t) or pa.types.is_float16(t):
            casted = col.cast(pa.float64())
            new_arrays.append(casted)
            new_fields.append(pa.field(field.name, pa.float64(), nullable=field.nullable))
        else:
            new_arrays.append(col)
            new_fields.append(field)
    return pa.Table.from_arrays(new_arrays, schema=pa.schema(new_fields))


def _apply_polars_filters(
    lf: pl.LazyFrame,
    filters: list[dict[str, Any]] | None,
    allowed_set: set[str],
) -> pl.LazyFrame:
    if not filters:
        return lf
    out = lf
    for f in filters:
        col = str(f.get("column", ""))
        if col not in allowed_set:
            continue
        op = str(f.get("op", "eq"))
        val = f.get("value")
        c = pl.col(col)
        if op == "eq":
            if val is None or str(val) == "(null)":
                out = out.filter(c.is_null())
            else:
                out = out.filter(c.cast(pl.String) == str(val))
        elif op == "in" and isinstance(val, list) and val:
            out = out.filter(c.cast(pl.String).is_in([str(v) for v in val]))
        elif op == "gt":
            out = out.filter(c.cast(pl.Float64, strict=False) > float(val))
        elif op == "lt":
            out = out.filter(c.cast(pl.Float64, strict=False) < float(val))
        elif op in ("between", "range") and isinstance(val, list) and len(val) == 2:
            lo, hi = float(val[0]), float(val[1])
            out = out.filter((c.cast(pl.Float64, strict=False) >= lo) & (c.cast(pl.Float64, strict=False) <= hi))
    return out


def query_parquet_window(
    *,
    parquet_path: Path,
    allowed_columns: list[str],
    offset: int,
    limit: int,
    columns: list[str] | None = None,
    sort_by: str | None = None,
    sort_dir: Literal["asc", "desc"] = "asc",
    filters: list[dict[str, Any]] | None = None,
) -> tuple[pa.Table, float, int | None]:
    """Fetch a windowed slice from Parquet via DuckDB without loading full data into memory."""
    t0 = time.perf_counter()
    allowed_set = set(allowed_columns)

    selected_cols = [c for c in (columns or allowed_columns) if c in allowed_set]
    if not selected_cols:
        selected_cols = allowed_columns

    select_sql = ", ".join(quote_ident(c) for c in selected_cols)
    where_sql, where_params = _build_where_clause(filters or [], allowed_set)
    order_sql = ""
    if sort_by and sort_by in allowed_set:
        direction = "DESC" if sort_dir == "desc" else "ASC"
        order_sql = f"ORDER BY {quote_ident(sort_by)} {direction} NULLS LAST"

    sql = f"""
        SELECT {select_sql}
        FROM read_parquet(?)
        {where_sql}
        {order_sql}
        LIMIT ? OFFSET ?
    """

    con = duckdb.connect(database=":memory:")
    filtered_total: int | None = None
    try:
        if where_sql:
            cnt_row = con.execute(
                f"SELECT COUNT(*) FROM read_parquet(?){where_sql}",
                [str(parquet_path), *where_params],
            ).fetchone()
            filtered_total = int(cnt_row[0]) if cnt_row else 0
        rel = con.sql(sql, params=[str(parquet_path), *where_params, limit, offset])
        arrow_table = rel.to_arrow_table()
    finally:
        con.close()

    normalized = _normalize_arrow_for_browser(arrow_table)
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return normalized, elapsed_ms, filtered_total


def query_lazyframe_window(
    *,
    lf: pl.LazyFrame,
    allowed_columns: list[str],
    offset: int,
    limit: int,
    columns: list[str] | None = None,
    sort_by: str | None = None,
    sort_dir: Literal["asc", "desc"] = "asc",
    filters: list[dict[str, Any]] | None = None,
) -> tuple[pa.Table, float, int | None]:
    """Slice a windowed Arrow Table straight from a lazy Polars plan without disk materialization."""
    t0 = time.perf_counter()
    allowed_set = set(allowed_columns)
    selected_cols = [c for c in (columns or allowed_columns) if c in allowed_set]
    if not selected_cols:
        selected_cols = allowed_columns

    plan = _apply_polars_filters(lf, filters, allowed_set)
    filtered_total: int | None = None
    if filters:
        try:
            filtered_total = int(plan.select(pl.len()).collect(engine="streaming")["len"][0])
        except Exception:
            filtered_total = int(plan.select(pl.len()).collect()["len"][0])

    if sort_by and sort_by in allowed_set:
        plan = plan.sort(sort_by, descending=(sort_dir == "desc"), nulls_last=True)
    plan = plan.select(selected_cols).slice(offset, limit)
    try:
        df = plan.collect(engine="streaming")
    except Exception:
        df = plan.collect()

    normalized = _normalize_arrow_for_browser(df.to_arrow())
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return normalized, elapsed_ms, filtered_total


def serialize_arrow_ipc_stream(table: pa.Table) -> bytes:
    """Serialize a PyArrow Table to Apache Arrow IPC streaming format."""
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()
