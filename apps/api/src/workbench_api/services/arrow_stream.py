from __future__ import annotations

import time
from pathlib import Path
from typing import Literal

import duckdb
import pyarrow as pa
import pyarrow.ipc as ipc

from engine_core.profiling.sketches import quote_ident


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
        elif pa.types.is_decimal(t) or pa.types.is_float16(t):
            casted = col.cast(pa.float64())
            new_arrays.append(casted)
            new_fields.append(pa.field(field.name, pa.float64(), nullable=field.nullable))
        else:
            new_arrays.append(col)
            new_fields.append(field)
    return pa.Table.from_arrays(new_arrays, schema=pa.schema(new_fields))


def query_parquet_window(
    *,
    parquet_path: Path,
    allowed_columns: list[str],
    offset: int,
    limit: int,
    columns: list[str] | None = None,
    sort_by: str | None = None,
    sort_dir: Literal["asc", "desc"] = "asc",
) -> tuple[pa.Table, float]:
    """Fetch a windowed slice from Parquet via DuckDB without loading full data into memory."""
    t0 = time.perf_counter()
    allowed_set = set(allowed_columns)

    selected_cols = [c for c in (columns or allowed_columns) if c in allowed_set]
    if not selected_cols:
        selected_cols = allowed_columns

    select_sql = ", ".join(quote_ident(c) for c in selected_cols)
    order_sql = ""
    if sort_by and sort_by in allowed_set:
        direction = "DESC" if sort_dir == "desc" else "ASC"
        order_sql = f"ORDER BY {quote_ident(sort_by)} {direction} NULLS LAST"

    sql = f"""
        SELECT {select_sql}
        FROM read_parquet(?)
        {order_sql}
        LIMIT ? OFFSET ?
    """

    con = duckdb.connect(database=":memory:")
    try:
        rel = con.sql(sql, params=[str(parquet_path), limit, offset])
        arrow_table = rel.to_arrow_table()
    finally:
        con.close()

    normalized = _normalize_arrow_for_browser(arrow_table)
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return normalized, elapsed_ms


def serialize_arrow_ipc_stream(table: pa.Table) -> bytes:
    """Serialize a PyArrow Table to Apache Arrow IPC streaming format."""
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()
