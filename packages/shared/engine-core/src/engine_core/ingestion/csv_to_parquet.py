from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import duckdb
import polars as pl

SAMPLE_LIMIT = 50_000


def compute_sha256_streaming(file_path: Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    """Compute SHA-256 digest of a file without loading it into memory."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def convert_csv_to_parquet(
    csv_path: Path,
    full_parquet_path: Path,
    sample_parquet_path: Path,
) -> dict[str, int | str]:
    """Stream CSV into Zstd-compressed Parquet and materialize a 50k sample."""
    try:
        lf = pl.scan_csv(
            csv_path,
            infer_schema_length=10_000,
            try_parse_dates=True,
            ignore_errors=False,
        )
        lf.sink_parquet(
            full_parquet_path,
            compression="zstd",
            row_group_size=262_144,
        )
    except Exception:
        lf = pl.scan_csv(
            csv_path,
            infer_schema_length=10_000,
            try_parse_dates=True,
            ignore_errors=True,
        )
        lf.sink_parquet(
            full_parquet_path,
            compression="zstd",
            row_group_size=262_144,
        )

    con = duckdb.connect(database=":memory:")
    try:
        row_count_row = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [str(full_parquet_path)],
        ).fetchone()
        row_count = int(row_count_row[0]) if row_count_row else 0

        if row_count <= SAMPLE_LIMIT:
            shutil.copy2(full_parquet_path, sample_parquet_path)
            sample_row_count = row_count
        else:
            escaped_sample = str(sample_parquet_path).replace("'", "''")
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet(?)
                    USING SAMPLE reservoir({SAMPLE_LIMIT} ROWS) REPEATABLE (42)
                ) TO '{escaped_sample}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """,
                [str(full_parquet_path)],
            )
            sample_row_count = SAMPLE_LIMIT
    finally:
        con.close()

    return {
        "row_count": row_count,
        "sample_row_count": sample_row_count,
        "parquet_size_bytes": full_parquet_path.stat().st_size,
        "content_sha256": compute_sha256_streaming(full_parquet_path),
    }


def generate_demo_csv(target_csv_path: Path, num_rows: int = 1_000_000) -> Path:
    """Generate a realistic 1M+ row synthetic transactions CSV quickly via DuckDB."""
    con = duckdb.connect(database=":memory:")
    try:
        escaped = str(target_csv_path).replace("'", "''")
        con.execute(
            f"""
            COPY (
                SELECT
                    i AS transaction_id,
                    'ses_' || substr(md5(CAST(i AS VARCHAR)), 1, 8) AS session_id,
                    TIMESTAMP '2025-01-01 00:00:00' + INTERVAL (i % 25000000) SECOND AS event_ts,
                    CASE (i % 6)
                        WHEN 0 THEN 'US'
                        WHEN 1 THEN 'DE'
                        WHEN 2 THEN 'IN'
                        WHEN 3 THEN 'GB'
                        WHEN 4 THEN 'JP'
                        ELSE 'CA'
                    END AS country,
                    CASE (i % 4)
                        WHEN 0 THEN 'enterprise'
                        WHEN 1 THEN 'growth'
                        WHEN 2 THEN 'self_serve'
                        ELSE 'trial'
                    END AS segment,
                    CASE WHEN i % 83 = 0 THEN NULL
                         ELSE ROUND(EXP(((i * 37) % 1000) / 170.0) * 1.45, 2)
                    END AS amount_usd,
                    (i * 13) % 1825 AS tenure_days,
                    ROUND(((i * 17) % 500) / 10.0, 2) AS velocity_24h,
                    CASE WHEN i % 100 = 0 THEN 1 ELSE 0 END AS is_flagged
                FROM range(1, {num_rows + 1}) AS tbl(i)
            ) TO '{escaped}' (HEADER, DELIMITER ',')
            """
        )
    finally:
        con.close()
    return target_csv_path
