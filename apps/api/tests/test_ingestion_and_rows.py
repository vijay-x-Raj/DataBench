from __future__ import annotations

import tempfile
import time
from pathlib import Path

import pyarrow.ipc as ipc
from fastapi.testclient import TestClient

from engine_core.ingestion.csv_to_parquet import generate_demo_csv
from workbench_api.main import app


def test_1m_csv_upload_profile_and_arrow_paging() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = Path(tmpdir) / "test_1m.csv"
        generate_demo_csv(csv_path, num_rows=1_000_000)

        client = TestClient(app)

        t0 = time.perf_counter()
        with csv_path.open("rb") as fh:
            resp = client.post(
                "/datasets/upload",
                files={"file": ("test_1m.csv", fh, "text/csv")},
            )
        upload_s = round(time.perf_counter() - t0, 2)
        assert resp.status_code == 201, resp.text
        report = resp.json()
        assert report["row_count"] == 1_000_000
        assert report["sample_row_count"] == 50_000
        assert report["column_count"] == 9
        assert len(report["columns"]) == 9

        amount_col = next(c for c in report["columns"] if c["name"] == "amount_usd")
        assert amount_col["logical_type"] == "numeric"
        assert amount_col["null_count"] > 0
        assert len(amount_col["histogram"]["counts"]) == 16
        assert amount_col["quantiles"]["p50"] is not None

        dataset_id = report["dataset_id"]

        # Fetch 500-row Arrow IPC window at offset 750_000 in full_async mode
        r_rows = client.get(
            f"/datasets/{dataset_id}/rows",
            params={"offset": 750_000, "limit": 500, "mode": "full_async"},
        )
        assert r_rows.status_code == 200
        assert r_rows.headers["content-type"] == "application/vnd.apache.arrow.stream"
        assert r_rows.headers["x-total-rows"] == "1000000"

        with ipc.open_stream(r_rows.content) as reader:
            arrow_tbl = reader.read_all()
        assert arrow_tbl.num_rows == 500
        assert arrow_tbl.num_columns == 9
        print(
            f"PASS: 1M CSV upload+profile={upload_s}s, "
            f"full-mode 500-row Arrow window query_ms={r_rows.headers['x-query-ms']}ms"
        )


if __name__ == "__main__":
    test_1m_csv_upload_profile_and_arrow_paging()
