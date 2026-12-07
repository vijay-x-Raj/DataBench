from __future__ import annotations

import os
import tempfile
from pathlib import Path

import duckdb
import polars as pl
from fastapi.testclient import TestClient

from engine_core.dag.codegen import (
    export_duckdb_sql,
    export_polars_script,
    export_sklearn_pipeline,
)
from engine_core.dag.validator import schema_and_stats_from_report, validate_pipeline_dag
from engine_core.storage.local_store import LocalDatasetStore


def _build_dirty_cafe_csv() -> bytes:
    rows = [
        "Transaction ID,Item,Price Per Unit,Payment Method,Transaction Date",
        "TXN_1,Coffee,3.50,Cash,2024-01-01",
        "TXN_2,Tea,2.75,Card,2024-01-02",
        "TXN_3,Cake,4.50,,2024-01-03",          # true null Payment Method
        "TXN_4,Salad,,Card,2024-01-04",         # true null Price Per Unit
        "TXN_5,Cookie,ERROR,UNKNOWN,2024-01-05",
        "TXN_6,Sandwich,UNKNOWN,ERROR,UNKNOWN",
        "TXN_7,Juice,3.00,Cash,N/A",
        "TXN_8,Coffee,3.50,Card,2024-01-08",
        "TXN_9,Tea,2.75,Cash,2024-01-09",
        "TXN_10,Cake,4.50,Card,2024-01-10",
        "TXN_11,Coffee,3.50,Cash,2024-01-11",
        "TXN_12,Juice,3.25,Card,2024-01-12",
        "TXN_13,Sandwich,5.50,Cash,",           # true null Transaction Date
        "TXN_14,Coffee,3.50,Cash,2024-01-14",
        "TXN_15,Tea,2.75,Card,2024-01-15",
        "TXN_16,Cake,4.50,Cash,2024-01-16",
        "TXN_17,Salad,6.00,Card,2024-01-17",
        "TXN_18,Coffee,3.50,Cash,2024-01-18",
        "TXN_19,Tea,2.75,Card,2024-01-19",
        "TXN_20,Cookie,1.50,Cash,2024-01-20",
    ]
    return ("\n".join(rows) + "\n").encode("utf-8")


def test_sentinel_detection_selective_null_signal_preserving_cast_and_codegen() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        prev_data_dir = os.environ.get("WORKBENCH_DATA_DIR")
        os.environ["WORKBENCH_DATA_DIR"] = str(tmp / "workbench_data")
        try:
            import workbench_api.routers.datasets as ds_mod
            import workbench_api.routers.export as ex_mod
            import workbench_api.routers.pipelines as pl_mod
            import workbench_api.routers.viz as vz_mod
            from workbench_api.main import app

            temp_store = LocalDatasetStore(tmp / "workbench_data")
            old_stores = (ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store)
            ds_mod.store = temp_store
            pl_mod.store = temp_store
            vz_mod.store = temp_store
            ex_mod.store = temp_store
            try:
                client = TestClient(app)

                # 1. Ingest dirty cafe CSV without mutating sentinels to nulls
                res = client.post(
                    "/api/v1/datasets/upload",
                    files={"file": ("dirty_cafe_sales.csv", _build_dirty_cafe_csv(), "text/csv")},
                )
                assert res.status_code in (200, 201), res.text
                report = res.json()
                dataset_id = report["dataset_id"]

                cols_by_name = {c["name"]: c for c in report["columns"]}
                price_col = cols_by_name["Price Per Unit"]
                pay_col = cols_by_name["Payment Method"]
                date_col = cols_by_name["Transaction Date"]

                # Raw null_count must strictly reflect empty values (1 each), NOT ERROR/UNKNOWN/N/A
                assert price_col["null_count"] == 1
                assert pay_col["null_count"] == 1
                assert date_col["null_count"] == 1

                # Sentinels preserved + polluted target types flagged
                assert {s["token"] for s in price_col["suspected_sentinels"]} == {"ERROR", "UNKNOWN"}
                assert price_col["polluted_target_type"] == "numeric"

                assert {s["token"] for s in date_col["suspected_sentinels"]} == {"UNKNOWN", "N/A"}
                assert date_col["polluted_target_type"] == "datetime"

                assert {s["token"] for s in pay_col["suspected_sentinels"]} == {"ERROR", "UNKNOWN"}
                assert pay_col["polluted_target_type"] is None

                alert_codes_by_col = {(a["column"], a["code"]) for a in report["alerts"]}
                assert ("Price Per Unit", "POLLUTED_TYPE_SENTINELS") in alert_codes_by_col
                assert ("Transaction Date", "POLLUTED_TYPE_SENTINELS") in alert_codes_by_col
                assert ("Payment Method", "SUSPECTED_SENTINELS") in alert_codes_by_col

                # Verify raw parquet untouched: "ERROR" and "UNKNOWN" remain literal strings on disk
                raw_df = pl.read_parquet(temp_store.full_parquet_path(dataset_id))
                assert raw_df.filter(pl.col("Price Per Unit") == "ERROR").height == 1
                assert raw_df.filter(pl.col("Payment Method") == "UNKNOWN").height == 1

                # 2. Static schema validator accepts normalize_sentinels -> float64 -> split -> scale_numeric
                p_res = client.get(f"/pipelines/dataset/{dataset_id}")
                assert p_res.status_code == 200, p_res.text
                pipeline = p_res.json()
                pid = pipeline["pipeline_id"]

                nodes = [
                    pipeline["nodes"][0],
                    {
                        "node_key": "norm_pay",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "normalize_sentinels",
                        "label": "Nullify ERROR on Payment Method",
                        "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "columns": ["Payment Method"],
                            "tokens": ["ERROR"],  # keep "UNKNOWN" intact!
                            "case_insensitive": True,
                            "add_indicators": False,
                            "cast_to": "none",
                        },
                    },
                    {
                        "node_key": "norm_price",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "normalize_sentinels",
                        "label": "Extract Flags & Cast Price",
                        "inputs": [{"source_node_key": "norm_pay", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "columns": ["Price Per Unit"],
                            "tokens": ["ERROR", "UNKNOWN"],
                            "case_insensitive": True,
                            "add_indicators": True,
                            "cast_to": "float64",
                        },
                    },
                    {
                        "node_key": "norm_date",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "normalize_sentinels",
                        "label": "Cast Date Sentinels",
                        "inputs": [{"source_node_key": "norm_price", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "columns": ["Transaction Date"],
                            "tokens": ["UNKNOWN", "N/A"],
                            "case_insensitive": True,
                            "add_indicators": True,
                            "cast_to": "datetime",
                        },
                    },
                    {
                        "node_key": "split_1",
                        "schema_version": 1,
                        "category": "split",
                        "op_name": "split_dataset",
                        "label": "Split 80/10/10",
                        "inputs": [{"source_node_key": "norm_date", "source_port": "out", "target_port": "in"}],
                        "params": {"strategy": "random", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}, "random_seed": 42},
                    },
                    {
                        "node_key": "scale_price",
                        "schema_version": 1,
                        "category": "stateful_fit_transform",
                        "op_name": "scale_numeric",
                        "label": "Scale Price",
                        "inputs": [{"source_node_key": "split_1", "source_port": "train", "target_port": "in"}],
                        "params": {"columns": ["Price Per Unit"], "method": "robust"},
                    },
                ]

                base_schema, base_roles, base_stats = schema_and_stats_from_report(report)
                _, static_issues = validate_pipeline_dag(
                    nodes,
                    base_schema=base_schema,
                    column_roles=base_roles,
                    column_stats=base_stats,
                )
                assert not [i for i in static_issues if i["severity"] == "error"], static_issues

                save_res = client.put(
                    f"/pipelines/{pid}/graph",
                    json={"dataset_id": dataset_id, "nodes": nodes},
                )
                assert save_res.status_code == 200, save_res.text
                assert save_res.json()["is_valid"] is True

                # Inspect health at norm_date (before robust scaling)
                exec_res = client.post(
                    f"/pipelines/{pid}/execute",
                    json={"compute_mode": "full_async", "target_node_key": "norm_date"},
                )
                assert exec_res.status_code == 200, exec_res.text

                # Zero Parquet duplicates in checkpoints directory
                assert list(temp_store.checkpoints_dir.rglob("*.parquet")) == []

                out_health = exec_res.json()["health_report"]
                assert out_health is not None
                out_cols = {c["name"]: c for c in out_health["columns"]}

                assert out_cols["Price Per Unit"]["logical_type"] == "numeric"
                assert "Price Per Unit_was_error" in out_cols
                assert "Price Per Unit_was_unknown" in out_cols
                assert out_cols["Transaction Date"]["logical_type"] == "datetime"
                assert out_cols["Payment Method"]["null_count"] == 2  # 1 blank + 1 "ERROR"
                # Remaining sentinel on Payment Method is strictly "UNKNOWN"
                assert [s["token"] for s in out_cols["Payment Method"]["suspected_sentinels"]] == ["UNKNOWN"]

                # Verify rows via preview API keep distinction between raw null, ERROR, UNKNOWN, and keep Payment UNKNOWN
                rows_res = client.get(
                    f"/datasets/{dataset_id}/rows",
                    params={
                        "pipeline_id": pid,
                        "node_id": "norm_date",
                        "branch": "out",
                        "offset": 0,
                        "limit": 50,
                        "format": "json",
                    },
                )
                assert rows_res.status_code == 200, rows_res.text
                rows = {r["Transaction ID"]: r for r in rows_res.json()["rows"]}

                # TXN_4 had raw null Price Per Unit -> null + both indicators False
                assert rows["TXN_4"]["Price Per Unit"] is None
                assert rows["TXN_4"]["Price Per Unit_was_error"] is False
                assert rows["TXN_4"]["Price Per Unit_was_unknown"] is False

                # TXN_5 had ERROR Price Per Unit & UNKNOWN Payment Method
                assert rows["TXN_5"]["Price Per Unit"] is None
                assert rows["TXN_5"]["Price Per Unit_was_error"] is True
                assert rows["TXN_5"]["Price Per Unit_was_unknown"] is False
                assert rows["TXN_5"]["Payment Method"] == "UNKNOWN"

                # TXN_6 had UNKNOWN Price Per Unit & ERROR Payment Method & UNKNOWN Transaction Date
                assert rows["TXN_6"]["Price Per Unit"] is None
                assert rows["TXN_6"]["Price Per Unit_was_error"] is False
                assert rows["TXN_6"]["Price Per Unit_was_unknown"] is True
                assert rows["TXN_6"]["Payment Method"] is None
                assert rows["TXN_6"]["Transaction Date"] is None
                assert rows["TXN_6"]["Transaction Date_was_unknown"] is True

                # Execute downstream scale_price and re-verify zero checkpoint Parquet duplication
                exec_scale = client.post(
                    f"/pipelines/{pid}/execute",
                    json={"compute_mode": "full_async", "target_node_key": "scale_price"},
                )
                assert exec_scale.status_code == 200, exec_scale.text
                assert list(temp_store.checkpoints_dir.rglob("*.parquet")) == []

                # 3. Codegen Parity: exported Polars script runs end-to-end and DuckDB SQL executes cleanly
                work_dir = tmp / "codegen_run"
                work_dir.mkdir(parents=True, exist_ok=True)
                pl.read_parquet(temp_store.full_parquet_path(dataset_id)).write_parquet(
                    work_dir / "dirty_cafe_sales.parquet"
                )
                py_script = export_polars_script("dirty_cafe_sales", nodes)
                old_cwd = Path.cwd()
                try:
                    os.chdir(work_dir)
                    exec(compile(py_script, "exported_sentinels.py", "exec"), {})
                finally:
                    os.chdir(old_cwd)
                exported_train = pl.read_parquet(work_dir / "train_output.parquet")
                assert "Price Per Unit_was_error" in exported_train.columns
                assert exported_train.schema["Price Per Unit"] == pl.Float64

                sql = export_duckdb_sql("dirty_cafe_sales", nodes[:4])
                con = duckdb.connect(database=":memory:")
                try:
                    sql_local = sql.replace(
                        "read_parquet('dirty_cafe_sales.parquet')",
                        f"read_parquet('{(work_dir / 'dirty_cafe_sales.parquet').as_posix()}')",
                    )
                    duck_df = con.sql(sql_local).pl()
                    assert "Price Per Unit_was_error" in duck_df.columns
                    assert duck_df.schema["Price Per Unit"] == pl.Float64
                finally:
                    con.close()

                sk_script = export_sklearn_pipeline("dirty_cafe_sales", nodes)
                assert "Price Per Unit_was_error" in sk_script
                assert "pd.to_numeric" in sk_script
            finally:
                ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store = old_stores
        finally:
            if prev_data_dir is None:
                os.environ.pop("WORKBENCH_DATA_DIR", None)
            else:
                os.environ["WORKBENCH_DATA_DIR"] = prev_data_dir


def test_parse_failure_discovery_preview_numeric_sentinels_and_revert() -> None:
    csv_lines = [
        "id,amount_str,alt_amount_str,age_num,status",
        "1,10.5,10.5,25,active",
        "2,20.0,20.0,30,active",
        "3,30.0,30.0,-999,TBD",
        "4,15.5,15.5,42,#N/A",
        "5,25.0,25.0,-999,active",
        "6,40.0,40.0,31,active",
        "7,50.0,50.0,28,active",
        "8,60.0,60.0,29,active",
        "9,70.0,70.0,33,active",
        "10,80.0,80.0,34,active",
        "11,90.0,90.0,35,active",
        "12,100.0,100.0,36,active",
        "13,110.0,110.0,37,active",
        "14,120.0,120.0,38,active",
        "15,130.0,130.0,39,active",
        "16,140.0,140.0,40,active",
        "17,150.0,150.0,41,active",
        "18,160.0,160.0,42,active",
        "19,170.0,170.0,43,active",
        "20, Not Available ,Pending,44,active",
        "21,NOT AVAILABLE,Free,45,active",
    ]
    csv_bytes = ("\n".join(csv_lines) + "\n").encode("utf-8")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        prev_data_dir = os.environ.get("WORKBENCH_DATA_DIR")
        os.environ["WORKBENCH_DATA_DIR"] = str(tmp / "workbench_data")
        try:
            import workbench_api.routers.datasets as ds_mod
            import workbench_api.routers.export as ex_mod
            import workbench_api.routers.pipelines as pl_mod
            import workbench_api.routers.viz as vz_mod
            from workbench_api.main import app

            temp_store = LocalDatasetStore(tmp / "workbench_data")
            old_stores = (ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store)
            ds_mod.store = temp_store
            pl_mod.store = temp_store
            vz_mod.store = temp_store
            ex_mod.store = temp_store
            try:
                client = TestClient(app)

                # 1. Upload & verify 3-tier parse-failure discovery + expanded dictionary
                up = client.post(
                    "/api/v1/datasets/upload",
                    files={"file": ("arbitrary_sentinels.csv", csv_bytes, "text/csv")},
                )
                assert up.status_code in (200, 201), up.text
                report = up.json()
                dataset_id = report["dataset_id"]
                cols = {c["name"]: c for c in report["columns"]}

                # Non-dictionary "Pending" & "Free" discovered via >=85% numeric parse rate
                alt_toks = {s["token"] for s in cols["alt_amount_str"]["suspected_sentinels"]}
                assert {"Pending", "Free"}.issubset(alt_toks)
                assert cols["alt_amount_str"]["polluted_target_type"] == "numeric"

                amt_toks = {s["token"].lower() for s in cols["amount_str"]["suspected_sentinels"]}
                assert "not available" in amt_toks
                assert cols["amount_str"]["polluted_target_type"] == "numeric"

                # Expanded categorical dictionary detects "TBD" and "#N/A"
                status_toks = {s["token"] for s in cols["status"]["suspected_sentinels"]}
                assert {"TBD", "#N/A"}.issubset(status_toks)

                # 2. Live /api/datasets/{id}/sentinel-preview checks case-insensitive + trim + numeric
                prev_ci = client.post(
                    f"/api/datasets/{dataset_id}/sentinel-preview",
                    json={
                        "mode": "full",
                        "columns": ["amount_str", "age_num"],
                        "tokens": ["not available", "-999"],
                        "case_insensitive": True,
                        "trim_whitespace": True,
                    },
                )
                assert prev_ci.status_code == 200, prev_ci.text
                pdata = prev_ci.json()
                assert pdata["total_rows"] == 21
                # Matches both " Not Available " and "NOT AVAILABLE"
                assert pdata["columns"]["amount_str"]["matched_rows"] == 2
                assert pdata["columns"]["amount_str"]["per_token"]["not available"]["count"] == 2
                # Numeric sentinel matches both -999 rows cleanly
                assert pdata["columns"]["age_num"]["matched_rows"] == 2
                assert pdata["columns"]["age_num"]["per_token"]["-999"]["count"] == 2

                # Exact case + no trim matches 0 for lowercase "not available"
                prev_exact = client.post(
                    f"/api/datasets/{dataset_id}/sentinel-preview",
                    json={
                        "mode": "full",
                        "columns": ["amount_str"],
                        "tokens": ["not available"],
                        "case_insensitive": False,
                        "trim_whitespace": False,
                    },
                )
                assert prev_exact.status_code == 200, prev_exact.text
                assert prev_exact.json()["columns"]["amount_str"]["matched_rows"] == 0

                # 3. Numeric sentinels (-999) + indicators + zero Parquet duplication + runnable codegen
                p_res = client.get(f"/pipelines/dataset/{dataset_id}")
                assert p_res.status_code == 200
                pid = p_res.json()["pipeline_id"]
                src = p_res.json()["nodes"][0]

                nodes = [
                    src,
                    {
                        "node_key": "norm_multi_str",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "normalize_sentinels",
                        "label": "Normalize amount_str & alt_amount_str",
                        "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "columns": ["amount_str", "alt_amount_str"],
                            "tokens": ["not available", "Pending", "Free"],
                            "case_insensitive": True,
                            "trim_whitespace": True,
                            "add_indicators": True,
                            "cast_to": "float64",
                        },
                    },
                    {
                        "node_key": "norm_age_num",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "normalize_sentinels",
                        "label": "Nullify -999 on age_num",
                        "inputs": [{"source_node_key": "norm_multi_str", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "columns": ["age_num"],
                            "tokens": ["-999"],
                            "case_insensitive": False,
                            "trim_whitespace": True,
                            "add_indicators": True,
                            "cast_to": "none",
                        },
                    },
                    {
                        "node_key": "split_1",
                        "schema_version": 1,
                        "category": "split",
                        "op_name": "split_dataset",
                        "label": "Split 80/10/10",
                        "inputs": [{"source_node_key": "norm_age_num", "source_port": "out", "target_port": "in"}],
                        "params": {"strategy": "random", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}, "random_seed": 42},
                    },
                    {
                        "node_key": "scale_amt",
                        "schema_version": 1,
                        "category": "stateful_fit_transform",
                        "op_name": "scale_numeric",
                        "label": "Scale amount_str",
                        "inputs": [{"source_node_key": "split_1", "source_port": "train", "target_port": "in"}],
                        "params": {"columns": ["amount_str"], "method": "robust"},
                    },
                ]

                assert client.put(f"/pipelines/{pid}/graph", json={"dataset_id": dataset_id, "nodes": nodes}).json()["is_valid"] is True
                exec_res = client.post(
                    f"/pipelines/{pid}/execute",
                    json={"compute_mode": "full_async", "target_node_key": "norm_age_num"},
                )
                assert exec_res.status_code == 200, exec_res.text
                assert list(temp_store.checkpoints_dir.rglob("*.parquet")) == []

                rows_res = client.get(
                    f"/datasets/{dataset_id}/rows",
                    params={
                        "pipeline_id": pid,
                        "node_id": "norm_age_num",
                        "branch": "out",
                        "offset": 0,
                        "limit": 50,
                        "format": "json",
                    },
                )
                assert rows_res.status_code == 200, rows_res.text
                rows_by_id = {r["id"]: r for r in rows_res.json()["rows"]}
                assert rows_by_id[3]["age_num"] is None
                assert rows_by_id[3]["age_num_was_neg_999"] is True
                assert rows_by_id[1]["age_num"] == 25
                assert rows_by_id[1]["age_num_was_neg_999"] is False
                assert rows_by_id[20]["amount_str"] is None
                assert rows_by_id[20]["amount_str_was_not_available"] is True
                assert rows_by_id[20]["alt_amount_str"] is None
                assert rows_by_id[20]["alt_amount_str_was_pending"] is True

                # Verify codegen executes numeric sentinel + indicator flag properly
                work_dir = tmp / "codegen_num_run"
                work_dir.mkdir(parents=True, exist_ok=True)
                pl.read_parquet(temp_store.full_parquet_path(dataset_id)).write_parquet(
                    work_dir / "arbitrary_sentinels.parquet"
                )
                py_script = export_polars_script("arbitrary_sentinels", nodes)
                old_cwd = Path.cwd()
                try:
                    os.chdir(work_dir)
                    exec(compile(py_script, "exported_num_sentinels.py", "exec"), {})
                finally:
                    os.chdir(old_cwd)
                exported_full = pl.concat([
                    pl.read_parquet(work_dir / "train_output.parquet"),
                    pl.read_parquet(work_dir / "val_output.parquet"),
                    pl.read_parquet(work_dir / "test_output.parquet"),
                ])
                assert "age_num_was_neg_999" in exported_full.columns
                assert exported_full.filter(pl.col("id") == 3)["age_num"][0] is None
                assert bool(exported_full.filter(pl.col("id") == 3)["age_num_was_neg_999"][0]) is True

                # 4. Reverting amount_str from multi-col normalize_sentinels leaves alt_amount_str intact
                #    and triggers ERR_INVALID_DTYPE on downstream scale_amt cleanly
                reverted_nodes = [
                    {
                        **n,
                        "params": {**n["params"], "columns": ["alt_amount_str"]},
                    }
                    if n["node_key"] == "norm_multi_str"
                    else n
                    for n in nodes
                ]
                base_schema, base_roles, base_stats = schema_and_stats_from_report(report)
                _, rev_issues = validate_pipeline_dag(
                    reverted_nodes,
                    base_schema=base_schema,
                    column_roles=base_roles,
                    column_stats=base_stats,
                )
                rev_error_codes = {i["code"] for i in rev_issues if i["severity"] == "error"}
                assert "ERR_INVALID_DTYPE" in rev_error_codes

                put_rev = client.put(
                    f"/pipelines/{pid}/graph",
                    json={"dataset_id": dataset_id, "nodes": reverted_nodes},
                )
                assert put_rev.status_code == 200
                assert put_rev.json()["is_valid"] is False
                assert any(i["code"] == "ERR_INVALID_DTYPE" for i in put_rev.json()["validation_errors"])
            finally:
                ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store = old_stores
        finally:
            if prev_data_dir is None:
                os.environ.pop("WORKBENCH_DATA_DIR", None)
            else:
                os.environ["WORKBENCH_DATA_DIR"] = prev_data_dir

