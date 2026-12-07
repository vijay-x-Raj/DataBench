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


def _build_excel_fixture_csv() -> bytes:
    rows = [
        "id,item,price_str,qty,note",
        "1,Coffee,3.50,2,ok",
        "2,Tea,2.75,1,ERROR",
        "3,Cake,4.50,3,ok",
        "4,Juice,3.00,4,ok",
        "5,Cookie,1.50,5,UNKNOWN",
        "6,Salad,6.00,2,ok",
    ]
    return ("\n".join(rows) + "\n").encode("utf-8")


def test_validator_new_rules_dtype_sequence_and_duplicate_rename() -> None:
    base_schema = {"qty": "BIGINT", "item": "VARCHAR", "price_str": "VARCHAR"}
    col_stats = {
        "qty": {"min": 1.0, "null_count": 0, "logical_type": "numeric"},
        "item": {"min": None, "null_count": 0, "logical_type": "categorical"},
        "price_str": {"min": None, "null_count": 0, "logical_type": "categorical"},
    }
    src = {
        "node_key": "src_dataset",
        "schema_version": 1,
        "category": "source",
        "op_name": "dataset_source",
        "label": "Source",
        "inputs": [],
        "params": {},
    }

    # 1. fill_missing with median on string column -> ERR_INVALID_DTYPE
    _, impute_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "imp_str",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "fill_missing",
                "label": "Impute median on item",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["item"], "strategy": "median"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_INVALID_DTYPE" for i in impute_issues)

    # 2. fill_missing BEFORE normalize_sentinels on same column -> ERR_IMPUTE_BEFORE_NORMALIZE
    _, seq_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "imp_first",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "fill_missing",
                "label": "Impute constant on price_str",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["price_str"], "strategy": "constant", "fill_value": "0"},
            },
            {
                "node_key": "norm_second",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "normalize_sentinels",
                "label": "Normalize price_str",
                "inputs": [{"source_node_key": "imp_first", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["price_str"], "tokens": ["ERROR"], "cast_to": "float64"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    seq_match = [i for i in seq_issues if i["code"] == "ERR_IMPUTE_BEFORE_NORMALIZE"]
    assert seq_match and seq_match[0]["suggested_fix"] == "swap_with_previous"

    # 3. Duplicate target name in rename_columns -> ERR_DUPLICATE_COLUMN
    _, dup_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "ren_dup",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "rename_columns",
                "label": "Duplicate rename",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"mapping": {"item": "qty"}},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_DUPLICATE_COLUMN" for i in dup_issues)

    # 4. Invalid patch_cells value for numeric column -> ERR_INVALID_DTYPE
    _, patch_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "bad_patch",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "patch_cells",
                "label": "Bad cell patch",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"patches": [{"row_index": 0, "column": "qty", "value": "not_a_num"}]},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_INVALID_DTYPE" for i in patch_issues)


def test_table_edit_operators_lazy_execution_codegen_and_viz_safety() -> None:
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
                up = client.post(
                    "/api/v1/datasets/upload",
                    files={"file": ("excel_ops.csv", _build_excel_fixture_csv(), "text/csv")},
                )
                assert up.status_code in (200, 201), up.text
                report = up.json()
                ds_id = report["dataset_id"]

                # 1. Viz hardening: requesting numeric charts on string column returns clean 400
                for bad_req in [
                    {"dataset_id": ds_id, "chart_type": "histogram", "encodings": {"x": {"column": "item"}}},
                    {"dataset_id": ds_id, "chart_type": "scatter", "encodings": {"x": {"column": "item"}, "y": {"column": "qty"}}},
                    {"dataset_id": ds_id, "chart_type": "boxplot", "encodings": {"y": {"column": "item"}}},
                    {"dataset_id": ds_id, "chart_type": "bar", "encodings": {"x": {"column": "item"}, "y": {"column": "note", "agg": "avg"}}},
                    {"dataset_id": ds_id, "chart_type": "qq", "encodings": {"x": {"column": "item"}}},
                ]:
                    vres = client.post("/viz/aggregate", json=bad_req)
                    assert vres.status_code == 400, f"Expected 400 for {bad_req}, got {vres.status_code}: {vres.text}"
                    assert "zero valid numeric" in vres.text.lower() or "numeric" in vres.text.lower()

                # Valid bar count on string column works seamlessly
                bar_ok = client.post(
                    "/viz/aggregate",
                    json={"dataset_id": ds_id, "chart_type": "bar", "encodings": {"x": {"column": "item"}, "y": {"agg": "count"}}},
                )
                assert bar_ok.status_code == 200, bar_ok.text

                # 2. Lazy execution of rename_columns, patch_cells, drop_rows, reorder_columns
                pipe = client.get(f"/pipelines/dataset/{ds_id}").json()
                pid = pipe["pipeline_id"]
                src = pipe["nodes"][0]

                nodes = [
                    src,
                    {
                        "node_key": "ren_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "rename_columns",
                        "label": "Rename cols",
                        "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                        "params": {"mapping": {"item": "product_name", "qty": "quantity"}},
                    },
                    {
                        "node_key": "patch_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "patch_cells",
                        "label": "Patch cells",
                        "inputs": [{"source_node_key": "ren_1", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "patches": [
                                {"row_index": 0, "column": "quantity", "value": 99},
                                {"row_index": 1, "column": "note", "value": None},
                            ]
                        },
                    },
                    {
                        "node_key": "drop_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "drop_rows",
                        "label": "Drop row 5",
                        "inputs": [{"source_node_key": "patch_1", "source_port": "out", "target_port": "in"}],
                        "params": {"row_indices": [5]},
                    },
                    {
                        "node_key": "reord_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "reorder_columns",
                        "label": "Reorder cols",
                        "inputs": [{"source_node_key": "drop_1", "source_port": "out", "target_port": "in"}],
                        "params": {"order": ["product_name", "quantity", "id"]},
                    },
                ]

                base_schema, base_roles, base_stats = schema_and_stats_from_report(report)
                _, issues = validate_pipeline_dag(
                    nodes, base_schema=base_schema, column_roles=base_roles, column_stats=base_stats
                )
                assert not [i for i in issues if i["severity"] == "error"], issues

                put_res = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": nodes})
                assert put_res.status_code == 200, put_res.text
                assert put_res.json()["is_valid"] is True

                ex_res = client.post(f"/pipelines/{pid}/execute", json={"compute_mode": "full_async"})
                assert ex_res.status_code == 200, ex_res.text

                # Zero intermediate checkpoint Parquet files!
                assert list(temp_store.checkpoints_dir.rglob("*.parquet")) == []

                rows_res = client.get(
                    f"/datasets/{ds_id}/rows",
                    params={
                        "pipeline_id": pid,
                        "node_id": "reord_1",
                        "branch": "out",
                        "offset": 0,
                        "limit": 20,
                        "format": "json",
                    },
                )
                assert rows_res.status_code == 200, rows_res.text
                rows = rows_res.json()["rows"]
                assert len(rows) == 5  # row index 5 (id=6) dropped
                assert list(rows[0].keys())[:3] == ["product_name", "quantity", "id"]
                assert rows[0]["quantity"] == 99
                assert rows[1]["note"] is None

                # Test global filter parameter on /datasets/{id}/rows
                filt_res = client.get(
                    f"/datasets/{ds_id}/rows",
                    params={
                        "pipeline_id": pid,
                        "node_id": "reord_1",
                        "branch": "out",
                        "filters": '[{"column": "quantity", "op": "gt", "value": 10}]',
                        "format": "json",
                    },
                )
                assert filt_res.status_code == 200, filt_res.text
                assert len(filt_res.json()["rows"]) == 1
                assert filt_res.json()["rows"][0]["product_name"] == "Coffee"

                # Raw parquet untouched
                raw_df = pl.read_parquet(temp_store.full_parquet_path(ds_id))
                assert raw_df.height == 6
                assert "item" in raw_df.columns
                assert raw_df.filter(pl.col("id") == 1)["qty"][0] == 2

                # 3. Codegen parity & runnable Polars + DuckDB SQL
                work_dir = tmp / "codegen_excel"
                work_dir.mkdir(parents=True, exist_ok=True)
                raw_df.write_parquet(work_dir / "excel_ops.parquet")

                py_script = export_polars_script("excel_ops", nodes)
                old_cwd = Path.cwd()
                try:
                    os.chdir(work_dir)
                    exec(compile(py_script, "exported_excel.py", "exec"), {})
                finally:
                    os.chdir(old_cwd)
                out_df = pl.read_parquet(work_dir / "output.parquet")
                assert out_df.height == 5
                assert out_df.columns[:3] == ["product_name", "quantity", "id"]
                assert out_df.filter(pl.col("id") == 1)["quantity"][0] == 99
                assert out_df.filter(pl.col("id") == 2)["note"][0] is None

                sql = export_duckdb_sql("excel_ops", nodes)
                con = duckdb.connect(database=":memory:")
                try:
                    sql_local = sql.replace(
                        "read_parquet('excel_ops.parquet')",
                        f"read_parquet('{(work_dir / 'excel_ops.parquet').as_posix()}')",
                    )
                    duck_df = con.sql(sql_local).pl()
                    assert duck_df.height == 5
                    assert duck_df.columns[:3] == ["product_name", "quantity", "id"]
                finally:
                    con.close()

                sk = export_sklearn_pipeline("excel_ops", nodes)
                assert "rename(columns={'item': 'product_name'" in sk
            finally:
                ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store = old_stores
        finally:
            if prev_data_dir is None:
                os.environ.pop("WORKBENCH_DATA_DIR", None)
            else:
                os.environ["WORKBENCH_DATA_DIR"] = prev_data_dir
