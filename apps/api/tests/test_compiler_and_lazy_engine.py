from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import polars as pl
from fastapi.testclient import TestClient

from engine_core.dag.codegen import export_polars_script
from engine_core.dag.validator import validate_pipeline_dag
from engine_core.storage.local_store import LocalDatasetStore


def test_validator_sequence_schema_and_domain_rules() -> None:
    base_schema = {
        "amount": "DOUBLE",
        "neg_val": "DOUBLE",
        "country": "VARCHAR",
        "target": "BIGINT",
    }
    col_stats = {
        "amount": {"min": 1.0, "null_count": 2, "logical_type": "numeric"},
        "neg_val": {"min": -5.0, "null_count": 0, "logical_type": "numeric"},
        "country": {"min": None, "null_count": 0, "logical_type": "categorical"},
        "target": {"min": 0.0, "null_count": 0, "logical_type": "categorical"},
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
    split = {
        "node_key": "split_1",
        "schema_version": 1,
        "category": "split",
        "op_name": "split_dataset",
        "label": "Split",
        "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
        "params": {"strategy": "random", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}},
    }

    # 1. Pre-split stateful warning includes suggested_fix="insert_split_before"
    _, pre_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "sc_pre",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Scale",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "method": "robust"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "WARN_PRE_SPLIT_STATEFUL" and i.get("suggested_fix") == "insert_split_before" for i in pre_issues)

    # 2. scale_numeric -> clip_outliers on same col => ERR_SCALE_BEFORE_CLIP w/ swap_with_previous
    _, seq1 = validate_pipeline_dag(
        [
            src,
            split,
            {
                "node_key": "sc_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Scale",
                "inputs": [{"source_node_key": "split_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "method": "robust"},
            },
            {
                "node_key": "cl_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "clip_outliers",
                "label": "Clip",
                "inputs": [{"source_node_key": "sc_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "method": "iqr", "factor": 1.5},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_SCALE_BEFORE_CLIP" and i.get("suggested_fix") == "swap_with_previous" for i in seq1)

    # 3. scale_numeric -> fill_missing on same col => ERR_SCALE_BEFORE_IMPUTE
    _, seq2 = validate_pipeline_dag(
        [
            src,
            split,
            {
                "node_key": "sc_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Scale",
                "inputs": [{"source_node_key": "split_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "method": "standard"},
            },
            {
                "node_key": "imp_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "fill_missing",
                "label": "Impute",
                "inputs": [{"source_node_key": "sc_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "strategy": "median"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_SCALE_BEFORE_IMPUTE" and i["severity"] == "error" for i in seq2)

    # 4. encode_categorical -> clean_text on same col => ERR_ENCODE_BEFORE_CLEAN
    _, seq3 = validate_pipeline_dag(
        [
            src,
            split,
            {
                "node_key": "enc_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "encode_categorical",
                "label": "Encode",
                "inputs": [{"source_node_key": "split_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["country"], "method": "onehot"},
            },
            {
                "node_key": "cln_1",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "clean_text",
                "label": "Clean Text",
                "inputs": [{"source_node_key": "enc_1", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["country"], "mode": "strip_lower"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_ENCODE_BEFORE_CLEAN" for i in seq3)

    # 5. log1p on negative min <= -1 => ERR_NEGATIVE_DOMAIN
    _, dom_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "log_neg",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "log_transform",
                "label": "Log neg",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["neg_val"], "method": "log1p"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    assert any(i["code"] == "ERR_NEGATIVE_DOMAIN" and i["severity"] == "error" for i in dom_issues)

    # 6. Dropped column referenced downstream => ERR_MISSING_COLUMN; wrong dtype => ERR_INVALID_DTYPE
    _, schema_issues = validate_pipeline_dag(
        [
            src,
            {
                "node_key": "drp",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "drop_columns",
                "label": "Drop amount",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"]},
            },
            {
                "node_key": "use_drp",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "log_transform",
                "label": "Use dropped",
                "inputs": [{"source_node_key": "drp", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount"], "method": "log1p"},
            },
            {
                "node_key": "bad_dtype",
                "schema_version": 1,
                "category": "stateless_transform",
                "op_name": "clean_text",
                "label": "Clean numeric",
                "inputs": [{"source_node_key": "drp", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["neg_val"], "mode": "strip_lower"},
            },
        ],
        base_schema=base_schema,
        column_stats=col_stats,
    )
    codes = {i["code"] for i in schema_issues}
    assert "ERR_MISSING_COLUMN" in codes
    assert "ERR_INVALID_DTYPE" in codes


def test_lazy_zero_duplication_virtual_split_and_codegen_execution() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        prev_data_dir = os.environ.get("WORKBENCH_DATA_DIR")
        os.environ["WORKBENCH_DATA_DIR"] = str(tmp / "workbench_data")
        try:
            # Build dataset where last 20 rows (or random seed) verify strict train-only fitting
            df = pl.DataFrame(
                {
                    "id": list(range(1, 101)),
                    "ts": list(range(1, 101)),
                    "num_a": [float(i) if i <= 80 else 1_000_000.0 for i in range(1, 101)],
                    "num_b": [None if i % 10 == 0 else float(i * 2) for i in range(1, 101)],
                    "denom": [0.0 if i == 1 else 2.0 for i in range(1, 101)],
                    "cat": ["  US " if i % 2 == 0 else " de " for i in range(1, 101)],
                    "label": [i % 2 for i in range(1, 101)],
                }
            )
            csv_path = tmp / "lazy_test.csv"
            df.write_csv(csv_path)

            # Import app inside temp WORKBENCH_DATA_DIR context + point router stores to temp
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
                with csv_path.open("rb") as fh:
                    up = client.post("/datasets/upload", files={"file": ("lazy_test.csv", fh, "text/csv")})
                assert up.status_code == 201, up.text
                ds_id = up.json()["dataset_id"]

                pipe = client.get(f"/pipelines/dataset/{ds_id}").json()
                pid = pipe["pipeline_id"]
                src = pipe["nodes"][0]

                # Pipeline: Source -> Filter -> Formula (col / col zero-safe) -> Clean Text -> Time Split (80/10/10) -> Multi-col Impute -> Clip -> Scale
                nodes = [
                    src,
                    {
                        "node_key": "flt_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "filter_rows",
                        "label": "Filter id > 0",
                        "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                        "params": {"column": "id", "operator": "gt", "value": "0"},
                    },
                    {
                        "node_key": "fml_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "formula_column",
                        "label": "Ratio num_a / denom",
                        "inputs": [{"source_node_key": "flt_1", "source_port": "out", "target_port": "in"}],
                        "params": {
                            "left_column": "num_a",
                            "operator": "/",
                            "right_column": "denom",
                            "output_column": "ratio_ab",
                        },
                    },
                    {
                        "node_key": "cln_1",
                        "schema_version": 1,
                        "category": "stateless_transform",
                        "op_name": "clean_text",
                        "label": "Clean cat",
                        "inputs": [{"source_node_key": "fml_1", "source_port": "out", "target_port": "in"}],
                        "params": {"columns": ["cat"], "mode": "strip_lower"},
                    },
                    {
                        "node_key": "split_1",
                        "schema_version": 1,
                        "category": "split",
                        "op_name": "split_dataset",
                        "label": "Time Split 80/10/10",
                        "inputs": [{"source_node_key": "cln_1", "source_port": "out", "target_port": "in"}],
                        "params": {"strategy": "time_based", "time_column": "ts", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}},
                    },
                    {
                        "node_key": "imp_1",
                        "schema_version": 1,
                        "category": "stateful_fit_transform",
                        "op_name": "fill_missing",
                        "label": "Impute num_a & num_b",
                        "inputs": [{"source_node_key": "split_1", "source_port": "out", "target_port": "in"}],
                        "params": {"columns": ["num_a", "num_b"], "strategy": "median", "add_indicator": True},
                    },
                    {
                        "node_key": "clip_1",
                        "schema_version": 1,
                        "category": "stateful_fit_transform",
                        "op_name": "clip_outliers",
                        "label": "Clip num_a & num_b",
                        "inputs": [{"source_node_key": "imp_1", "source_port": "out", "target_port": "in"}],
                        "params": {"columns": ["num_a", "num_b"], "method": "iqr", "factor": 1.5},
                    },
                    {
                        "node_key": "scale_1",
                        "schema_version": 1,
                        "category": "stateful_fit_transform",
                        "op_name": "scale_numeric",
                        "label": "Scale num_a & num_b",
                        "inputs": [{"source_node_key": "clip_1", "source_port": "out", "target_port": "in"}],
                        "params": {"columns": ["num_a", "num_b"], "method": "standard"},
                    },
                ]

                put_res = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": nodes})
                assert put_res.status_code == 200, put_res.text
                put_data = put_res.json()
                assert put_data["is_valid"] is True
                assert put_data["leakage_status"] == "safe", put_data

                ex_res = client.post(f"/pipelines/{pid}/execute", json={"compute_mode": "sample_50k"})
                assert ex_res.status_code == 200, ex_res.text
                ex_data = ex_res.json()
                assert ex_data["leakage_status"] == "safe"

                # Guarantee 1: ZERO Parquet duplicates inside checkpoints directory!
                checkpoint_parquets = list(temp_store.checkpoints_dir.rglob("*.parquet"))
                assert checkpoint_parquets == [], f"Expected 0 checkpoint parquet files, found: {checkpoint_parquets}"

                # Guarantee 2: fit_state.json for scale_1 & clip_1 only saw train (1..80), NOT the 1,000,000 test outliers (81..100)!
                scale_status = next(s for s in ex_data["nodes_status"] if s["node_key"] == "scale_1")
                assert scale_status["row_counts"] == {"train": 80, "val": 10, "test": 10}
                scale_fit = json.loads((temp_store.checkpoint_dir(scale_status["cache_key"]) / "fit_state.json").read_text())
                assert scale_fit["columns"]["num_a"]["center"] <= 85.0  # mean ~ 40.5, NOT > 100k from test rows!

                # Guarantee 3: `__split` is stripped from user-facing API rows, zero-div gave None on row 0, and branches filter properly
                train_rows = client.get(
                    f"/datasets/{ds_id}/rows",
                    params={"pipeline_id": pid, "node_id": "scale_1", "branch": "train", "format": "json"},
                ).json()["rows"]
                val_rows = client.get(
                    f"/datasets/{ds_id}/rows",
                    params={"pipeline_id": pid, "node_id": "scale_1", "branch": "val", "format": "json"},
                ).json()["rows"]
                test_rows = client.get(
                    f"/datasets/{ds_id}/rows",
                    params={"pipeline_id": pid, "node_id": "scale_1", "branch": "test", "format": "json"},
                ).json()["rows"]
                assert len(train_rows) == 80
                assert len(val_rows) == 10
                assert len(test_rows) == 10
                assert "__split" not in train_rows[0]
                assert train_rows[0]["ratio_ab"] is None  # denom==0 on row 1 guarded safely
                assert train_rows[0]["cat"] in ("us", "de")  # clean_text normalized

                # Guarantee 4: Generated Polars script compiles and executes cleanly end-to-end
                script = export_polars_script("lazy_test", nodes)
                parquet_src = tmp / "lazy_test.parquet"
                df.write_parquet(parquet_src)
                prev_cwd = os.getcwd()
                os.chdir(tmp)
                try:
                    exec(compile(script, "generated_polars.py", "exec"), {})
                finally:
                    os.chdir(prev_cwd)
                assert (tmp / "train_output.parquet").exists()
                assert (tmp / "val_output.parquet").exists()
                assert (tmp / "test_output.parquet").exists()
                assert pl.read_parquet(tmp / "train_output.parquet").height == 80
            finally:
                ds_mod.store, pl_mod.store, vz_mod.store, ex_mod.store = old_stores
        finally:
            if prev_data_dir is None:
                os.environ.pop("WORKBENCH_DATA_DIR", None)
            else:
                os.environ["WORKBENCH_DATA_DIR"] = prev_data_dir
