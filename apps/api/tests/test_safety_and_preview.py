from __future__ import annotations

import ast
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from engine_core.ingestion.csv_to_parquet import generate_demo_csv
from workbench_api.main import app


def test_step1_and_step2_safety_and_preview() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = Path(tmpdir) / "safety_60k.csv"
        generate_demo_csv(csv_path, num_rows=60_000)

        client = TestClient(app)
        with csv_path.open("rb") as fh:
            up = client.post("/datasets/upload", files={"file": ("safety_60k.csv", fh, "text/csv")})
        assert up.status_code == 201, up.text
        report = up.json()
        ds_id = report["dataset_id"]

        cols = {c["name"]: c for c in report["columns"]}
        # 1. Binary integer column auto-detected as categorical + target; unique ID auto-flagged as id
        assert cols["is_flagged"]["logical_type"] == "categorical", cols["is_flagged"]
        assert cols["is_flagged"]["semantic_role"] == "target", cols["is_flagged"]
        assert cols["transaction_id"]["semantic_role"] == "id", cols["transaction_id"]

        # 2. Manual schema override endpoint
        patch_res = client.patch(
            f"/datasets/{ds_id}/schema",
            json={"overrides": [{"column": "tenure_days", "semantic_role": "ignore"}]},
        )
        assert patch_res.status_code == 200, patch_res.text
        patched_cols = {c["name"]: c for c in patch_res.json()["columns"]}
        assert patched_cols["tenure_days"]["semantic_role"] == "ignore"

        # 3. Pipeline init & three-state leakage validation
        pipe = client.get(f"/pipelines/dataset/{ds_id}").json()
        pid = pipe["pipeline_id"]
        src_node = pipe["nodes"][0]

        # 3a. Pre-split stateful scale on ID column -> warning_pre_split + WARN_MUTATING_ID_OR_TARGET
        pre_split_nodes = [
            src_node,
            {
                "node_key": "scale_pre",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "RobustScale pre-split",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount_usd", "transaction_id"], "method": "robust"},
            },
        ]
        put_warn = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": pre_split_nodes}).json()
        assert put_warn["is_valid"] is True
        assert put_warn["leakage_status"] == "warning_pre_split"
        codes = {i["code"] for i in put_warn["validation_errors"]}
        assert "WARN_PRE_SPLIT_STATEFUL" in codes
        assert "WARN_MUTATING_ID_OR_TARGET" in codes

        # 3b. Runnable Sklearn codegen even WITHOUT split node
        sk_pre = client.post("/export/code", json={"dataset_id": ds_id, "pipeline_id": pid, "format": "sklearn_pipeline"}).json()
        ast.parse(sk_pre["content"])  # Must be syntactically valid Python
        assert "X_train, X_test" in sk_pre["content"]
        assert "transaction_id" in sk_pre["content"]  # Dropped via ID/Ignore exclusion

        # 4. Deterministic rule metadata stripping for SHA-256 cache
        nodes_no_rule = [
            src_node,
            {
                "node_key": "scale_rule",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Scale all numeric",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"columns": ["amount_usd", "velocity_24h"], "method": "robust"},
            },
        ]
        nodes_with_rule = [
            src_node,
            {
                "node_key": "scale_rule",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Scale all numeric",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {
                    "columns": ["amount_usd", "velocity_24h"],
                    "method": "robust",
                    "selection_rule": "all_numeric_features",
                },
            },
        ]
        g1 = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": nodes_no_rule}).json()
        g2 = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": nodes_with_rule}).json()
        assert g1["nodes_status"][1]["cache_key"] == g2["nodes_status"][1]["cache_key"]

        # Reset pipeline to source-only before preview tests
        client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": [src_node]})

        # 5. Ghost Diff Preview: multi-column fill_missing (median + indicator)
        prev_fill = client.post(
            f"/pipelines/{pid}/preview",
            json={
                "dataset_id": ds_id,
                "base_node_key": "src_dataset",
                "offset": 0,
                "limit": 100,
                "candidate_node": {
                    "node_key": "prev_fill_1",
                    "schema_version": 1,
                    "category": "stateful_fit_transform",
                    "op_name": "fill_missing",
                    "label": "Preview Impute",
                    "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                    "params": {"columns": ["amount_usd"], "strategy": "median", "add_indicator": True},
                },
            },
        )
        assert prev_fill.status_code == 200, prev_fill.text
        pf_data = prev_fill.json()
        assert pf_data["leakage_status"] == "warning_pre_split"
        assert pf_data["impact_summary"]["cells_modified"] > 0
        assert "amount_usd_is_missing" in pf_data["impact_summary"]["columns_added"]
        assert len(pf_data["ghost_diff"]["modified_cells"]) > 0

        # Ensure preview did NOT mutate saved pipeline
        pipe_after = client.get(f"/pipelines/dataset/{ds_id}").json()
        assert len(pipe_after["nodes"]) == 1

        # 6. Ghost Diff Preview: filter_rows dropped rows
        prev_filter = client.post(
            f"/pipelines/{pid}/preview",
            json={
                "dataset_id": ds_id,
                "base_node_key": "src_dataset",
                "offset": 0,
                "limit": 50,
                "candidate_node": {
                    "node_key": "prev_flt_1",
                    "schema_version": 1,
                    "category": "stateless_transform",
                    "op_name": "filter_rows",
                    "label": "Preview Filter",
                    "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                    "params": {"column": "country", "operator": "eq", "value": "US"},
                },
            },
        )
        assert prev_filter.status_code == 200, prev_filter.text
        assert prev_filter.json()["impact_summary"]["rows_dropped"] > 0
        assert len(prev_filter.json()["ghost_diff"]["dropped_row_indices"]) > 0

        # 7. Safe SQL Formula Expression (Polars pl.sql_expr, zero eval()) + injection rejection
        prev_formula = client.post(
            f"/pipelines/{pid}/preview",
            json={
                "dataset_id": ds_id,
                "base_node_key": "src_dataset",
                "offset": 0,
                "limit": 20,
                "candidate_node": {
                    "node_key": "prev_fml_1",
                    "schema_version": 1,
                    "category": "stateless_transform",
                    "op_name": "formula_column",
                    "label": "Preview Formula",
                    "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                    "params": {
                        "output_column": "amt_per_day",
                        "expression": "COALESCE(amount_usd, 0) / (tenure_days + 1)",
                    },
                },
            },
        )
        assert prev_formula.status_code == 200, prev_formula.text
        assert "amt_per_day" in prev_formula.json()["impact_summary"]["columns_added"]

        bad_formula = client.post(
            f"/pipelines/{pid}/preview",
            json={
                "dataset_id": ds_id,
                "base_node_key": "src_dataset",
                "candidate_node": {
                    "node_key": "bad_fml",
                    "schema_version": 1,
                    "category": "stateless_transform",
                    "op_name": "formula_column",
                    "label": "Bad Formula",
                    "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                    "params": {
                        "output_column": "hack",
                        "expression": "1; DROP TABLE users",
                    },
                },
            },
        )
        assert bad_formula.status_code == 400

        print("PASS: Step 1 & Step 2 (Semantic roles, overrides, 3-state leakage validator, runnable codegen, safe formula, and Ghost Diff preview) verified.")


if __name__ == "__main__":
    test_step1_and_step2_safety_and_preview()
