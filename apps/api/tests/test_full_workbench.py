from __future__ import annotations

import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from engine_core.ingestion.csv_to_parquet import generate_demo_csv
from workbench_api.main import app


def test_dag_leakage_cache_viz_stats_export() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = Path(tmpdir) / "demo_60k.csv"
        generate_demo_csv(csv_path, num_rows=60_000)

        client = TestClient(app)
        with csv_path.open("rb") as fh:
            up = client.post("/datasets/upload", files={"file": ("demo_60k.csv", fh, "text/csv")})
        assert up.status_code == 201, up.text
        ds = up.json()
        ds_id = ds["dataset_id"]

        # 1. Init pipeline
        gp = client.get(f"/pipelines/dataset/{ds_id}")
        assert gp.status_code == 200
        pipe = gp.json()
        pid = pipe["pipeline_id"]

        # 2. Leakage rejection test: stateful node trying to fit on 'test' port
        leaky_nodes = [
            pipe["nodes"][0],
            {
                "node_key": "split_1",
                "schema_version": 1,
                "category": "split",
                "op_name": "split_stratified",
                "label": "Stratified Split",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"strategy": "stratified", "target_column": "is_flagged", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}},
            },
            {
                "node_key": "scale_leaky",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "Leaky Scaler",
                "inputs": [
                    {"source_node_key": "split_1", "source_port": "test", "target_port": "fit_ref"},
                    {"source_node_key": "split_1", "source_port": "test", "target_port": "transform_target"},
                ],
                "params": {"columns": ["amount_usd"], "method": "robust"},
            },
        ]
        put_bad = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": leaky_nodes})
        assert put_bad.status_code == 200
        assert put_bad.json()["is_valid"] is False
        assert put_bad.json()["validation_errors"][0]["code"] == "ERR_DATA_LEAKAGE_DETECTED"

        exec_bad = client.post(f"/pipelines/{pid}/execute", json={"compute_mode": "full_async"})
        assert exec_bad.status_code == 422

        # 3. Valid leakage-safe DAG: Source -> Fill Missing -> Split -> RobustScaler (fit on train, apply train & test)
        valid_nodes = [
            pipe["nodes"][0],
            {
                "node_key": "fill_amt",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "fill_missing",
                "label": "Impute amount_usd (median)",
                "inputs": [{"source_node_key": "src_dataset", "source_port": "out", "target_port": "in"}],
                "params": {"column": "amount_usd", "strategy": "median", "add_indicator": True},
            },
            {
                "node_key": "split_1",
                "schema_version": 1,
                "category": "split",
                "op_name": "split_stratified",
                "label": "Stratified Split 80/10/10",
                "inputs": [{"source_node_key": "fill_amt", "source_port": "out", "target_port": "in"}],
                "params": {"strategy": "stratified", "target_column": "is_flagged", "ratios": {"train": 0.8, "val": 0.1, "test": 0.1}},
            },
            {
                "node_key": "scale_1",
                "schema_version": 1,
                "category": "stateful_fit_transform",
                "op_name": "scale_numeric",
                "label": "RobustScaler (fit train)",
                "inputs": [
                    {"source_node_key": "split_1", "source_port": "train", "target_port": "fit_ref"},
                    {"source_node_key": "split_1", "source_port": "train", "target_port": "transform_target"},
                    {"source_node_key": "split_1", "source_port": "test", "target_port": "transform_target"},
                ],
                "params": {"columns": ["amount_usd", "tenure_days"], "method": "robust"},
            },
        ]
        put_ok = client.put(f"/pipelines/{pid}/graph", json={"dataset_id": ds_id, "nodes": valid_nodes})
        assert put_ok.status_code == 200
        assert put_ok.json()["is_valid"] is True

        exec_1 = client.post(f"/pipelines/{pid}/execute", json={"compute_mode": "full_async"})
        assert exec_1.status_code == 200, exec_1.text
        res_1 = exec_1.json()
        assert all(s["cache_hit"] is False for s in res_1["nodes_status"])

        # Re-execute -> all 4 nodes must hit SHA-256 checkpoint cache!
        exec_2 = client.post(f"/pipelines/{pid}/execute", json={"compute_mode": "full_async"})
        assert exec_2.status_code == 200
        assert all(s["cache_hit"] is True for s in exec_2.json()["nodes_status"])

        # Time-travel rows at split_1 test branch
        tt_rows = client.get(
            f"/datasets/{ds_id}/rows",
            params={"pipeline_id": pid, "node_id": "scale_1", "branch": "test", "mode": "full_async", "limit": 20, "format": "json"},
        )
        assert tt_rows.status_code == 200
        assert len(tt_rows.json()["rows"]) == 20

        # 4. Viz (>50k scatter switches to binned_2d!)
        v_scatter = client.post(
            "/viz/aggregate",
            json={
                "dataset_id": ds_id,
                "mode": "full_async",
                "chart_type": "scatter",
                "encodings": {"x": {"column": "tenure_days"}, "y": {"column": "velocity_24h"}},
            },
        )
        assert v_scatter.status_code == 200, v_scatter.text
        assert v_scatter.json()["render_strategy"] == "binned_2d"
        assert v_scatter.json()["threshold_triggered"] is True

        v_cube = client.post(
            "/viz/cube/query",
            json={
                "dataset_id": ds_id,
                "mode": "sample_50k",
                "active_brush": {"column": "country", "values": ["US", "DE"]},
                "views": [{"view_id": "seg", "group_by": ["segment"]}],
            },
        )
        assert v_cube.status_code == 200
        assert len(v_cube.json()["views"]["seg"]) == 4

        # Multi-feature visualizations: Pairplot, Parallel Coords, Contingency, Time-Series, Stacked Bar, Spearman Corr
        for payload in [
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "scatter", "encodings": {"x": {"column": "tenure_days"}, "y": {"column": "amount_usd"}, "color": {"column": "segment"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "pairplot", "encodings": {"columns": ["amount_usd", "tenure_days", "velocity_24h"], "color": {"column": "segment"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "parallel_coords", "encodings": {"columns": ["amount_usd", "tenure_days", "velocity_24h"], "color": {"column": "country"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "contingency", "encodings": {"x": {"column": "country"}, "y": {"column": "segment"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "timeseries", "encodings": {"x": {"column": "event_ts"}, "y": {"column": "amount_usd"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "bar", "encodings": {"x": {"column": "country"}, "y": {"column": "amount_usd", "agg": "avg"}, "color": {"column": "segment"}}},
            {"dataset_id": ds_id, "mode": "sample_50k", "chart_type": "heatmap_corr", "encodings": {"columns": ["amount_usd", "tenure_days", "velocity_24h"], "method": "spearman"}},
        ]:
            rv = client.post("/viz/aggregate", json=payload)
            assert rv.status_code == 200, f"{payload['chart_type']} failed: {rv.text}"

        # 5. Stats Lab (Hypothesis + VIF + PCA)
        st_mw = client.post(
            "/stats/hypothesis",
            json={
                "dataset_id": ds_id,
                "test": "mann_whitney_u",
                "params": {"value_column": "amount_usd", "group_column": "segment", "group_a": "enterprise", "group_b": "trial"},
            },
        )
        assert st_mw.status_code == 200, st_mw.text
        assert "p_value" in st_mw.json()

        st_pca = client.post(
            "/stats/diagnostics",
            json={"dataset_id": ds_id, "kind": "pca", "columns": ["amount_usd", "tenure_days", "velocity_24h"]},
        )
        assert st_pca.status_code == 200, st_pca.text
        assert len(st_pca.json()["data"]["explained_variance_ratio"]) >= 2

        # 6. Exports
        ex_sk = client.post("/export/code", json={"dataset_id": ds_id, "pipeline_id": pid, "format": "sklearn_pipeline"})
        assert ex_sk.status_code == 200
        assert "ColumnTransformer" in ex_sk.json()["content"]

        ex_html = client.post("/export/report", json={"dataset_id": ds_id, "pipeline_id": pid})
        assert ex_html.status_code == 200
        assert "EDA &amp; Pipeline Report" in ex_html.text

        print("PASS: Leakage check, SHA-256 cache hit, >50k 2D Viz, Mosaic Cube, Stats Lab, and Exports all verified.")


if __name__ == "__main__":
    test_dag_leakage_cache_viz_stats_export()
