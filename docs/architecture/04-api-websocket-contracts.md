# 04 — API & WebSocket Contracts

## 1. Conventions & Common Headers

- **Base URL:** `/api/v1`
- **Authentication:** `Authorization: Bearer <oauth2_jwt>` (embeds `sub`, `org_id`, `email`)
- **Workspace Scope:** `X-Workspace-Id: <uuid>` (required on project/dataset/pipeline operations)
- **Idempotency:** `Idempotency-Key: <uuid>` supported on all `POST` endpoints that enqueue async jobs
- **Standard Error Envelope:**
  ```json
  {
    "error": {
      "code": "ERR_DATA_LEAKAGE_DETECTED",
      "message": "Stateful node 'scale_1' cannot fit on 'test' split port.",
      "details": { "node_key": "scale_1", "port": "test" },
      "request_id": "req_01JXYZ..."
    }
  }
  ```

---

## 2. REST API Endpoints

### A. Ingestion & Health Check

#### `POST /api/v1/datasets/upload/init`
Creates a `dataset` + initial `dataset_version` (`pending_upload`) and returns S3 presigned multipart upload URLs.
- **Request:**
  ```json
  {
    "project_id": "uuid",
    "name": "transactions_2025.csv",
    "source_type": "csv",
    "file_size_bytes": 4294967296,
    "part_size_bytes": 67108864
  }
  ```
- **Response (`201 Created`):**
  ```json
  {
    "dataset_id": "uuid",
    "version_id": "uuid",
    "upload_id": "s3_multipart_id",
    "presigned_parts": [
      { "part_number": 1, "url": "https://s3..." }
    ]
  }
  ```

#### `POST /api/v1/datasets/{dataset_id}/versions/{version_id}/complete`
Finalizes S3 multipart upload and enqueues `ingest` + `health_check` async job.
- **Request:** `{ "upload_id": "string", "parts": [{ "part_number": 1, "etag": "..." }] }`
- **Response (`202 Accepted`):** `{ "job_id": "uuid", "status": "queued" }`

#### `POST /api/v1/datasets/connectors/ingest`
Triggers ingestion from `postgres`, `mysql`, `s3`, `gcs`, or `rest`.
- **Request:**
  ```json
  {
    "project_id": "uuid",
    "name": "prod_events",
    "source_type": "postgres",
    "connector_config_id": "uuid",
    "query": "SELECT * FROM analytics.events WHERE event_date >= '2025-01-01'"
  }
  ```
- **Response (`202 Accepted`):** `{ "dataset_id": "uuid", "version_id": "uuid", "job_id": "uuid" }`

#### `GET /api/v1/datasets/{dataset_id}/versions/{version_id}/health`
Returns schema, streaming profile sketches, and YData-style health alerts.
- **Response (`200 OK`):**
  ```json
  {
    "version_id": "uuid",
    "status": "ready",
    "row_count": 48500000,
    "column_count": 32,
    "columns": [
      {
        "name": "amount_usd",
        "logical_type": "numeric",
        "physical_type": "float64",
        "inferred_format": "currency_usd",
        "null_pct": 0.012,
        "unique_est": 1842100,
        "moments": { "mean": 142.8, "std": 410.2, "skewness": 6.41, "kurtosis": 51.2 },
        "quantiles": { "min": 0.01, "p25": 19.5, "p50": 54.0, "p75": 138.0, "max": 98200.0 },
        "histogram": { "edges": [0, 50, 100, "..."], "counts": [18200100, 12100400, "..."] }
      }
    ],
    "alerts": [
      { "code": "HIGH_SKEWNESS", "severity": "warning", "column": "amount_usd", "metric": 6.41, "message": "Right-skewed distribution (skew=6.41); consider Log/Yeo-Johnson." },
      { "code": "HIGH_CARDINALITY", "severity": "info", "column": "session_id", "metric": 0.992, "message": "99.2% unique values." }
    ]
  }
  ```

---

### B. Zero-Copy Grid & Step Time-Travel

#### `GET /api/v1/datasets/{dataset_id}/versions/{version_id}/rows`
Serves virtualised 500-row table slices as **zero-copy Apache Arrow IPC binary stream** (supports inspecting any historical DAG step via `node_id` + `pipeline_id`).
- **Query Params:**
  - `offset` (`int`, default `0`)
  - `limit` (`int`, default `500`, max `500`)
  - `mode` (`sample_50k` | `full_async`, default `sample_50k`)
  - `columns` (`csv` list of projected columns, optional)
  - `pipeline_id` & `node_id` (optional — enables Left Sidebar Applied Steps time-travel)
  - `branch` (`out` | `train` | `val` | `test`, default `out`)
  - `sort_by` & `sort_dir` (`asc` | `desc`, optional)
- **Response (`200 OK`):**
  - Headers:
    - `Content-Type: application/vnd.apache.arrow.stream`
    - `X-Total-Rows: 48500000`
    - `X-Compute-Mode: sample_50k`
    - `X-Cache-Key: sha256_or_raw`
  - Body: Raw Arrow IPC stream bytes decoded directly by `apache-arrow` in browser.

---

### C. High-Density Visualisation & Cross-Filtering

#### `POST /api/v1/viz/aggregate`
Computes server-side chart aggregations. Automatically switches scatter plots `> 50,000` points to Datashader-style 2D binning/rasterisation.
- **Request:**
  ```json
  {
    "dataset_version_id": "uuid",
    "pipeline_id": "uuid",
    "node_id": "node_scale_1",
    "mode": "full_async",
    "chart_type": "scatter",
    "encodings": {
      "x": { "column": "tenure_days", "bins": 256 },
      "y": { "column": "amount_usd", "bins": 256 },
      "color": { "column": "segment", "agg": "count" }
    },
    "filters": [
      { "column": "country", "op": "in", "value": ["US", "DE", "IN"] }
    ],
    "viewport": { "width": 800, "height": 480 }
  }
  ```
- **Response (`200 OK` when fast/cached, or `202 Accepted` with `job_id` for full-dataset uncached raster):**
  ```json
  {
    "render_strategy": "raster_2d",
    "total_points": 48500000,
    "threshold_triggered": true,
    "raster": {
      "image_base64_png": "iVBORw0KGgo...",
      "x_domain": [0, 3650],
      "y_domain": [0.01, 98200.0],
      "bin_density_max": 184220
    }
  }
  ```

#### `POST /api/v1/viz/cube/query`
Millisecond Mosaic-pattern cross-filter query over pre-aggregated data cubes.
- **Request:**
  ```json
  {
    "dataset_version_id": "uuid",
    "active_brush": { "column": "age", "range": [25, 40] },
    "views": [
      { "view_id": "hist_income", "group_by": ["income_bin"], "metrics": ["count"] },
      { "view_id": "bar_channel", "group_by": ["channel"], "metrics": ["count", "avg:spend"] }
    ]
  }
  ```
- **Response (`200 OK`):**
  ```json
  {
    "query_time_ms": 18,
    "views": {
      "hist_income": [{ "income_bin": "50k-75k", "count": 142100 }],
      "bar_channel": [{ "channel": "mobile", "count": 310200, "avg_spend": 68.4 }]
    }
  }
  ```

---

### D. Mathematical & Statistical Analysis Lab

#### `POST /api/v1/stats/hypothesis`
Runs parametric, non-parametric, normality, or categorical hypothesis tests.
- **Request:**
  ```json
  {
    "dataset_version_id": "uuid",
    "node_id": null,
    "mode": "sample_50k",
    "test": "mann_whitney_u",
    "params": {
      "value_column": "session_duration_s",
      "group_column": "variant",
      "group_a": "control",
      "group_b": "treatment",
      "alpha": 0.05,
      "alternative": "two-sided"
    }
  }
  ```
- **Response (`200 OK`):**
  ```json
  {
    "test": "mann_whitney_u",
    "statistic": 284190112.0,
    "p_value": 0.000142,
    "significant": true,
    "effect_size": { "name": "rank_biserial_r", "value": 0.14 },
    "group_summaries": {
      "control": { "n": 24800, "median": 112.0, "iqr": 84.0 },
      "treatment": { "n": 25200, "median": 131.5, "iqr": 92.0 }
    }
  }
  ```

#### `POST /api/v1/stats/diagnostics`
Computes `vif`, `mutual_info`, `correlation_matrix`, `pca`, `tsne`, or `umap`. Returns `200 OK` on fast sample runs or `202 Accepted` + `job_id` for async full-dataset/manifold runs.

---

### E. Pipeline DAG, Validation & Execution

#### `PUT /api/v1/pipelines/{pipeline_id}/graph`
Saves updated React Flow nodes and edges (`PipelineNode[]` + `edges[]`) and returns instant dry-run validation + SHA-256 cache-hit preview.
- **Response (`200 OK`):**
  ```json
  {
    "revision": 14,
    "is_valid": true,
    "validation_errors": [],
    "nodes_status": [
      { "node_key": "src_txn", "cache_key": "e3b0...", "cache_hit": true },
      { "node_key": "split_1", "cache_key": "91fa...", "cache_hit": true },
      { "node_key": "scale_1", "cache_key": "44cd...", "cache_hit": false }
    ]
  }
  ```

#### `POST /api/v1/pipelines/{pipeline_id}/execute`
Executes DAG up to `target_node_key` (or all sinks) in `sample_50k` or `full_async` mode.
- **Request:** `{ "mode": "full_async", "target_node_key": "scale_1" }`
- **Response (`202 Accepted`):** `{ "job_id": "uuid", "cached_nodes": ["src_txn", "split_1"], "pending_nodes": ["scale_1"] }`

---

### F. Reproducibility, Exports & Jobs

- `POST /api/v1/export/code` -> `{ "format": "sklearn_pipeline" | "polars" | "duckdb_sql" | "json_recipe", "pipeline_id": "uuid" }` -> `200 OK` `{ "filename": "pipeline.py", "content": "..." }`
- `POST /api/v1/export/data` -> `{ "pipeline_id": "uuid", "node_id": "uuid", "branch": "train", "format": "parquet" | "csv" | "feather" }` -> `202 Accepted` `{ "job_id": "uuid" }`
- `POST /api/v1/export/report` -> `{ "dataset_version_id": "uuid", "pipeline_id": "uuid", "format": "html" | "pdf" }` -> `202 Accepted` `{ "job_id": "uuid" }`
- `GET /api/v1/jobs/{job_id}` -> Job status, progress, result summary, signed download URL (if export).
- `DELETE /api/v1/jobs/{job_id}` -> Cancels queued/running job and revokes worker task.

---

## 3. WebSocket Contract

- **Endpoint:** `wss://<host>/ws/v1/projects/{project_id}/events?token=<short_lived_ws_ticket>`
- **Heartbeat:** Client sends `{ "type": "ping" }` every 25s; server replies `{ "type": "pong", "ts": "..." }`.

### Server-to-Client Event Payloads

```json
// 1. Job queued
{
  "type": "job.queued",
  "ts": "2026-12-01T18:00:00Z",
  "payload": { "job_id": "uuid", "job_type": "dag_execute", "position": 1 }
}

// 2. Streaming progress update
{
  "type": "job.progress",
  "ts": "2026-12-01T18:00:04Z",
  "payload": {
    "job_id": "uuid",
    "progress_pct": 42,
    "stage": "executing_node:impute_mice",
    "rows_processed": 20370000,
    "total_rows": 48500000,
    "eta_seconds": 19
  }
}

// 3. Individual DAG node materialized
{
  "type": "job.node_completed",
  "ts": "2026-12-01T18:00:09Z",
  "payload": {
    "job_id": "uuid",
    "pipeline_id": "uuid",
    "node_key": "scale_1",
    "cache_key": "44cd91a0...",
    "cache_hit": false,
    "duration_ms": 4820,
    "row_count": 38800000
  }
}

// 4. Job succeeded
{
  "type": "job.completed",
  "ts": "2026-12-01T18:00:15Z",
  "payload": {
    "job_id": "uuid",
    "job_type": "export_report",
    "download_url": "https://s3.../signed-report.pdf",
    "summary": { "nodes_executed": 3, "nodes_cached": 2 }
  }
}

// 5. Job failed
{
  "type": "job.failed",
  "ts": "2026-12-01T18:00:12Z",
  "payload": {
    "job_id": "uuid",
    "error_code": "ERR_MEMORY_LIMIT_EXCEEDED",
    "message": "UMAP exceeded 16 GB worker limit on 48.5M rows; enable Interactive Sample (50k) or pre-filter/PCA.",
    "retryable": false
  }
}

// 6. Ingestion health report ready
{
  "type": "dataset.health_ready",
  "ts": "2026-12-01T18:01:02Z",
  "payload": {
    "dataset_id": "uuid",
    "version_id": "uuid",
    "alert_count": 4
  }
}
```
