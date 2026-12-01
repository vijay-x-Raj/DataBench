# 01 — High-Level System Architecture

## 1. Architectural Overview

The Cloud SaaS Data Workbench is designed around a **control-plane / compute-plane split** with strict out-of-core execution guarantees so the browser never downloads raw 10M–100M+ row datasets or blocks on synchronous Pandas calls.

- **Presentation Layer (`apps/web`):** Next.js (App Router) client maintaining UI state in Zustand, server cache in TanStack Query, virtualised 500-row data pages decoded directly from binary **Apache Arrow IPC** streams (`apache-arrow` JS), WebGL/Canvas rendering via Apache ECharts / Vega-Lite, and a node-based DAG editor on React Flow.
- **Control & Interactive Compute Plane (`apps/api`):** FastAPI service handling OAuth2/SSO JWT verification, RBAC + PostgreSQL Row-Level Security (RLS) session scoping, tier quota checks, sub-second interactive queries over **50k-row samples** or **pre-aggregated Parquet/DuckDB cubes**, and WebSocket fan-out from Redis Pub/Sub.
- **Async Heavy Compute Plane (`apps/worker`):** Horizontally auto-scaled Python worker pools (ARQ / Celery over Redis) running out-of-core **Polars (`LazyFrame` streaming)**, **DuckDB** (disk-spilling SQL), **Scikit-learn**, **PyOD**, **Imbalanced-learn**, **UMAP**, and **Datashader-pattern** rasterisation against tenant-scoped **S3/MinIO** Parquet checkpoints.
- **Persistence & State:**
  - **PostgreSQL 16+:** Multi-tenant metadata, RBAC, dataset versions, pipeline DAG definitions, job state, and compliance audit trails (protected by RLS).
  - **S3 / MinIO:** Immutable compressed Apache Parquet raw versions, SHA-256 content-addressed DAG node checkpoints, fitted ML state artifacts (`fit_state`), and exported reports.
  - **Redis 7+:** Job broker queues (priority lanes: `interactive-high`, `batch-default`, `heavy-ml`), WebSocket progress Pub/Sub channels, and hot metadata/sketch cache.

---

## 2. System Architecture Diagram

```mermaid
flowchart TB
    subgraph Browser["Browser Client (Next.js + TypeScript)"]
        UI["Workspace Shell<br/>(Zustand + TanStack Query)"]
        Grid["TanStack Table<br/>(Arrow IPC 500-row pages)"]
        Charts["Chart Studio<br/>(ECharts / Vega-Lite WebGL)"]
        Canvas["Pipeline Canvas<br/>(React Flow DAG)"]
        WSClient["WebSocket Client"]
    end

    subgraph Edge["API & Realtime Gateway (apps/api - FastAPI)"]
        Auth["OAuth2/SSO JWT +<br/>RBAC & Quota Middleware"]
        REST["REST Endpoints<br/>(/datasets, /viz, /stats, /pipelines, /export)"]
        InteractiveEngine["Interactive Engine<br/>(DuckDB + Polars Lazy 50k / Cubes)"]
        WSServer["WebSocket Manager<br/>(Redis Pub/Sub Bridge)"]
    end

    subgraph DataStores["State & Object Storage"]
        PG[("PostgreSQL 16+<br/>(Metadata, DAGs, Jobs, Audit + RLS)")]
        Redis[("Redis 7+<br/>(Queues, Pub/Sub, Sketch Cache)")]
        S3[("S3 / MinIO<br/>(Parquet Versions, SHA-256 Checkpoints,<br/>Fitted States, Exports)")]
    end

    subgraph Workers["Distributed Async Compute (apps/worker - K8s HPA/KEDA)"]
        IngestWorker["Ingestion & Health Worker<br/>(Streaming Parquet + HLL/T-Digest/Welford)"]
        DagWorker["DAG & ML Worker<br/>(Polars Streaming, Sklearn, PyOD, Imblearn)"]
        VizStatsWorker["Viz & Stats Worker<br/>(2D Rasterizer, UMAP, MICE, Reports)"]
    end

    subgraph Telemetry["Observability"]
        OTel["OpenTelemetry + Prometheus + Structured Logs"]
    end

    UI --> REST
    Grid -->|"Binary Arrow IPC"| REST
    Charts -->|"Compact JSON / Raster PNG"| REST
    Canvas --> REST
    WSClient <-->|"Progress & Node Events"| WSServer

    REST --> Auth
    Auth --> InteractiveEngine
    Auth --> PG
    InteractiveEngine -->|"Read Parquet / Cubes"| S3
    InteractiveEngine <-->|"Cached Sketches"| Redis
    REST -->|"Enqueue Heavy Jobs"| Redis
    WSServer <-->|"Subscribe job:{id}"| Redis

    Redis --> IngestWorker
    Redis --> DagWorker
    Redis --> VizStatsWorker

    IngestWorker <--> S3
    DagWorker <--> S3
    VizStatsWorker <--> S3
    IngestWorker --> PG
    DagWorker --> PG
    VizStatsWorker --> PG
    DagWorker -->|"Publish Progress"| Redis
    VizStatsWorker -->|"Publish Progress"| Redis

    Edge -.-> OTel
    Workers -.-> OTel
```

---

## 3. Request Flows: Interactive vs. Async Execution

### 3.1 Mode Switching Contract (`Interactive Sample: 50k` vs. `Full Dataset Async`)

Every dataset version maintains two materialized data references in S3:
1. **`full.parquet`**: Full Zstd-compressed Parquet dataset (10M–100M+ rows, partitioned into 128 MB row groups with Parquet min/max column statistics and Bloom filters on high-cardinality IDs).
2. **`sample_50k.parquet`**: Deterministically stratified/reservoir-sampled 50,000-row Parquet slice created at ingestion time (cached alongside `full.parquet`).

| Operation | `Interactive Sample (50k)` | `Full Dataset Async (10M–100M+)` |
|---|---|---|
| **Grid Paging (500 rows)** | FastAPI DuckDB range scan on `sample_50k.parquet` or cached step checkpoint -> Arrow IPC (< 50 ms) | FastAPI DuckDB `LIMIT 500 OFFSET k` against row-group-indexed `full.parquet` or checkpoint -> Arrow IPC (< 150 ms) |
| **Column Profile Cards** | Pre-computed at ingestion/checkpoint via single-pass sketches (instant JSON) | Same streaming sketches computed once per checkpoint; exact re-scan runs as async job |
| **Scatter Plot <= 50k pts** | Compact JSON coordinates directly from `sample_50k` | Auto-switches to server-side 2D binning / Datashader rasterisation |
| **Scatter Plot > 50k pts** | N/A (sample capped at 50k) | Server-side 2D density grid / PNG raster + hover bin stats via worker |
| **Cross-Filtering / Brushing** | DuckDB pre-aggregated **Mosaic data cubes** in memory/local NVMe cache (< 30 ms) | Cube built asynchronously once per dataset/checkpoint; queries execute in < 50 ms against cube |
| **Heavy ML / Stats (UMAP, MICE, Isolation Forest)** | Sync on 50k sample if runtime < 3 s; else async | Dispatched to `heavy-ml` worker queue (`202 Accepted` + `job_id` + WebSocket stream) |

---

### 3.2 Flow A: Interactive Query & Cross-Filtering Sequence

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Web as Next.js Client
    participant API as FastAPI (apps/api)
    participant Redis as Redis Cache
    participant S3 as S3 / MinIO

    User->>Web: Drag brush selection on Histogram (Chart Studio)
    Web->>API: POST /api/v1/viz/cube/query (filters + encodings, mode=sample_50k)
    API->>API: Verify JWT, RBAC (Viewer+), set PG RLS context
    API->>Redis: Check cube/query hash cache
    alt Cache Hit
        Redis-->>API: Compact aggregated bins JSON
    else Cache Miss
        API->>S3: DuckDB HTTPFS range-read of pre-aggregated Mosaic cube / sample_50k.parquet
        S3-->>API: Columnar row groups (projected columns only)
        API->>API: Execute DuckDB GROUP BY / histogram binning
        API->>Redis: Store result (TTL 300s)
    end
    API-->>Web: 200 OK (Compact JSON bins)
    Web-->>User: Linked charts update in < 50 ms

    User->>Web: Scroll Virtualised Grid to row 15,000
    Web->>API: GET /api/v1/datasets/{id}/versions/{vid}/rows?offset=15000&limit=500
    API->>S3: DuckDB/PyArrow slice 500 rows (only visible columns)
    API-->>Web: 200 OK (application/vnd.apache.arrow.stream)
    Web->>Web: Zero-copy decode via apache-arrow -> TanStack Table render
```

---

### 3.3 Flow B: Heavy Async Job & DAG Checkpoint Execution

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Web as Next.js Client
    participant API as FastAPI (apps/api)
    participant PG as PostgreSQL (RLS)
    participant Redis as Redis Queue & Pub/Sub
    participant Worker as Async Worker (apps/worker)
    participant S3 as S3 / MinIO

    User->>Web: Run Pipeline DAG in "Full Dataset Async" mode (Step N modified)
    Web->>API: POST /api/v1/pipelines/{pid}/execute (mode=full_async)
    API->>PG: Verify quota (concurrent jobs, max rows, timeout) & persist Job (status=queued)
    API->>API: Walk DAG, compute SHA-256 keys; detect hit at Step N-1
    API->>Redis: Enqueue job payload (resume_node=N, checkpoint_key=hash(N-1))
    API-->>Web: 202 Accepted { job_id, cached_prefix_nodes: [1..N-1] }

    Web->>API: WebSocket already subscribed to project channel
    Worker->>Redis: Pop job from queue
    Worker->>PG: Update job status = running, started_at = now()
    Worker->>Redis: PUBLISH job_events { type: "job.progress", pct: 5, stage: "loading_checkpoint" }
    Redis-->>API: Forward event
    API-->>Web: WS push -> Top Bar job indicator updates

    Worker->>S3: Stream Step N-1 Parquet checkpoint
    Worker->>Worker: Execute Step N..K via Polars LazyFrame.sink_parquet() / Sklearn fit(train)->transform(all)
    loop Every node completed
        Worker->>S3: Upload checkpoint (data.parquet + fit_state.bin + sketches.json)
        Worker->>PG: Insert/upsert dag_checkpoints record
        Worker->>Redis: PUBLISH job_events { type: "job.node_completed", node_id, cache_key }
        Redis-->>API: Forward event
        API-->>Web: WS push -> DAG mini-map node turns green
    end

    Worker->>PG: Update job status = succeeded, finished_at = now()
    Worker->>Redis: PUBLISH job_events { type: "job.completed", artifacts }
    API-->>Web: WS push -> Refresh active grid & column profile cards
```

---

### 3.4 Flow C: Auto-Ingestion & Streaming Health Check

1. **Upload / Connector Pull:**
   - Local files (`CSV`, `Excel`, `Parquet`, `JSON`) upload directly to S3 via presigned multipart URLs (`tenants/{org_id}/raw/{dataset_id}/{upload_id}`) so large files never buffer through FastAPI memory.
   - Cloud/DB connectors (`PostgreSQL`, `MySQL`, `S3/GCS`, `REST APIs`) stream directly inside `IngestWorker` using ConnectorX / DuckDB `postgres_scanner` / chunked pagination.
2. **Parquet Normalisation & Schema Inference:**
   - `IngestWorker` reads a 10,000-row type-sniffer window to detect mixed types, currency symbols (`$1,234.50`), percentage strings (`14.2%`), and ISO/localized datetimes, preserving raw-fallback metadata when coercion fails.
   - Streams full input through Polars `scan_csv`/`scan_ndjson` -> `sink_parquet(compression="zstd", row_group_size=262_144)` to `full.parquet`, and builds `sample_50k.parquet`.
3. **Single-Pass Streaming Sketches & Health Alerts:**
   - In one streaming pass over row groups, compute exact nulls/zeros/min/max plus:
     - **HyperLogLog (HLL++)** for approximate distinct cardinality (`unique_pct`).
     - **KLL / T-Digest sketches** for approximate quantiles (`p01, p05, p25, p50, p75, p95, p99`), IQR, and histogram bin edges.
     - **Welford's online algorithm** for numerically stable mean, variance, skewness, and excess kurtosis.
   - Evaluate YData-style health rules (high cardinality `> 90%` unique on categoricals, constant/near-constant `> 99%` mode dominance, `|skewness| > 2.0`, duplicate row estimate, missingness `> 30%`, and sampled pairwise correlation `|r| > 0.90` multicollinearity) and persist to `dataset_versions.health_report`.

---

## 4. Scale, Memory Safety & Tenant Isolation Guardrails

1. **Strict Out-of-Core Execution:**
   - `DuckDB` configured per query/job with `SET memory_limit='...'; SET temp_directory='/var/tmp/duckdb_spill'; SET threads=...;` matched to container cgroups.
   - `Polars` executes via `LazyFrame.collect(engine="streaming")` or `.sink_parquet()`—never eager `.to_pandas()` on full datasets.
   - **Rule:** Scikit-learn / PyOD / Imbalanced-learn estimators that require in-memory NumPy arrays are gated by tier row/memory caps and run inside isolated `heavy-ml` worker pods with explicit OOM kill recovery (re-marking job `failed` with `ERR_MEMORY_LIMIT_EXCEEDED`).
2. **Multi-Tenant Security Boundaries:**
   - **Network/Storage:** Every S3 key begins with `tenants/{org_id}/workspaces/{workspace_id}/...`; API and Workers generate short-lived IAM/STS or signed object paths strictly prefixed to the verified `org_id`.
   - **Database:** Every Postgres query executes inside a transaction that sets `SET LOCAL app.current_org_id = '<uuid>';` enforced by `FORCE ROW LEVEL SECURITY`.
   - **Code Escape Hatch Isolation:** Custom Python (`Polars`/`Sklearn`) code nodes run in a hardened sandbox (AST allowlist restricting imports to `polars`, `numpy`, `scipy`, `sklearn`, `math`, `re`, `datetime`; no `os`, `subprocess`, `socket`, or filesystem access; enforced CPU/RAM cgroup limits and wall-clock timeout) inside an ephemeral worker subprocess.
