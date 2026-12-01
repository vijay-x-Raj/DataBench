# 06 — Phased Implementation Roadmap

## Phase 1: Core MVP (Ingestion, Zero-Copy Profiler & Basic DAG)

**Goal:** Deliver an end-to-end usable workbench where a user can upload a multi-million-row file, inspect column health and virtualised rows immediately, apply linear/basic branching transforms with step time-travel, and export results.

### Key Deliverables
1. **Workspace & Local Infrastructure:**
   - Monorepo bootstrap (`pnpm` + `uv` workspace), `docker-compose.yml` (PostgreSQL 16, Redis 7, MinIO), Alembic initial migrations (core tables + single-org dev seed).
2. **Auto-Ingestion & Streaming Health Check:**
   - Presigned multipart S3 upload (`CSV`, `Parquet`, `JSON`, `Excel`) -> `IngestWorker` Polars streaming conversion to Zstd `full.parquet` + `sample_50k.parquet`.
   - Automatic schema/format inference (mixed types, currencies, percentages, datetimes).
   - Single-pass streaming sketch engine (HLL++ cardinality, T-Digest/KLL quantiles, Welford moments) + core YData-style alerts (missingness, constant columns, high cardinality, skewness, duplicates).
3. **Workbench Shell & Split-Screen Profiler:**
   - Top Navigation Bar (mode switcher, active version selector, `50k Sample` vs `Full Async` toggle, job indicator).
   - Left Sidebar (Schema Explorer grouped by logical type + search + Applied Steps timeline).
   - Split-Screen Data Profiler: interactive Column Profile Cards + **TanStack Table** virtualised 500-row grid backed by **Apache Arrow IPC** streaming (`GET /rows`).
4. **Basic DAG Engine & SHA-256 Checkpoint Cache:**
   - `packages/shared/engine-core` canonical SHA-256 node hashing + S3 checkpoint read/write + step time-travel preview.
   - Core stateless operators (filter, drop/rename columns, type cast, deduplicate, whitespace/case normalize, regex replace, simple constant/mean/median imputation).
   - Basic React Flow canvas (`Pipeline DAG` mode) + Parquet/CSV export + Polars/DuckDB SQL script export.
   - Redis Pub/Sub -> WebSocket job progress stream.

### Phase 1 Exit Criteria
- [ ] Ingest a 10M-row CSV (~1.5 GB) into compressed Parquet + compute streaming sketches in < 45s without exceeding 2 GB worker RSS.
- [ ] Scroll any offset in a 10M-row dataset at 500 rows/page via Arrow IPC in < 150 ms p95 (`sample_50k` < 50 ms p95).
- [ ] Editing step $N$ of a 6-step pipeline resumes from step $N-1$'s SHA-256 checkpoint with zero recomputation of steps $1 \dots N-1$.

---

## Phase 2: Full EDA, Stats Lab & Leakage-Safe ML Pre-processing

**Goal:** Complete the analytical depth (high-density visualisations, statistical testing, dimensionality reduction) and full leakage-safe ML transformation studio with Scikit-learn export.

### Key Deliverables
1. **Interactive Chart Studio & Scale-Aware Rendering:**
   - Drag-and-drop encodings (`X`, `Y`, `color`, `size`, `facet`, `aggregation`) in Right Inspector with ECharts / Vega-Lite WebGL renderers.
   - Full univariate, bivariate/multivariate (scatter + regression, 2D hexbin, correlation heatmap, pairplots, parallel coordinates, radar, mosaic), missingness MCAR/MAR matrix, time-series decomposition + ACF/PACF, and geospatial choropleth/point maps.
   - Automatic threshold switch `> 50,000` points -> server-side 2D Datashader-style rasterisation (`POST /viz/aggregate`).
   - Pre-aggregated Mosaic data cubes built at ingestion/checkpoint for millisecond cross-filtering (`POST /viz/cube/query`).
2. **Mathematical & Statistical Analysis Lab:**
   - Descriptive suite (trimmed mean, IQR, skewness, kurtosis, entropy).
   - Hypothesis Testing UI + backend (`Shapiro-Wilk`, `KS`, `Anderson-Darling`, `t-test`, `paired t-test`, `ANOVA`, `Mann-Whitney U`, `Kruskal-Wallis`, `Wilcoxon`, `Chi-Square`, `Fisher's exact`) with effect sizes and group summaries.
   - Diagnostics & Dimensionality Reduction: `VIF`, `Mutual Information`, `Cramér's V`, `Point-Biserial`, `PCA` (scree plot + loadings), `t-SNE`, `UMAP` (async worker jobs with WebSocket progress).
3. **Full ML Pre-processing Studio & Leakage Guardrails:**
   - Graph validator enforcing strict `fit()` isolation on `train` split and blocking `resample` ops (`SMOTE`, `ADASYN`, over/undersampling) on `val`/`test`.
   - Advanced imputation (`KNN`, `MICE`, missingness indicator flags), outlier detection (`MAD`, `Isolation Forest`, `DBSCAN`, Winsorisation, Box-Cox, Yeo-Johnson, Quantile), encoding/scaling (`One-Hot`, `Ordinal`, `Frequency`, out-of-fold regularised `Target Encoding`, `Rare Category` grouping, `Standard`/`MinMax`/`Robust`/`MaxAbs`/`L1/L2`), feature engineering (formula builder, equal-width/quantile/K-Means binning, datetime cyclical/lag/rolling).
   - **Code Escape Hatch:** Monaco editor for inspectable/editable Polars `LazyFrame` and DuckDB SQL nodes executed inside AST-allowlisted worker subprocess sandbox.
4. **Full Reproducibility & Report Exports:**
   - Validated DAG compilation to standalone **Scikit-learn `Pipeline` / `ColumnTransformer`** (and `imblearn.pipeline.Pipeline` when resampling is present) + versioned JSON recipe.
   - Async static/interactive HTML & PDF EDA report generation.
   - Cloud/DB connectors (`PostgreSQL`, `MySQL`, `S3/GCS`, `REST APIs`).

### Phase 2 Exit Criteria
- [ ] Cross-filter brushing across 4 linked charts updates in < 50 ms on a 50M-row dataset via pre-aggregated Mosaic cubes.
- [ ] Attempting to connect a `val` or `test` split into a stateful scaler's `fit_ref` or placing `SMOTE` on a `test` branch is deterministically blocked by `validator.py` with `ERR_DATA_LEAKAGE_DETECTED` / `ERR_RESAMPLE_ON_EVAL_SPLIT`.
- [ ] Exported Scikit-learn Python script runs standalone in a clean Python environment and reproduces identical transformed feature matrices.

---

## Phase 3: SaaS Multi-Tenancy, Quotas, Collaboration & Enterprise Scale

**Goal:** Harden the platform for production multi-tenant SaaS operations, enterprise compliance, elastic autoscaling, and automated lifecycle management.

### Key Deliverables
1. **Multi-Tenant Security & Identity:**
   - Full `Organization -> Workspace -> Project` RBAC (`Owner`, `Editor`, `Viewer`) with project-level overrides.
   - OAuth2 + Enterprise SSO (`OIDC` / `SAML`) + short-lived WebSocket auth tickets.
   - PostgreSQL `FORCE ROW LEVEL SECURITY` verified by automated cross-tenant isolation test suite + tenant-scoped S3 IAM prefix enforcement.
2. **Tiered Quotas, Metering & Billing Hooks:**
   - Middleware + worker queue enforcement of per-tier `quota_max_rows`, `quota_max_storage_gb`, `quota_max_jobs`, `quota_job_timeout_s`, and `quota_cache_ttl_hrs`.
   - Usage metering events (compute seconds, S3 GB-hours) integrated with billing webhooks.
3. **Kubernetes Elastic Scaling & Cache Lifecycle:**
   - Separate K8s node pools for `api`, `ingest/dag`, and high-memory `heavy-ml` workers driven by **KEDA** ScaledObjects watching Redis queue depth.
   - Automated S3 lifecycle policies + Postgres `dag_checkpoints` sweeper purging expired temp caches per org tier TTL.
4. **Observability & Compliance:**
   - End-to-end OpenTelemetry tracing (Next.js -> FastAPI -> Redis -> Worker -> DuckDB/S3), Prometheus latency/OOM/cache-hit-rate dashboards, structured JSON logs, and immutable `audit_logs` viewer for Organization Owners.

### Phase 3 Exit Criteria
- [ ] Automated RLS penetration tests confirm zero cross-org data leakage across REST, Arrow streaming, WebSockets, and S3 presigned URLs.
- [ ] KEDA scales worker replicas from 2 to 20 under burst async load and scales back down cleanly without dropping in-flight jobs.
- [ ] 100M-row dataset ingestion, interactive 500-row Arrow paging, and Datashader rasterisation pass sustained load tests within tier SLA targets.
