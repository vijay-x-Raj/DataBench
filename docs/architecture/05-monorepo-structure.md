# 05 — Monorepo Folder Structure

## 1. Repository Layout

The repository uses a dual-ecosystem monorepo managed by **pnpm** (Node/TypeScript) and **uv** workspaces (Python 3.12), keeping `apps/web`, `apps/api`, `apps/worker`, and `packages/shared` cleanly decoupled while sharing schemas, types, and core execution logic across API and workers.

```text
.
├── .github/
│   └── workflows/
│       ├── ci-web.yml                 # Typecheck, lint, Vitest, Playwright
│       └── ci-python.yml              # Ruff, Mypy, Pytest (DuckDB/Polars integration)
├── docs/
│   └── architecture/                  # Blueprint docs (01..06)
├── infra/
│   ├── docker/
│   │   ├── Dockerfile.web
│   │   ├── Dockerfile.api
│   │   └── Dockerfile.worker          # Includes DuckDB, Polars, PyOD, UMAP, WeasyPrint
│   └── k8s/
│       ├── api-deployment.yaml
│       ├── worker-keda-scaledobject.yaml  # Autoscales on Redis queue depth
│       └── s3-lifecycle-policy.json   # Auto-purge expired temp DAG checkpoints
├── apps/
│   ├── web/                           # Next.js (App Router, TypeScript, Tailwind CSS)
│   │   ├── package.json
│   │   ├── next.config.ts
│   │   └── src/
│   │       ├── app/
│   │       │   ├── (auth)/login/
│   │       │   ├── org/[orgSlug]/workspace/[wsId]/project/[projId]/
│   │       │   │   ├── page.tsx               # Workbench shell & mode router
│   │       │   │   ├── overview/
│   │       │   │   ├── visualise/
│   │       │   │   ├── transform/
│   │       │   │   ├── stats/
│   │       │   │   ├── pipeline/
│   │       │   │   └── export/
│   │       │   └── layout.tsx
│   │       ├── components/
│   │       │   ├── shell/
│   │       │   │   ├── TopNavBar.tsx          # Mode switcher, version picker, 50k/Full toggle, job indicator
│   │       │   │   ├── LeftSidebar.tsx        # Schema Explorer + Applied Steps timeline
│   │       │   │   └── RightInspector.tsx     # Context-sensitive config drawer
│   │       │   ├── profiler/
│   │       │   │   ├── ColumnProfileCard.tsx  # Mini-histogram, null%, unique%, type badge
│   │       │   │   └── VirtualArrowGrid.tsx   # TanStack Table + Arrow IPC 500-row pager
│   │       │   ├── viz/
│   │       │   │   ├── ChartStudio.tsx        # Drag-and-drop encoding shelves
│   │       │   │   ├── EChartsRenderer.tsx    # WebGL/Canvas univariate/bivariate charts
│   │       │   │   ├── DatashaderOverlay.tsx  # >50k raster PNG + bin hover overlay
│   │       │   │   └── MosaicBrushProvider.tsx# Cross-filtering coordinator
│   │       │   ├── dag/
│   │       │   │   ├── PipelineCanvas.tsx     # React Flow canvas
│   │       │   │   ├── OperatorNode.tsx       # Status badges (cached/running/leakage error)
│   │       │   │   └── CodeEscapeEditor.tsx   # Monaco Polars/SQL editor
│   │       │   └── stats/
│   │       │       ├── HypothesisLab.tsx
│   │       │       └── DimReductionView.tsx   # PCA scree/loadings, t-SNE, UMAP scatter
│   │       ├── stores/
│   │       │   ├── workbenchStore.ts          # Zustand: active mode, computeMode, selectedNode/Col
│   │       │   └── jobStreamStore.ts          # Zustand: live WebSocket job progress map
│   │       └── lib/
│   │           ├── arrowDecoder.ts            # apache-arrow IPC stream -> typed column accessors
│   │           ├── apiClient.ts               # Typed fetch wrapper generated from OpenAPI
│   │           └── wsClient.ts                # Reconnecting WebSocket client w/ heartbeat
│   │
│   ├── api/                           # Python FastAPI Control Plane & Interactive Engine
│   │   ├── pyproject.toml
│   │   └── src/workbench_api/
│   │       ├── main.py                        # FastAPI app, lifespan (Redis/PG/DuckDB pools)
│   │       ├── deps/
│   │       │   ├── auth.py                    # OAuth2/SSO JWT verification
│   │       │   ├── tenancy.py                 # Sets PG `SET LOCAL app.current_org_id` + RBAC
│   │       │   └── quotas.py                  # Tier checks (max rows, concurrent jobs)
│   │       ├── routers/
│   │       │   ├── datasets.py                # Upload init/complete, connectors, health
│   │       │   ├── rows.py                    # Zero-copy Arrow IPC 500-row streaming
│   │       │   ├── viz.py                     # Server-side aggregation & Mosaic cube queries
│   │       │   ├── stats.py                   # Sync sample stats & async full-dataset dispatch
│   │       │   ├── pipelines.py               # DAG CRUD, validate, execute, step preview
│   │       │   ├── export.py                  # Code/data/report export endpoints
│   │       │   ├── jobs.py                    # Status & cancellation
│   │       │   └── ws.py                      # WebSocket endpoint + Redis Pub/Sub subscriber
│   │       ├── services/
│   │       │   ├── interactive_duckdb.py      # 50k sample & Mosaic cube query runner
│   │       │   ├── arrow_stream.py            # PyArrow RecordBatch -> IPC StreamingResponse
│   │       │   └── job_dispatcher.py          # ARQ/Celery enqueue + idempotency
│   │       └── db/
│   │           ├── models.py                  # SQLAlchemy 2.0 async models
│   │           └── migrations/                # Alembic migrations (includes RLS policies)
│   │
│   └── worker/                        # Distributed Async Compute Workers
│       ├── pyproject.toml
│       └── src/workbench_worker/
│           ├── main.py                        # ARQ/Celery worker entrypoint + OTel setup
│           ├── tasks/
│           │   ├── ingest.py                  # Presigned raw/DB -> Zstd Parquet + 50k sample + sketches
│           │   ├── dag_execute.py             # Topological runner w/ SHA-256 checkpoint resume
│           │   ├── stats_heavy.py             # Full-dataset UMAP, t-SNE, MICE, VIF
│           │   ├── viz_raster.py              # Datashader-pattern 2D binning & PNG rasterizer
│           │   └── export_artifacts.py        # Full Parquet/CSV/Feather + HTML/PDF EDA report
│           ├── sandbox/
│           │   └── code_runner.py             # AST-allowlisted Polars/SQL subprocess sandbox
│           └── progress.py                    # Redis Pub/Sub progress & node event emitter
│
├── packages/
│   └── shared/                        # Cross-app contracts & shared core libraries
│       ├── schemas/                           # Source-of-truth JSON Schemas (PipelineNode, WS events)
│       │   ├── pipeline-node.v1.json
│       │   ├── health-report.v1.json
│       │   └── ws-events.v1.json
│       ├── ts-contracts/                      # Shared TypeScript types & Zod validators (consumed by apps/web)
│       │   ├── package.json
│       │   └── src/
│       │       ├── api.ts                     # OpenAPI-generated types
│       │       ├── dag.ts
│       │       └── ws.ts
│       └── engine-core/                       # Shared Python package (consumed by apps/api & apps/worker)
│           ├── pyproject.toml
│           └── src/engine_core/
│               ├── dag/
│               │   ├── hashing.py             # Canonical SHA-256 node/lineage key computation
│               │   ├── validator.py           # Cycle check, schema propagation, leakage guardrails
│               │   └── codegen.py             # Sklearn Pipeline / Polars / DuckDB SQL exporters
│               ├── operators/
│               │   ├── base.py                # StatelessOperator / StatefulOperator protocols
│               │   ├── cleaning.py            # Regex, dedup, fuzzy clustering
│               │   ├── imputation.py          # Constant, MICE, KNN, indicator flags
│               │   ├── scaling_encoding.py    # Robust, Quantile, OOF Target Encoding, OneHot
│               │   ├── outliers.py            # MAD, Isolation Forest, DBSCAN, Winsorize
│               │   └── splits_resample.py     # Stratified/Time/Group splits, SMOTE/ADASYN
│               ├── profiling/
│               │   ├── sketches.py            # Single-pass HLL++, KLL/T-Digest, Welford moments
│               │   └── health_rules.py        # YData-style alert evaluators
│               └── storage/
│                   └── s3_paths.py            # Tenant-scoped S3 key builder & checkpoint store
│
├── docker-compose.yml                         # Local PostgreSQL 16, Redis 7, MinIO, Mailpit
├── pnpm-workspace.yaml
└── pyproject.toml                             # Root uv workspace linking api, worker, engine-core
```

---

## 2. Boundary Rules

1. **Zero Business Logic Duplication Between `api` and `worker`:** All SHA-256 hashing, leakage validation, schema inference, streaming sketches, operator implementations, and S3 path formatting live exclusively in `packages/shared/engine-core` and are imported by both `apps/api` and `apps/worker`.
2. **Contract-First Frontend Typing:** `packages/shared/schemas` and FastAPI's OpenAPI specification generate `packages/shared/ts-contracts`, preventing drift between Python Pydantic models and TypeScript UI components.
3. **Strict Sandbox & Dependency Hygiene:** Heavy ML native libraries (`umap-learn`, `pyod`, `imbalanced-learn`, `datashader`, `weasyprint`) stay confined to `apps/worker`'s container image so `apps/api` remains lightweight and fast-booting for low-latency interactive queries.
