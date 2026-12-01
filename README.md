# DataBench

A multi-tenant **Cloud SaaS Data Workbench** for Exploratory Data Analysis (EDA), Mathematical & Statistical Analysis, and Leakage-Safe ML Pre-processing—engineered to handle large tabular datasets (**10M–100M+ rows**) smoothly in the browser.

## Architecture & Core Capabilities

- **Out-of-Core Query & Ingestion (`packages/shared/engine-core`, `apps/api`):**
  - Streams raw CSV files into Zstd-compressed **Apache Parquet** (`Polars` `LazyFrame` + `DuckDB`) with automatic 50k reservoir sampling.
  - Computes single-pass streaming column sketches (HyperLogLog++ distinct counts, KLL quantiles, Welford moments, histograms) plus automatic semantic role detection (`feature`, `target`, `id`, `ignore`) and binary/low-cardinality integer categorization.
  - Streams 500-row virtualised grid pages over **Apache Arrow IPC** (`application/vnd.apache.arrow.stream`).
- **Leakage-Safe DAG & Ghost Diff Preview:**
  - SHA-256 content-addressed checkpoint caching and three-state DAG leakage validation (`safe`, `warning_pre_split`, `error_leakage`).
  - Dry-run preview endpoint (`POST /pipelines/{pipeline_id}/preview`) returning impact summaries, distribution deltas, and windowed cell/row diffs without mutating the pipeline.
  - AST-validated `Polars` Python & `DuckDB` SQL transformations (`pl.sql_expr` formula engine) and runnable Scikit-learn `Pipeline` / `ColumnTransformer`, Polars, and DuckDB SQL exports.
- **Interactive Workbench UI (`apps/web`):**
  - Next.js (App Router, TypeScript), Tailwind CSS v4, Zustand, TanStack Table + TanStack Virtual, and React Flow (`@xyflow/react`).
  - Workspaces for **Overview** (split-screen column profiler + virtualised Arrow grid), **Visualise** (scatter w/ regression & `>50k` 2D density binning, pairplot matrix, parallel coordinates, correlation heatmaps, box plots, contingency matrix, time-series, Mosaic cross-filtering), **Transform**, **Stats Lab**, **Pipeline DAG**, and **Export**.

## Repository Structure

```text
├── apps/
│   ├── api/                 # FastAPI backend + DuckDB/Arrow IPC endpoints & tests
│   └── web/                 # Next.js frontend workbench
├── packages/
│   └── shared/
│       ├── engine-core/     # Shared Polars/DuckDB ingestion, profiling, DAG, viz & stats
│       └── ts-contracts/    # Shared TypeScript domain contracts
├── docs/architecture/       # System architecture, PostgreSQL RLS, DAG spec, API contracts, roadmap
├── scripts/dev.mjs          # Combined local dev launcher
├── PRODUCT.md               # Product context & principles
├── package.json             # npm workspace root
└── pyproject.toml           # uv workspace root
```

## Quick Start

### Prerequisites
- **Node.js** 22+ and **npm** 10+
- **Python** 3.11+ and **uv**

### Setup & Run

```bash
# Install frontend & Python workspace dependencies
npm install
uv sync --all-packages

# Run both FastAPI (http://127.0.0.1:8000) and Next.js (http://localhost:3000)
npm run dev
```

### Verification Tests

```bash
# Backend integration tests (1M-row ingestion, Arrow IPC, leakage/preview, viz/stats/export)
uv run --package workbench-api --with httpx python apps/api/tests/test_ingestion_and_rows.py
uv run --package workbench-api --with httpx python apps/api/tests/test_full_workbench.py
uv run --package workbench-api --with httpx python apps/api/tests/test_safety_and_preview.py

# Frontend typecheck & production build
npm run typecheck:web
npm run build:web
```
