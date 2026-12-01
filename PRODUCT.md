# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

Specified by user (with stack recommendation initially delegated, then defined in the product brief):
- **Frontend:** Next.js (App Router, TypeScript), Tailwind CSS, Zustand / TanStack Query, TanStack Table (virtualised grid), React Flow (DAG canvas), Apache ECharts / Vega-Lite (WebGL/Canvas visualisations).
- **Backend & Compute:** Python FastAPI, DuckDB, Polars (`LazyFrame` streaming), PyArrow (Arrow IPC), SciPy, Statsmodels, Scikit-learn, Imbalanced-learn, PyOD.
- **Infrastructure:** PostgreSQL (metadata, users, DAG definitions, audit logs, Row-Level Security), Redis (caching, pub/sub, Celery/ARQ job broker), S3/MinIO (compressed Apache Parquet datasets & DAG checkpoints), Docker + Kubernetes (auto-scaling worker pools).

## Users

- **Primary users:** Data practitioners—data analysts, data scientists, and ML engineers (inferred from the EDA, statistical lab, ML pre-processing, and Polars/Scikit-learn/SQL workflows)—working with large tabular, time-series, and geospatial datasets (10M–100M+ rows) in browser-based collaborative workspaces.
- **Tenant & RBAC roles:** Multi-tenant SaaS hierarchy (`Organization` -> `Workspace` -> `Project`) with `Owner`, `Editor`, and `Viewer` roles.

## Product Purpose

A production-grade, multi-tenant Cloud SaaS Data Workbench for comprehensive Exploratory Data Analysis (EDA), Mathematical & Statistical Analysis, and ML Pre-processing, engineered to operate smoothly in the browser on datasets with 10M–100M+ rows.

Success means users can ingest raw files or database/cloud sources, immediately inspect data health and column profiles, explore high-density visualisations with millisecond cross-filtering, run statistical diagnostics and dimensionality reduction, construct leakage-safe branching transformation DAGs with step-level time-travel inspection, and export reproducible pipelines, datasets, and EDA reports.

## Positioning

Combines visual data preparation, node-based branching DAG orchestration, automated health profiling, and an inspectable Python/SQL code escape hatch in one unified browser workbench, backed by out-of-core execution (DuckDB + Polars `LazyFrame` streaming), SHA-256 content-addressed DAG checkpoint caching, single-pass streaming estimators, zero-copy Arrow IPC paging, server-side 2D rasterisation/pre-aggregated data cubes, and strict leakage-safe `fit/transform` enforcement.

## Operating Context

- **Workspace navigation & modes:** Top bar with mode switcher (`Overview` | `Visualise` | `Transform` | `Stats Lab` | `Pipeline DAG` | `Export`), active dataset/version selector, compute mode toggle (`Interactive Sample: 50k rows` vs `Full Dataset Async`), and live background job indicator.
- **Explorer & time-travel:** Left sidebar with Schema Explorer (columns grouped into `numeric`, `categorical`, `datetime`, `text`, `geo` with quick search/filter) and an Applied Steps timeline / DAG mini-map where clicking any historical step inspects the data state at that point.
- **Context-aware centre stage & inspector:** Switches between a split-screen Data Profiler (interactive column profile cards + virtualised data grid), Visual Pipeline Canvas (branching DAG), Interactive Chart Studio (drag-and-drop builder with cross-filtering/brushing), and Code Escape Hatch (inspectable/editable Polars/Scikit-learn Python or SQL nodes), paired with a dynamic Right Inspector for column, chart encoding, statistical test, or transformation parameters.
- **Ingestion & storage flow:** Raw uploads and remote sources convert automatically into compressed Apache Parquet in object storage with automatic schema inference (mixed types, currencies, percentages, datetimes).

## Capabilities and Constraints

- **Data connectors & ingestion:** Drag-and-drop CSV, Excel, Parquet, JSON; cloud/DB connectors (PostgreSQL, MySQL, S3/GCS, REST APIs); automated health alerts (high cardinality, constant/near-constant columns, skewness, multicollinearity, duplicates, missingness patterns).
- **EDA & high-density visualisation:** Univariate (histograms, KDE, box/violin, Q-Q, frequency bars), bivariate/multivariate (scatter + regression, 2D hexbins/density heatmaps, pairplots, correlation heatmaps, parallel coordinates, radar, mosaic), and specialised (missingness MCAR/MAR matrix, time-series decomposition + ACF/PACF, geospatial choropleth/point maps).
- **Scale & rendering constraints:** Out-of-core DuckDB + Polars `LazyFrame` streaming for 10M–100M+ rows (never synchronous Pandas on the main thread); single-pass streaming estimators (HyperLogLog distinct counts, T-Digest/KLL quantiles, Welford's moments); 500 rows/page virtualised grid over Apache Arrow IPC; server-side chart aggregations returning compact JSON; automatic switch from raw scatter points to server-side 2D binning/rasterisation above 50,000 points; pre-aggregated data cubes for cross-filtering.
- **Math & stats lab:** Descriptive statistics (including trimmed mean, IQR, skewness, kurtosis, entropy), hypothesis testing (Shapiro-Wilk, KS, Anderson-Darling, t-test, paired t-test, ANOVA, Mann-Whitney U, Kruskal-Wallis, Wilcoxon, Chi-Square, Fisher's exact), diagnostics & dimensionality reduction (Pearson/Spearman/Kendall, Cramér's V, Point-Biserial, VIF, Mutual Information, PCA with scree/loadings, t-SNE, UMAP).
- **Pre-processing & ML correctness constraints:** Cleaning (deduplication, whitespace/case normalisation, regex, fuzzy string clustering), missingness (threshold drop, constant/mean/median/mode, ffill/bfill, KNN, MICE, indicator flags), outliers & distributions (IQR, Z-score, MAD, Isolation Forest, DBSCAN; Winsorisation, removal, Log/Sqrt, Box-Cox, Yeo-Johnson, Quantile), encoding & scaling (One-Hot, Ordinal, Label, Frequency, out-of-fold regularised Target Encoding, Rare Category grouping; Standard, MinMax, Robust, MaxAbs, L1/L2), feature engineering & splitting (formula builder, equal-width/quantile/K-Means binning, datetime cyclical/lag/rolling, SMOTE/ADASYN/over-undersampling, random/stratified/time-based/group-based splits). Strict separation of stateless row-wise ops from stateful `fit/transform` ops, enforcing `fit()` strictly on the training split when a split node exists.
- **Execution & caching:** Immutable lazy DAG where every node + parameters is SHA-256 hashed and cached as Parquet/Arrow IPC checkpoints in object storage so editing step N resumes from step N-1.
- **Reproducibility & export:** Export standalone Scikit-learn `Pipeline` / `ColumnTransformer` Python code, Polars/DuckDB SQL scripts, versioned JSON recipes, processed datasets (Parquet, CSV, Feather), and static/interactive EDA reports (HTML, PDF).
- **Multi-tenancy, security & ops:** OAuth2/SSO auth, RBAC (`Owner`, `Editor`, `Viewer`), tenant-scoped S3 prefixes + PostgreSQL Row-Level Security (RLS), per-tier quotas (max dataset size, concurrent async jobs, storage retention, compute timeouts), Celery/ARQ + Redis async workers with WebSocket progress streaming, structured logging, Prometheus/OpenTelemetry metrics, automated S3 lifecycle cache purging, and compliance audit trails.
- **Undecided product facts:** Final product name/branding, specific SaaS pricing tiers and exact quota thresholds, target compliance certifications, and formal accessibility compliance target remain undecided.

## Brand Commitments

- **Workflow & UX benchmarks (functional, not visual style):** Combines UX patterns from Tableau Prep (split-screen profiler), KNIME/Orange (branching DAG pipeline), YData Profiling (one-click health check), and Hex/Jupyter (inspectable code escape hatch).
- **Identity:** Product name, domain, logo, and voice guidelines are not yet established.

## Evidence on Hand

- Greenfield repository (`C:\Users\codex\Desktop\p1`) with no existing application code, sample datasets, testimonials, customer logos, benchmarks, or deployment claims. Future work must not fabricate proof, metrics, or customer claims.

## Product Principles

1. **Out-of-core & interactive at 100M+ scale:** Never load full raw datasets into browser memory or block the main thread; rely on streaming estimators, Arrow IPC paging, server-side rasterisation, and pre-aggregated cubes.
2. **Leakage-safe & reproducible by construction:** Model every workflow as an immutable, content-hashed DAG that isolates stateful `fit()` to training splits and exports clean, inspectable Python/SQL/JSON artifacts.
3. **Visual immediacy with a code escape hatch:** Make profiling, charting, and data preparation effortless visually while keeping every step transparent and extensible in Polars, Scikit-learn, or SQL.
4. **Tenant-isolated and resource-governed from day one:** Enforce strict organization/workspace/project boundaries via RLS, tenant-scoped storage, RBAC, tier quotas, and auditable async execution.
