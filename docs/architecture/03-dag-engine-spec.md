# 03 — DAG & Execution Engine Specification

## 1. Pipeline Node JSON Schema (Draft 2020-12)

Every node in the visual canvas and Applied Steps timeline serializes to a canonical `PipelineNode` document. The `category` field determines execution semantics, leakage rules, and code-export compilation.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://workbench.internal/schemas/pipeline-node.v1.json",
  "title": "PipelineNode",
  "type": "object",
  "required": ["node_key", "schema_version", "category", "op_name", "label", "inputs", "params"],
  "additionalProperties": false,
  "properties": {
    "node_key": {
      "type": "string",
      "pattern": "^[a-zA-Z0-9_-]{3,64}$"
    },
    "schema_version": {
      "type": "integer",
      "const": 1
    },
    "category": {
      "type": "string",
      "enum": [
        "source",
        "stateless_transform",
        "stateful_fit_transform",
        "split",
        "resample",
        "code_escape",
        "sink"
      ]
    },
    "op_name": {
      "type": "string",
      "description": "Registered operator identifier, e.g. 'dataset_source', 'regex_replace', 'impute_mice', 'split_stratified', 'scale_robust', 'encode_target_oof', 'smote', 'custom_polars'"
    },
    "label": {
      "type": "string",
      "maxLength": 120
    },
    "inputs": {
      "type": "array",
      "items": {
        "type": "object",
        "required": ["source_node_key", "source_port", "target_port"],
        "additionalProperties": false,
        "properties": {
          "source_node_key": { "type": "string" },
          "source_port": {
            "type": "string",
            "enum": ["out", "train", "val", "test"]
          },
          "target_port": {
            "type": "string",
            "enum": ["in", "fit_ref", "transform_target"]
          }
        }
      }
    },
    "params": {
      "type": "object",
      "description": "Operator-specific parameters validated against operator Pydantic model"
    },
    "code_spec": {
      "type": ["object", "null"],
      "required": ["language", "source"],
      "additionalProperties": false,
      "properties": {
        "language": { "type": "string", "enum": ["polars_python", "duckdb_sql"] },
        "source": { "type": "string", "maxLength": 65536 }
      }
    },
    "cache_policy": {
      "type": "string",
      "enum": ["auto", "force_materialize", "bypass"],
      "default": "auto"
    },
    "is_disabled": {
      "type": "boolean",
      "default": false
    },
    "ui_meta": {
      "type": "object",
      "properties": {
        "x": { "type": "number" },
        "y": { "type": "number" },
        "collapsed": { "type": "boolean" }
      }
    }
  }
}
```

### Example Concrete Nodes (Branching ML Pre-processing Pipeline)

```json
[
  {
    "node_key": "src_txn",
    "schema_version": 1,
    "category": "source",
    "op_name": "dataset_source",
    "label": "Transactions v3",
    "inputs": [],
    "params": {
      "dataset_version_id": "8f3b2c1a-7c90-4a1e-b2c3-091234567890",
      "content_sha256": "e3b0c44298fc1c149afbf4c8996fb924..."
    }
  },
  {
    "node_key": "split_1",
    "schema_version": 1,
    "category": "split",
    "op_name": "split_stratified",
    "label": "Stratified Split 80/10/10",
    "inputs": [{ "source_node_key": "src_txn", "source_port": "out", "target_port": "in" }],
    "params": {
      "target_column": "is_fraud",
      "ratios": { "train": 0.8, "val": 0.1, "test": 0.1 },
      "random_seed": 42
    }
  },
  {
    "node_key": "scale_train",
    "schema_version": 1,
    "category": "stateful_fit_transform",
    "op_name": "scale_robust",
    "label": "RobustScaler (fit on train)",
    "inputs": [
      { "source_node_key": "split_1", "source_port": "train", "target_port": "fit_ref" },
      { "source_node_key": "split_1", "source_port": "train", "target_port": "transform_target" }
    ],
    "params": {
      "columns": ["amount", "velocity_24h"],
      "quantile_range": [25.0, 75.0]
    }
  },
  {
    "node_key": "scale_test",
    "schema_version": 1,
    "category": "stateful_fit_transform",
    "op_name": "scale_robust",
    "label": "RobustScaler (apply train fit -> test)",
    "inputs": [
      { "source_node_key": "split_1", "source_port": "train", "target_port": "fit_ref" },
      { "source_node_key": "split_1", "source_port": "test", "target_port": "transform_target" }
    ],
    "params": {
      "columns": ["amount", "velocity_24h"],
      "quantile_range": [25.0, 75.0]
    }
  }
]
```

> Note: In the visual UI, users place a single `RobustScaler` node after a `Split` node and connect `train`, `val`, `test` branches; the compiler expands multi-branch downstream paths automatically into split-isolated execution tasks sharing one `fit_ref` artifact.

---

## 2. SHA-256 Content-Addressed Checkpoint Caching

### 2.1 Canonical Cache Key Derivation

Every node execution produces a deterministic `cache_key` (SHA-256 hex digest). Modifying node $N$'s parameters changes `cache_key(N)` and all downstream nodes $N+1 \dots K$, while nodes $1 \dots N-1$ retain identical hashes and resume immediately from object storage.

```python
import hashlib
import json
from typing import Any

ENGINE_ABI_VERSION = "1.0.0"  # Bump only when operator output semantics change

def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

def compute_node_cache_key(
    *,
    org_id: str,
    compute_mode: str,                 # "sample_50k" | "full_async"
    node: dict[str, Any],
    upstream_hashes: list[dict[str, str]], # [{target_port, source_port, upstream_cache_key}]
    operator_version: str,
) -> str:
    # Sort upstream links by target_port + source_port so edge array order is irrelevant
    sorted_upstreams = sorted(
        upstream_hashes,
        key=lambda u: (u["target_port"], u["source_port"], u["upstream_cache_key"]),
    )

    payload = {
        "abi": ENGINE_ABI_VERSION,
        "org_id": org_id,
        "compute_mode": compute_mode,
        "category": node["category"],
        "op_name": node["op_name"],
        "operator_version": operator_version,
        "params": node["params"],
        "code_spec": node.get("code_spec"),
        "upstreams": sorted_upstreams,
    }
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
```

### 2.2 Storage Layout & Incremental Resume

Each materialized checkpoint at key `{cache_key}` stores up to four immutable objects under `s3://{bucket}/tenants/{org_id}/checkpoints/{cache_key}/`:

| Artifact | Purpose |
|---|---|
| `data.parquet` | Zstd-compressed Parquet output (`row_group_size=262144`) for `out` (or `train.parquet`, `val.parquet`, `test.parquet` for `split` nodes). |
| `fit_state.bin` | Serialized fitted transformer state (`skops` / JSON parameter bundle—never untrusted `pickle` for user-shared projects) produced during `fit()` on `fit_ref`. |
| `sketches.json` | Single-pass HLL, T-Digest quantiles, Welford moments, and schema diff for instant UI column card updates and Applied Steps inspection. |
| `manifest.json` | Execution duration, row counts, schema, and `cache_key` lineage. |

**Resume Algorithm:**
1. Topologically sort active (non-disabled) DAG nodes.
2. Compute `cache_key` for every node from roots to sinks.
3. Query `dag_checkpoints` in PostgreSQL (`WHERE cache_key = ANY(:keys)`).
4. Mark contiguous hits from root as `SKIP (CACHE_HIT)`. The first cache miss $N$ reads `data.parquet` (and `fit_state.bin` if applicable) directly from its immediate upstream hit $N-1$, avoiding re-computation of $1 \dots N-1$.
5. **Time-Travel Inspection:** Clicking any historical step $S$ in the Left Sidebar reads `checkpoints/{cache_key(S)}/data.parquet` (paged at 500 rows via Arrow IPC) and `sketches.json` without executing downstream nodes.

---

## 3. Leakage-Safe `fit/transform` Enforcement

### 3.1 Node Classification & Graph Validation Rules

The DAG Validator (`packages/engine_core/dag/validator.py`) rejects any pipeline that risks target/distribution leakage before execution or export:

| Category | Examples | Leakage & Graph Rules |
|---|---|---|
| `stateless_transform` | Regex replace, trim/case, formula builder, log/sqrt, `drop_rows`, filter | Row-independent; executes identically on any branch (`out`, `train`, `val`, `test`) without fitting. |
| `split` | `split_random`, `split_stratified`, `split_time_series`, `split_group` | Emits discrete ports: `train`, `val`, `test`. At most one active split boundary per lineage path unless nested CV. |
| `stateful_fit_transform` | Mean/median/KNN/MICE imputation, Standard/MinMax/Robust scaler, One-Hot, Out-of-Fold Target Encoding, PCA, Winsoriser | Must separate `fit()` and `transform()`. **Rule:** If any ancestor is a `split` node, `fit()` is **strictly bound to the `train` port** (`fit_ref`). Connecting `val` or `test` (or unsplit full data merged back) into `fit_ref` raises `ERR_DATA_LEAKAGE_DETECTED`. |
| `resample` | `smote`, `adasyn`, `random_oversample`, `random_undersample` | **Rule:** Strictly forbidden on `val` or `test` ports (`ERR_RESAMPLE_ON_EVAL_SPLIT`). Only permitted on `train` branch downstream of a `split`. |
| `code_escape` | Custom Polars `LazyFrame` or DuckDB SQL | Treated as stateless by default; flagged with a UI badge `"Unverified custom code"` if positioned before a `split` node when computing aggregations. |

### 3.2 Two-Phase Execution & Python Interface

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
import polars as pl

@dataclass(frozen=True)
class ExecutionContext:
    org_id: str
    compute_mode: str  # "sample_50k" | "full_async"
    spill_dir: Path
    random_seed: int = 42

class BaseOperator(ABC):
    version: str = "1.0.0"

    @abstractmethod
    def infer_schema(self, input_schemas: dict[str, list[dict]]) -> list[dict]:
        """Dry-run schema propagation for instant UI validation."""

class StatelessOperator(BaseOperator):
    @abstractmethod
    def apply_lazy(self, lf: pl.LazyFrame, params: dict) -> pl.LazyFrame:
        """Pure Polars LazyFrame transform executed via streaming sink_parquet."""

class StatefulOperator(BaseOperator):
    @abstractmethod
    def fit(self, train_lf: pl.LazyFrame, params: dict, ctx: ExecutionContext) -> dict:
        """
        Compute fit parameters ONLY on train_lf (e.g., column medians, IQR bounds,
        OOF target encoding lookup tables, Sklearn ColumnTransformer state).
        Returns JSON/skops-serializable fitted_state.
        """

    @abstractmethod
    def transform_lazy(
        self, target_lf: pl.LazyFrame, fitted_state: dict, params: dict
    ) -> pl.LazyFrame:
        """Apply frozen fitted_state deterministically to train, val, or test."""

    @abstractmethod
    def to_sklearn_step(self, params: dict) -> tuple[str, str]:
        """Emit (import_stmt, estimator_expr) for standalone Scikit-learn Pipeline export."""
```

### 3.3 Out-of-Fold Regularised Target Encoding (Leakage-Free Inside Train)

For `encode_target_oof` on high-cardinality categoricals:
- During `fit(train_lf)`: splits `train_lf` into $K$ internal folds (default $K=5$), computes smoothed category target means $(n_c \bar{y}_c + m \bar{y}) / (n_c + m)$ out-of-fold for transforming `train` rows (preventing overfitting on `train`), and computes the full-train smoothed mapping table stored in `fit_state.bin` for `transform_lazy(val/test)`.

### 3.4 Standalone Reproducibility Export Compilation

When exporting to **Scikit-learn `Pipeline` / `ColumnTransformer`**:
1. Traverse the validated DAG from `split` -> `train` branch to terminal `sink`.
2. Group parallel column-scoped `StatefulOperator` nodes into a `ColumnTransformer` (e.g., numeric pipeline `[SimpleImputer -> RobustScaler]`, categorical pipeline `[OneHotEncoder(handle_unknown='ignore')]`).
3. Wrap custom `StatelessOperator` nodes in `FunctionTransformer` or generated Polars preprocessing prologue, and wrap `ResampleOperator` (`SMOTE`) via `imblearn.pipeline.Pipeline` when present.
