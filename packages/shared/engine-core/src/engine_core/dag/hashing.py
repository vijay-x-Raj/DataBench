from __future__ import annotations

import hashlib
import json
from typing import Any

ENGINE_ABI_VERSION = "1.0.0"


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_node_cache_key(
    *,
    compute_mode: str,
    node: dict[str, Any],
    upstream_hashes: list[dict[str, str]],
    operator_version: str = "1.0.0",
) -> str:
    """Compute deterministic SHA-256 cache key for a DAG node and its upstream lineage."""
    sorted_upstreams = sorted(
        upstream_hashes,
        key=lambda u: (u["target_port"], u["source_port"], u["upstream_cache_key"]),
    )

    payload = {
        "abi": ENGINE_ABI_VERSION,
        "compute_mode": compute_mode,
        "category": node["category"],
        "op_name": node["op_name"],
        "operator_version": operator_version,
        "params": node.get("params", {}),
        "code_spec": node.get("code_spec"),
        "upstreams": sorted_upstreams,
    }
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
