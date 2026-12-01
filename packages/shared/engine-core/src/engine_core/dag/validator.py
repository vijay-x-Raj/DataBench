from __future__ import annotations

from collections import defaultdict, deque
from typing import Any


class DAGValidationError(ValueError):
    """Raised when a pipeline DAG contains cycles or data-leakage violations."""

    def __init__(self, issues: list[dict[str, Any]]) -> None:
        self.issues = issues
        super().__init__(issues[0]["message"] if issues else "Invalid pipeline DAG.")


def _node_requires_fit(node: dict[str, Any]) -> bool:
    if node.get("category") != "stateful_fit_transform":
        return False
    if node.get("op_name") == "fill_missing":
        strategy = str((node.get("params") or {}).get("strategy", "median"))
        if strategy in ("constant", "ffill", "bfill"):
            return False
    return True


def _extract_target_columns(node: dict[str, Any]) -> list[str]:
    p = node.get("params") or {}
    cols: list[str] = []
    if isinstance(p.get("columns"), list):
        cols.extend(str(c) for c in p["columns"])
    for key in ("column", "from_column", "left_column", "right_column"):
        if p.get(key):
            cols.append(str(p[key]))
    return cols


def topological_sort_nodes(nodes: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return topologically ordered active nodes plus any structural cycle/reference issues."""
    active_nodes = [n for n in nodes if not n.get("is_disabled", False)]
    by_key = {n["node_key"]: n for n in active_nodes}
    issues: list[dict[str, Any]] = []

    in_degree: dict[str, int] = {k: 0 for k in by_key}
    adj: dict[str, list[str]] = defaultdict(list)

    for node in active_nodes:
        nk = node["node_key"]
        seen_parents: set[str] = set()
        for edge in node.get("inputs", []):
            src = edge["source_node_key"]
            if src not in by_key:
                issues.append(
                    {
                        "code": "ERR_MISSING_UPSTREAM",
                        "node_key": nk,
                        "severity": "error",
                        "message": f"Node '{nk}' references missing or disabled upstream '{src}'.",
                    }
                )
                continue
            if src not in seen_parents:
                adj[src].append(nk)
                in_degree[nk] += 1
                seen_parents.add(src)

    queue: deque[str] = deque(k for k, deg in in_degree.items() if deg == 0)
    ordered: list[dict[str, Any]] = []

    while queue:
        curr = queue.popleft()
        ordered.append(by_key[curr])
        for nxt in adj[curr]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(ordered) != len(by_key):
        issues.append(
            {
                "code": "ERR_CYCLE_DETECTED",
                "node_key": None,
                "severity": "error",
                "message": "Pipeline contains a cycle; graphs must be strictly acyclic (DAG).",
            }
        )

    return ordered, issues


def validate_pipeline_dag(
    nodes: list[dict[str, Any]],
    column_roles: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Validate DAG topology, enforce leakage-safe fit/transform and resample rules,
    flag pre-split stateful fits, and warn when mutating ID or Target columns.
    """
    ordered, issues = topological_sort_nodes(nodes)
    if any(i["code"] == "ERR_CYCLE_DETECTED" for i in issues):
        return ordered, issues

    node_has_split_ancestor: dict[str, bool] = {}

    for node in ordered:
        nk = node["node_key"]
        cat = node["category"]
        inputs = node.get("inputs", [])

        has_split = any(node_has_split_ancestor.get(e["source_node_key"], False) for e in inputs)
        if cat == "split":
            node_has_split_ancestor[nk] = True
            if has_split:
                issues.append(
                    {
                        "code": "ERR_NESTED_SPLIT",
                        "node_key": nk,
                        "severity": "warning",
                        "message": f"Split node '{nk}' sits downstream of an existing split.",
                    }
                )
            continue

        node_has_split_ancestor[nk] = has_split

        # Rule 1a: Stateful fit/transform placed BEFORE any Train/Test split -> Leakage Risk Warning
        if _node_requires_fit(node) and not has_split:
            issues.append(
                {
                    "code": "WARN_PRE_SPLIT_STATEFUL",
                    "node_key": nk,
                    "severity": "warning",
                    "message": (
                        f"Data Leakage Risk: {node.get('label', nk)} is fitting on the full dataset. "
                        "Insert a Train/Test Split node upstream."
                    ),
                }
            )

        # Rule 1b: Stateful fit/transform downstream of a split must fit strictly on 'train'
        if cat == "stateful_fit_transform" and has_split:
            fit_edges = [e for e in inputs if e.get("target_port") == "fit_ref"]
            if fit_edges:
                bad_fits = [e for e in fit_edges if e.get("source_port") != "train"]
                if bad_fits:
                    issues.append(
                        {
                            "code": "ERR_DATA_LEAKAGE_DETECTED",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                f"Stateful node '{nk}' cannot fit on '{bad_fits[0]['source_port']}' port; "
                                "fit_ref must originate strictly from the 'train' split."
                            ),
                        }
                    )
            else:
                target_ports = {e.get("source_port", "out") for e in inputs}
                if "train" not in target_ports:
                    issues.append(
                        {
                            "code": "ERR_DATA_LEAKAGE_DETECTED",
                            "node_key": nk,
                            "severity": "error",
                            "message": (
                                f"Stateful node '{nk}' operates on {sorted(target_ports)} without a "
                                "'train' fit_ref edge. Wire 'train' -> fit_ref to prevent leakage."
                            ),
                        }
                    )

        # Rule 2: Resampling (SMOTE / over / under-sampling) is forbidden on val/test or pre-split
        if cat == "resample":
            if not has_split:
                issues.append(
                    {
                        "code": "WARN_PRE_SPLIT_RESAMPLE",
                        "node_key": nk,
                        "severity": "warning",
                        "message": f"Resampling node '{nk}' must sit strictly on the 'train' branch after a split.",
                    }
                )
            eval_edges = [e for e in inputs if e.get("source_port") in ("val", "test")]
            if eval_edges:
                issues.append(
                    {
                        "code": "ERR_RESAMPLE_ON_EVAL_SPLIT",
                        "node_key": nk,
                        "severity": "error",
                        "message": (
                            f"Resampling node '{nk}' cannot run on '{eval_edges[0]['source_port']}' split; "
                            "resampling is strictly permitted on 'train' only."
                        ),
                    }
                )

        # Rule 3: Warn when scaling/imputing/encoding/clipping an ID or Target column
        if column_roles and cat in ("stateful_fit_transform", "stateless_transform"):
            if node["op_name"] not in ("filter_rows", "drop_columns", "rename_column"):
                for col in _extract_target_columns(node):
                    role = column_roles.get(col)
                    if role in ("id", "target"):
                        issues.append(
                            {
                                "code": "WARN_MUTATING_ID_OR_TARGET",
                                "node_key": nk,
                                "severity": "warning",
                                "message": (
                                    f"Column '{col}' has semantic role '{role.upper()}'; "
                                    f"verify you intend to apply '{node['op_name']}' to it."
                                ),
                            }
                        )

        # Rule 4: Code escape hatch placed before split gets a transparency warning
        if cat == "code_escape" and not has_split:
            issues.append(
                {
                    "code": "WARN_UNVERIFIED_CODE_PRE_SPLIT",
                    "node_key": nk,
                    "severity": "warning",
                    "message": (
                        f"Custom code node '{nk}' runs before a split; ensure it performs no "
                        "cross-row aggregations that leak target/distribution stats."
                    ),
                }
            )

    return ordered, issues


def compute_leakage_status(
    ordered: list[dict[str, Any]],
    issues: list[dict[str, Any]],
) -> str:
    """
    Classify overall DAG ML-safety state:
      - 'error_leakage': blocking cycle or fit_ref/resample leakage error
      - 'warning_pre_split': one or more stateful/resample nodes fit before any split
      - 'safe': at least one stateful node exists and ALL stateful/resample nodes are safely post-split
      - 'stateless': no stateful fit nodes exist yet
    """
    if any(i["severity"] == "error" for i in issues):
        return "error_leakage"
    if any(i["code"] in ("WARN_PRE_SPLIT_STATEFUL", "WARN_PRE_SPLIT_RESAMPLE") for i in issues):
        return "warning_pre_split"
    has_stateful = any(_node_requires_fit(n) or n.get("category") == "resample" for n in ordered)
    has_split = any(n.get("category") == "split" for n in ordered)
    if has_stateful and has_split:
        return "safe"
    if has_split:
        return "safe"
    return "stateless"
