import { tableFromIPC } from "apache-arrow";
import type {
  ComputeMode,
  DatasetHealthReport,
  DatasetSummary,
  DiagnosticsResult,
  GlobalFilter,
  HypothesisTestResult,
  LogicalType,
  PipelineExecutionResult,
  PipelineGraph,
  PipelineNode,
  SemanticRole,
  SentinelPreviewRequest,
  SentinelPreviewResponse,
  SplitBranch,
  VizAggregateResponse,
  VizChartType,
  VizFilter,
} from "@workbench/ts-contracts";

export const API_BASE_URL =
  process.env.NEXT_PUBLIC_API_URL ?? "http://127.0.0.1:8000";

export type GridRow = Record<string, string | number | boolean | null>;

export interface ArrowWindowResult {
  rows: GridRow[];
  totalRows: number;
  queryMs: number;
  computeMode: ComputeMode;
}

function formatArrowCell(val: unknown): string | number | boolean | null {
  if (val === null || val === undefined) return null;
  if (typeof val === "bigint") return val.toString();
  if (val instanceof Date) return val.toISOString();
  if (typeof val === "number") {
    if (!Number.isFinite(val)) return String(val);
    return Number.isInteger(val) ? val : Number(val.toFixed(4));
  }
  if (typeof val === "boolean" || typeof val === "string") return val;
  if (typeof val === "object" && "toJSON" in (val as Record<string, unknown>)) {
    return String(val);
  }
  return String(val);
}

async function parseError(res: Response, fallback: string): Promise<string> {
  try {
    const data = (await res.json()) as {
      detail?: string | { message?: string; code?: string };
    };
    if (typeof data.detail === "string") return data.detail;
    if (data.detail && typeof data.detail === "object") {
      return `${data.detail.code ? `[${data.detail.code}] ` : ""}${data.detail.message ?? fallback}`;
    }
  } catch {
    // fallback
  }
  return `${fallback} (${res.status})`;
}

export async function listDatasets(): Promise<DatasetSummary[]> {
  const res = await fetch(`${API_BASE_URL}/datasets`, { cache: "no-store" });
  if (!res.ok) throw new Error(await parseError(res, "Failed to list datasets"));
  return (await res.json()) as DatasetSummary[];
}

export async function fetchDatasetHealth(
  datasetId: string
): Promise<DatasetHealthReport> {
  const res = await fetch(`${API_BASE_URL}/datasets/${datasetId}/health`, {
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to fetch dataset health"));
  return (await res.json()) as DatasetHealthReport;
}

export async function patchDatasetSchema(
  datasetId: string,
  overrides: {
    column: string;
    logical_type?: LogicalType | "boolean" | null;
    semantic_role?: SemanticRole | null;
  }[]
): Promise<DatasetHealthReport> {
  const res = await fetch(`${API_BASE_URL}/datasets/${datasetId}/schema`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ overrides }),
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to update column schema"));
  return (await res.json()) as DatasetHealthReport;
}

export function uploadCsvWithProgress(
  file: File,
  onUploadProgress: (pct: number) => void
): Promise<DatasetHealthReport> {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", `${API_BASE_URL}/datasets/upload`);
    xhr.upload.onprogress = (ev) => {
      if (ev.lengthComputable) {
        onUploadProgress(Math.min(95, Math.round((ev.loaded / ev.total) * 95)));
      }
    };
    xhr.onload = () => {
      onUploadProgress(100);
      if (xhr.status >= 200 && xhr.status < 300) {
        try {
          resolve(JSON.parse(xhr.responseText) as DatasetHealthReport);
        } catch {
          reject(new Error("Invalid JSON response from server."));
        }
      } else {
        try {
          const err = JSON.parse(xhr.responseText) as { detail?: string };
          reject(new Error(err.detail ?? `Upload failed (${xhr.status})`));
        } catch {
          reject(new Error(`Upload failed (${xhr.status})`));
        }
      }
    };
    xhr.onerror = () =>
      reject(new Error(`Network error reaching ${API_BASE_URL}. Ensure FastAPI is running on port 8000.`));
    const formData = new FormData();
    formData.append("file", file);
    xhr.send(formData);
  });
}

export async function generateDemoDataset(
  rows = 1_000_000
): Promise<DatasetHealthReport> {
  const res = await fetch(`${API_BASE_URL}/datasets/demo?rows=${rows}`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to generate demo dataset"));
  return (await res.json()) as DatasetHealthReport;
}

export async function fetchSentinelPreview(
  datasetId: string,
  payload: SentinelPreviewRequest,
  signal?: AbortSignal
): Promise<SentinelPreviewResponse> {
  const res = await fetch(`${API_BASE_URL}/api/datasets/${datasetId}/sentinel-preview`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal,
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to preview sentinel matches"));
  return (await res.json()) as SentinelPreviewResponse;
}

export async function fetchArrowWindow(
  datasetId: string,
  params: {
    offset: number;
    limit?: number;
    mode: ComputeMode;
    pipelineId?: string | null;
    nodeId?: string | null;
    branch?: SplitBranch;
    sortBy?: string | null;
    sortDir?: "asc" | "desc";
    filters?: GlobalFilter[];
    signal?: AbortSignal;
  }
): Promise<ArrowWindowResult> {
  const limit = params.limit ?? 500;
  const search = new URLSearchParams({
    offset: String(params.offset),
    limit: String(limit),
    mode: params.mode,
    format: "arrow",
  });
  if (params.pipelineId && params.nodeId) {
    search.set("pipeline_id", params.pipelineId);
    search.set("node_id", params.nodeId);
    search.set("branch", params.branch ?? "out");
  }
  if (params.sortBy) {
    search.set("sort_by", params.sortBy);
    search.set("sort_dir", params.sortDir ?? "asc");
  }
  if (params.filters && params.filters.length > 0) {
    search.set("filters", JSON.stringify(params.filters));
  }

  const res = await fetch(
    `${API_BASE_URL}/datasets/${datasetId}/rows?${search.toString()}`,
    { signal: params.signal, cache: "no-store" }
  );
  if (!res.ok) throw new Error(await parseError(res, "Row window query failed"));

  const totalRows = Number(res.headers.get("X-Total-Rows") ?? "0");
  const queryMs = Number(res.headers.get("X-Query-Ms") ?? "0");
  const computeMode =
    (res.headers.get("X-Compute-Mode") as ComputeMode | null) ?? params.mode;

  const buffer = await res.arrayBuffer();
  const table = tableFromIPC(new Uint8Array(buffer));
  const fieldNames = table.schema.fields.map((f) => f.name);
  const columns = fieldNames.map((name) => table.getChild(name));
  const rowCount = table.numRows;

  const rows: GridRow[] = new Array(rowCount);
  for (let r = 0; r < rowCount; r++) {
    const obj: GridRow = {};
    for (let c = 0; c < fieldNames.length; c++) {
      const col = columns[c];
      obj[fieldNames[c]] = col ? formatArrowCell(col.get(r)) : null;
    }
    rows[r] = obj;
  }

  return { rows, totalRows, queryMs, computeMode };
}

// ---------------------------------------------------------------------------
// Pipeline DAG & Time-Travel APIs
// ---------------------------------------------------------------------------
export async function getOrInitPipeline(datasetId: string): Promise<PipelineGraph> {
  const res = await fetch(`${API_BASE_URL}/pipelines/dataset/${datasetId}`, {
    cache: "no-store",
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to load pipeline"));
  return (await res.json()) as PipelineGraph;
}

export async function savePipelineGraph(
  pipelineId: string,
  payload: {
    dataset_id: string;
    name: string;
    nodes: PipelineNode[];
    compute_mode: ComputeMode;
  }
): Promise<PipelineGraph> {
  const res = await fetch(`${API_BASE_URL}/pipelines/${pipelineId}/graph`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Failed to save pipeline graph"));
  return (await res.json()) as PipelineGraph;
}

export async function executePipelineGraph(
  pipelineId: string,
  payload: { compute_mode: ComputeMode; target_node_key?: string | null }
): Promise<PipelineExecutionResult> {
  const res = await fetch(`${API_BASE_URL}/pipelines/${pipelineId}/execute`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Pipeline execution failed"));
  return (await res.json()) as PipelineExecutionResult;
}

export async function fetchNodeHealth(
  pipelineId: string,
  nodeKey: string,
  mode: ComputeMode
): Promise<DatasetHealthReport> {
  const res = await fetch(
    `${API_BASE_URL}/pipelines/${pipelineId}/nodes/${nodeKey}/health?mode=${mode}`,
    { cache: "no-store" }
  );
  if (!res.ok) throw new Error(await parseError(res, "Failed to load step profile"));
  return (await res.json()) as DatasetHealthReport;
}

// ---------------------------------------------------------------------------
// Visualisation & Stats Lab APIs
// ---------------------------------------------------------------------------
export async function fetchVizAggregate(
  payload: {
    dataset_id: string;
    pipeline_id?: string | null;
    node_key?: string | null;
    branch?: SplitBranch;
    mode: ComputeMode;
    chart_type: VizChartType;
    encodings: Record<string, unknown>;
    filters?: VizFilter[];
  },
  signal?: AbortSignal
): Promise<VizAggregateResponse> {
  const res = await fetch(`${API_BASE_URL}/viz/aggregate`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal,
  });
  if (!res.ok) throw new Error(await parseError(res, "Chart query failed"));
  return (await res.json()) as VizAggregateResponse;
}

export async function fetchMosaicCube(
  payload: {
    dataset_id: string;
    pipeline_id?: string | null;
    node_key?: string | null;
    branch?: SplitBranch;
    mode: ComputeMode;
    active_brush: { column: string; values?: string[]; range?: [number, number] } | null;
    views: { view_id: string; group_by: string[] }[];
  },
  signal?: AbortSignal
): Promise<{ query_ms: number; views: Record<string, { key: string; count: number }[]> }> {
  const res = await fetch(`${API_BASE_URL}/viz/cube/query`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal,
  });
  if (!res.ok) throw new Error(await parseError(res, "Cross-filter cube query failed"));
  return (await res.json()) as {
    query_ms: number;
    views: Record<string, { key: string; count: number }[]>;
  };
}

export async function runStatsHypothesis(payload: {
  dataset_id: string;
  pipeline_id?: string | null;
  node_key?: string | null;
  branch?: SplitBranch;
  mode: ComputeMode;
  test: string;
  params: Record<string, unknown>;
}): Promise<HypothesisTestResult> {
  const res = await fetch(`${API_BASE_URL}/stats/hypothesis`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Hypothesis test failed"));
  return (await res.json()) as HypothesisTestResult;
}

export async function runStatsDiagnostics(payload: {
  dataset_id: string;
  pipeline_id?: string | null;
  node_key?: string | null;
  branch?: SplitBranch;
  mode: ComputeMode;
  kind: "vif" | "mutual_info" | "pca";
  columns: string[];
  target_column?: string | null;
  n_components?: number;
}): Promise<DiagnosticsResult> {
  const res = await fetch(`${API_BASE_URL}/stats/diagnostics`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Diagnostics run failed"));
  return (await res.json()) as DiagnosticsResult;
}

// ---------------------------------------------------------------------------
// Exports
// ---------------------------------------------------------------------------
export async function exportPipelineCode(payload: {
  dataset_id: string;
  pipeline_id?: string | null;
  format: "sklearn_pipeline" | "polars" | "duckdb_sql" | "json_recipe";
}): Promise<{ filename: string; format: string; content: string }> {
  const res = await fetch(`${API_BASE_URL}/export/code`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Code export failed"));
  return (await res.json()) as { filename: string; format: string; content: string };
}

export async function downloadExportFile(
  endpoint: "/export/data" | "/export/report",
  payload: Record<string, unknown>,
  fallbackName: string
): Promise<void> {
  const res = await fetch(`${API_BASE_URL}${endpoint}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseError(res, "Export download failed"));
  const blob = await res.blob();
  const cd = res.headers.get("Content-Disposition") ?? "";
  const match = /filename="([^"]+)"/.exec(cd);
  const filename = match?.[1] ?? fallbackName;
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}
