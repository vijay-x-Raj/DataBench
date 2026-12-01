export type ComputeMode = "sample_50k" | "full_async";

export type WorkbenchMode =
  | "overview"
  | "visualise"
  | "transform"
  | "stats"
  | "pipeline"
  | "export";

export type LogicalType =
  | "numeric"
  | "categorical"
  | "datetime"
  | "text"
  | "geo";

export type AlertSeverity = "info" | "warning" | "critical";

export interface HealthAlert {
  code: string;
  severity: AlertSeverity;
  column: string | null;
  metric: number | string | null;
  message: string;
}

export interface ColumnMoments {
  mean: number | null;
  std: number | null;
  skewness: number | null;
  kurtosis: number | null;
}

export interface ColumnQuantiles {
  min: number | string | null;
  p25: number | null;
  p50: number | null;
  p75: number | null;
  max: number | string | null;
  iqr: number | null;
}

export interface HistogramData {
  kind: "numeric" | "categorical";
  edges?: number[];
  counts: number[];
  labels?: string[];
}

export interface ColumnProfile {
  name: string;
  logical_type: LogicalType;
  physical_type: string;
  inferred_format: string | null;
  null_count: number;
  null_pct: number;
  unique_est: number;
  unique_pct: number;
  min_display: string | null;
  max_display: string | null;
  moments: ColumnMoments;
  quantiles: ColumnQuantiles;
  histogram: HistogramData;
}

export interface DatasetHealthReport {
  dataset_id: string;
  version_id: string;
  name: string;
  status: "ready" | "ingesting" | "failed";
  row_count: number;
  sample_row_count: number;
  column_count: number;
  raw_size_bytes: number;
  parquet_size_bytes: number;
  content_sha256: string;
  ingest_ms: number;
  created_at: string;
  columns: ColumnProfile[];
  alerts: HealthAlert[];
}

export interface DatasetSummary {
  dataset_id: string;
  version_id: string;
  name: string;
  row_count: number;
  sample_row_count: number;
  column_count: number;
  parquet_size_bytes: number;
  content_sha256: string;
  created_at: string;
  alert_count: number;
}

// ---------------------------------------------------------------------------
// Pipeline DAG & Transform Contracts
// ---------------------------------------------------------------------------
export type NodeCategory =
  | "source"
  | "stateless_transform"
  | "stateful_fit_transform"
  | "split"
  | "resample"
  | "code_escape"
  | "sink";

export type SplitBranch = "out" | "train" | "val" | "test";

export interface NodeInputEdge {
  source_node_key: string;
  source_port: SplitBranch;
  target_port: "in" | "fit_ref" | "transform_target";
}

export interface CodeSpec {
  language: "polars_python" | "duckdb_sql";
  source: string;
}

export interface PipelineNode {
  node_key: string;
  schema_version: 1;
  category: NodeCategory;
  op_name: string;
  label: string;
  inputs: NodeInputEdge[];
  params: Record<string, unknown>;
  code_spec?: CodeSpec | null;
  cache_policy?: "auto" | "force_materialize" | "bypass";
  is_disabled?: boolean;
  ui_meta?: { x: number; y: number; collapsed?: boolean };
}

export interface ValidationIssue {
  code: string;
  node_key: string | null;
  severity: "error" | "warning";
  message: string;
}

export interface NodeCacheStatus {
  node_key: string;
  cache_key: string;
  cache_hit: boolean;
  category: NodeCategory;
  branch_outputs: SplitBranch[];
  row_counts?: Partial<Record<SplitBranch, number>>;
  duration_ms?: number;
}

export interface PipelineGraph {
  pipeline_id: string;
  dataset_id: string;
  name: string;
  revision: number;
  nodes: PipelineNode[];
  is_valid: boolean;
  validation_errors: ValidationIssue[];
  nodes_status: NodeCacheStatus[];
  updated_at: string;
}

export interface PipelineExecutionResult {
  pipeline_id: string;
  compute_mode: ComputeMode;
  total_ms: number;
  nodes_status: NodeCacheStatus[];
  active_node_key: string;
  health_report: DatasetHealthReport | null;
}

// ---------------------------------------------------------------------------
// Visualisation & Stats Lab Contracts
// ---------------------------------------------------------------------------
export type VizChartType =
  | "histogram"
  | "bar"
  | "scatter"
  | "heatmap_corr"
  | "boxplot"
  | "contingency"
  | "pairplot"
  | "parallel_coords"
  | "timeseries"
  | "qq";

export interface VizFilter {
  column: string;
  op: "in" | "range" | "eq";
  value: unknown;
}

export interface VizAggregateResponse {
  chart_type: VizChartType;
  render_strategy: "vector" | "binned_2d";
  total_points: number;
  threshold_triggered: boolean;
  query_ms: number;
  data: Record<string, unknown>;
}

export interface HypothesisTestResult {
  test: string;
  statistic: number | null;
  p_value: number | null;
  significant: boolean;
  alpha: number;
  effect_size?: { name: string; value: number | null } | null;
  interpretation: string;
  group_summaries?: Record<string, Record<string, number | string | null>>;
  query_ms: number;
}

export interface DiagnosticsResult {
  kind: "vif" | "mutual_info" | "pca";
  query_ms: number;
  data: Record<string, unknown>;
}
