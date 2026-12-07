import { create } from "zustand";
import type {
  ComputeMode,
  DatasetHealthReport,
  DatasetSummary,
  GlobalFilter,
  LogicalType,
  NodeInputEdge,
  PipelineExecutionResult,
  PipelineGraph,
  PipelineNode,
  SemanticRole,
  SplitBranch,
  TableCellPatch,
  ValidationIssue,
  WorkbenchMode,
} from "@workbench/ts-contracts";
import {
  executePipelineGraph,
  fetchDatasetHealth,
  fetchNodeHealth,
  generateDemoDataset,
  getOrInitPipeline,
  listDatasets,
  patchDatasetSchema,
  savePipelineGraph,
  uploadCsvWithProgress,
} from "@/lib/arrowClient";

interface WorkbenchState {
  datasets: DatasetSummary[];
  activeDatasetId: string | null;
  healthReport: DatasetHealthReport | null;
  rawHealthReport: DatasetHealthReport | null;
  pipeline: PipelineGraph | null;
  activeNodeKey: string | null;
  editingNodeKey: string | null;
  activeBranch: SplitBranch;
  activeMode: WorkbenchMode;
  computeMode: ComputeMode;
  selectedColumn: string | null;
  selectedColumns: string[];
  selectedRowIndices: number[];
  activeCell: { row: number; col: string } | null;
  pinnedColumns: string[];
  undoStack: PipelineNode[][];
  redoStack: PipelineNode[][];
  activeFilters: GlobalFilter[];
  transformPresetRequest: { op: string; columns: string[]; nonce: number } | null;
  sortBy: string | null;
  sortDir: "asc" | "desc";
  lastQueryMs: number | null;
  isUploading: boolean;
  isExecutingPipeline: boolean;
  uploadPct: number;
  uploadStage: string | null;
  errorMessage: string | null;
  dismissedSentinelCols: Record<string, boolean>;

  setActiveMode: (mode: WorkbenchMode) => void;
  setComputeMode: (mode: ComputeMode) => void;
  setSelectedColumn: (col: string | null) => void;
  toggleColumnSelection: (col: string, mode?: "single" | "toggle" | "range") => void;
  toggleRowSelection: (rowIdx: number, mode?: "single" | "toggle" | "range") => void;
  setActiveCell: (cell: { row: number; col: string } | null) => void;
  clearSelection: () => void;
  togglePinColumn: (col: string) => void;
  setActiveBranch: (branch: SplitBranch) => void;
  setEditingNodeKey: (nodeKey: string | null) => void;
  setSort: (col: string | null, dir?: "asc" | "desc" | null) => void;
  setLastQueryMs: (ms: number | null) => void;
  clearError: () => void;
  dismissSentinelWarning: (datasetId: string, columnName: string, dismissed?: boolean) => void;

  setGlobalFilter: (filter: GlobalFilter) => void;
  removeGlobalFilter: (column: string, op?: GlobalFilter["op"]) => void;
  clearGlobalFilters: () => void;
  promoteFiltersToDagStep: () => Promise<boolean>;
  openTransformWithPreset: (op: string, columns?: string[]) => void;
  plotSelectedColumns: (columns: string[]) => void;

  loadInitialDatasets: () => Promise<void>;
  selectDataset: (datasetId: string) => Promise<void>;
  uploadCsv: (file: File) => Promise<void>;
  loadDemoDataset: (rows?: number) => Promise<void>;

  inspectPipelineStep: (nodeKey: string) => Promise<void>;
  appendAndExecuteStep: (
    newNode: Omit<PipelineNode, "schema_version" | "inputs"> & {
      inputs?: PipelineNode["inputs"];
    }
  ) => Promise<boolean>;
  replaceAndExecuteNodes: (
    nodes: PipelineNode[],
    options?: { pushUndo?: boolean }
  ) => Promise<boolean>;
  undoPipeline: () => Promise<boolean>;
  redoPipeline: () => Promise<boolean>;
  renameColumnInline: (oldName: string, newName: string) => Promise<boolean>;
  patchCellInline: (
    rowIndex: number,
    column: string,
    value: string | number | boolean | null
  ) => Promise<boolean>;
  dropSelectedRows: (rowIndices: number[]) => Promise<boolean>;
  reorderColumnsInline: (order: string[]) => Promise<boolean>;
  updateNodeAndExecute: (
    nodeKey: string,
    patch: {
      label?: string;
      params?: Record<string, unknown>;
      code_spec?: PipelineNode["code_spec"];
    }
  ) => Promise<boolean>;
  deleteNodeAndRewire: (nodeKey: string) => Promise<boolean>;
  revertSentinelNormalization: (column: string, token?: string) => Promise<boolean>;
  applySuggestedFix: (issue: ValidationIssue) => Promise<boolean>;
  forkBranchFromStep: (nodeKey: string) => Promise<void>;
  updateColumnSchema: (
    overrides: {
      column: string;
      logical_type?: LogicalType | "boolean" | null;
      semantic_role?: SemanticRole | null;
    }[]
  ) => Promise<void>;
}

export const useWorkbenchStore = create<WorkbenchState>((set, get) => ({
  datasets: [],
  activeDatasetId: null,
  healthReport: null,
  rawHealthReport: null,
  pipeline: null,
  activeNodeKey: null,
  editingNodeKey: null,
  activeBranch: "out",
  activeMode: "overview",
  computeMode: "sample_50k",
  selectedColumn: null,
  selectedColumns: [],
  selectedRowIndices: [],
  activeCell: null,
  pinnedColumns: [],
  undoStack: [],
  redoStack: [],
  activeFilters: [],
  transformPresetRequest: null,
  sortBy: null,
  sortDir: "asc",
  lastQueryMs: null,
  isUploading: false,
  isExecutingPipeline: false,
  uploadPct: 0,
  uploadStage: null,
  errorMessage: null,
  dismissedSentinelCols: {},

  setActiveMode: (activeMode) => set({ activeMode }),
  setComputeMode: (computeMode) => {
    set({ computeMode });
    const { pipeline, activeNodeKey, inspectPipelineStep } = get();
    if (pipeline && activeNodeKey && activeNodeKey !== "src_dataset") {
      void inspectPipelineStep(activeNodeKey);
    }
  },
  setSelectedColumn: (selectedColumn) =>
    set({
      selectedColumn,
      selectedColumns: selectedColumn ? [selectedColumn] : [],
    }),
  toggleColumnSelection: (col, mode = "single") => {
    const { selectedColumns, selectedColumn, healthReport } = get();
    if (mode === "single") {
      set({ selectedColumn: col, selectedColumns: [col] });
      return;
    }
    if (mode === "toggle") {
      const exists = selectedColumns.includes(col);
      const next = exists
        ? selectedColumns.filter((c) => c !== col)
        : [...selectedColumns, col];
      set({
        selectedColumns: next,
        selectedColumn: exists ? (next[next.length - 1] ?? null) : col,
      });
      return;
    }
    // Range selection across columns
    const colNames = (healthReport?.columns ?? []).map((c) => c.name);
    const anchor = selectedColumn ?? selectedColumns[selectedColumns.length - 1] ?? col;
    const aIdx = colNames.indexOf(anchor);
    const bIdx = colNames.indexOf(col);
    if (aIdx === -1 || bIdx === -1) {
      set({ selectedColumn: col, selectedColumns: [col] });
      return;
    }
    const lo = Math.min(aIdx, bIdx);
    const hi = Math.max(aIdx, bIdx);
    const rangeCols = colNames.slice(lo, hi + 1);
    set({ selectedColumns: rangeCols, selectedColumn: col });
  },
  toggleRowSelection: (rowIdx, mode = "single") => {
    const { selectedRowIndices } = get();
    if (mode === "single") {
      set({ selectedRowIndices: [rowIdx] });
      return;
    }
    if (mode === "toggle") {
      const exists = selectedRowIndices.includes(rowIdx);
      const next = exists
        ? selectedRowIndices.filter((r) => r !== rowIdx)
        : [...selectedRowIndices, rowIdx].sort((a, b) => a - b);
      set({ selectedRowIndices: next });
      return;
    }
    const anchor = selectedRowIndices[selectedRowIndices.length - 1] ?? rowIdx;
    const lo = Math.min(anchor, rowIdx);
    const hi = Math.max(anchor, rowIdx);
    const next: number[] = [];
    for (let i = lo; i <= hi && next.length < 5000; i++) {
      next.push(i);
    }
    set({ selectedRowIndices: next });
  },
  setActiveCell: (activeCell) => set({ activeCell }),
  clearSelection: () =>
    set({ selectedColumns: [], selectedRowIndices: [], activeCell: null }),
  togglePinColumn: (col) =>
    set((state) => ({
      pinnedColumns: state.pinnedColumns.includes(col)
        ? state.pinnedColumns.filter((c) => c !== col)
        : [...state.pinnedColumns, col],
    })),
  setActiveBranch: (activeBranch) => set({ activeBranch }),
  setEditingNodeKey: (editingNodeKey) => set({ editingNodeKey }),
  setSort: (col, explicitDir = null) => {
    const { sortBy, sortDir } = get();
    if (!col) {
      set({ sortBy: null, sortDir: "asc" });
      return;
    }
    if (explicitDir) {
      set({ sortBy: col, sortDir: explicitDir });
      return;
    }
    if (sortBy === col) {
      if (sortDir === "asc") set({ sortDir: "desc" });
      else set({ sortBy: null, sortDir: "asc" });
    } else {
      set({ sortBy: col, sortDir: "asc" });
    }
  },
  setLastQueryMs: (lastQueryMs) => set({ lastQueryMs }),
  clearError: () => set({ errorMessage: null }),
  dismissSentinelWarning: (datasetId, columnName, dismissed = true) =>
    set((state) => {
      const next = { ...state.dismissedSentinelCols };
      const key = `${datasetId}:${columnName}`;
      if (dismissed) {
        next[key] = true;
      } else {
        delete next[key];
      }
      return { dismissedSentinelCols: next };
    }),
  setGlobalFilter: (filter) =>
    set((state) => {
      const filtered = state.activeFilters.filter(
        (f) => !(f.column === filter.column && f.op === filter.op)
      );
      return { activeFilters: [...filtered, filter] };
    }),
  removeGlobalFilter: (column, op) =>
    set((state) => ({
      activeFilters: state.activeFilters.filter((f) =>
        op ? !(f.column === column && f.op === op) : f.column !== column
      ),
    })),
  clearGlobalFilters: () => set({ activeFilters: [] }),
  promoteFiltersToDagStep: async () => {
    const { pipeline, activeDatasetId, activeFilters, activeNodeKey } = get();
    if (!pipeline || !activeDatasetId || activeFilters.length === 0) return false;
    let nodes = [...pipeline.nodes];
    let parentKey =
      activeNodeKey ?? nodes[nodes.length - 1]?.node_key ?? "src_dataset";
    for (let i = 0; i < activeFilters.length; i++) {
      const f = activeFilters[i];
      const opMapped =
        f.op === "eq" || f.op === "gt" || f.op === "lt" || f.op === "in" || f.op === "between"
          ? f.op
          : "eq";
      const valDisplay = Array.isArray(f.value)
        ? f.value.join(", ")
        : String(f.value ?? "");
      const nk = `filter_${f.column.replace(/[^a-zA-Z0-9_]/g, "_").slice(0, 14)}_${Date.now().toString(36).slice(-3)}_${i}`;
      nodes = [
        ...nodes,
        {
          node_key: nk,
          schema_version: 1,
          category: "stateless_transform",
          op_name: "filter_rows",
          label: `Filter ${f.column} ${opMapped} ${valDisplay}`,
          inputs: [{ source_node_key: parentKey, source_port: "out", target_port: "in" }],
          params: { column: f.column, operator: opMapped, value: f.value },
          ui_meta: { x: 120 + nodes.length * 260, y: 140 },
        },
      ];
      parentKey = nk;
    }
    const ok = await get().replaceAndExecuteNodes(nodes);
    if (ok) {
      set({ activeFilters: [] });
    }
    return ok;
  },
  openTransformWithPreset: (op, columns = []) => {
    const { selectedColumn, selectedColumns } = get();
    const cols =
      columns.length > 0
        ? columns
        : selectedColumns.length > 0
          ? selectedColumns
          : selectedColumn
            ? [selectedColumn]
            : [];
    set({
      selectedColumns: cols,
      selectedColumn: cols[0] ?? selectedColumn,
      transformPresetRequest: { op, columns: cols, nonce: Date.now() },
      activeMode: "transform",
    });
  },
  plotSelectedColumns: (columns) => {
    const { selectedColumn } = get();
    const cols = columns.length > 0 ? columns : selectedColumn ? [selectedColumn] : [];
    set({
      selectedColumns: cols,
      selectedColumn: cols[0] ?? selectedColumn,
      activeMode: "visualise",
    });
  },

  loadInitialDatasets: async () => {
    try {
      const list = await listDatasets();
      set({ datasets: list });
      if (list.length > 0 && !get().activeDatasetId) {
        await get().selectDataset(list[0].dataset_id);
      }
    } catch {
      // Backend may not be up yet
    }
  },

  selectDataset: async (datasetId) => {
    set({
      activeDatasetId: datasetId,
      errorMessage: null,
      sortBy: null,
      sortDir: "asc",
      activeBranch: "out",
    });
    try {
      const [report, pipe] = await Promise.all([
        fetchDatasetHealth(datasetId),
        getOrInitPipeline(datasetId),
      ]);
      const lastNode = pipe.nodes[pipe.nodes.length - 1]?.node_key ?? "src_dataset";
      set({
        rawHealthReport: report,
        healthReport: report,
        pipeline: pipe,
        activeNodeKey: lastNode,
        selectedColumn: report.columns[0]?.name ?? null,
        selectedColumns: report.columns[0]?.name ? [report.columns[0].name] : [],
        selectedRowIndices: [],
        activeCell: null,
        pinnedColumns: [],
        undoStack: [],
        redoStack: [],
        activeFilters: [],
      });
    } catch (err) {
      set({
        errorMessage:
          err instanceof Error ? err.message : "Failed to load dataset.",
      });
    }
  },

  uploadCsv: async (file) => {
    set({
      isUploading: true,
      uploadPct: 2,
      uploadStage: "Streaming CSV -> Zstd Parquet",
      errorMessage: null,
    });
    try {
      const report = await uploadCsvWithProgress(file, (pct) => {
        set({
          uploadPct: pct,
          uploadStage:
            pct < 95
              ? `Uploading CSV (${pct}%)`
              : "Converting to Parquet & computing sketches...",
        });
      });
      const [list, pipe] = await Promise.all([
        listDatasets(),
        getOrInitPipeline(report.dataset_id),
      ]);
      set({
        datasets: list,
        activeDatasetId: report.dataset_id,
        rawHealthReport: report,
        healthReport: report,
        pipeline: pipe,
        activeNodeKey: "src_dataset",
        activeBranch: "out",
        selectedColumn: report.columns[0]?.name ?? null,
        selectedColumns: report.columns[0]?.name ? [report.columns[0].name] : [],
        selectedRowIndices: [],
        activeCell: null,
        pinnedColumns: [],
        undoStack: [],
        redoStack: [],
        activeFilters: [],
        sortBy: null,
        sortDir: "asc",
        isUploading: false,
        uploadPct: 100,
        uploadStage: null,
      });
    } catch (err) {
      set({
        isUploading: false,
        uploadPct: 0,
        uploadStage: null,
        errorMessage: err instanceof Error ? err.message : "CSV upload failed.",
      });
    }
  },

  loadDemoDataset: async (rows = 1_000_000) => {
    set({
      isUploading: true,
      uploadPct: 45,
      uploadStage: `Generating ${(rows / 1_000_000).toFixed(1)}M-row CSV -> Parquet + sketches...`,
      errorMessage: null,
    });
    try {
      const report = await generateDemoDataset(rows);
      const [list, pipe] = await Promise.all([
        listDatasets(),
        getOrInitPipeline(report.dataset_id),
      ]);
      set({
        datasets: list,
        activeDatasetId: report.dataset_id,
        rawHealthReport: report,
        healthReport: report,
        pipeline: pipe,
        activeNodeKey: "src_dataset",
        activeBranch: "out",
        selectedColumn: report.columns[0]?.name ?? null,
        selectedColumns: report.columns[0]?.name ? [report.columns[0].name] : [],
        selectedRowIndices: [],
        activeCell: null,
        pinnedColumns: [],
        undoStack: [],
        redoStack: [],
        activeFilters: [],
        sortBy: null,
        sortDir: "asc",
        isUploading: false,
        uploadPct: 100,
        uploadStage: null,
      });
    } catch (err) {
      set({
        isUploading: false,
        uploadPct: 0,
        uploadStage: null,
        errorMessage:
          err instanceof Error ? err.message : "Demo generation failed.",
      });
    }
  },

  inspectPipelineStep: async (nodeKey) => {
    const { pipeline, rawHealthReport, computeMode } = get();
    if (!pipeline) return;
    if (nodeKey === "src_dataset" && rawHealthReport) {
      set({
        activeNodeKey: nodeKey,
        activeBranch: "out",
        healthReport: rawHealthReport,
        sortBy: null,
      });
      return;
    }

    try {
      const stepHealth = await fetchNodeHealth(
        pipeline.pipeline_id,
        nodeKey,
        computeMode
      );
      const status = pipeline.nodes_status.find((s) => s.node_key === nodeKey);
      const branch = status?.branch_outputs.includes("train")
        ? "train"
        : (status?.branch_outputs[0] ?? "out");
      set({
        activeNodeKey: nodeKey,
        activeBranch: branch,
        healthReport: stepHealth,
        sortBy: null,
      });
    } catch {
      // If step isn't materialized yet, execute up to this node
      set({ isExecutingPipeline: true, errorMessage: null });
      try {
        const res = await executePipelineGraph(pipeline.pipeline_id, {
          compute_mode: computeMode,
          target_node_key: nodeKey,
        });
        const status = res.nodes_status.find((s) => s.node_key === nodeKey);
        const branch = status?.branch_outputs.includes("train")
          ? "train"
          : (status?.branch_outputs[0] ?? "out");
        const statusByKey = new Map(res.nodes_status.map((s) => [s.node_key, s]));
        set({
          pipeline: {
            ...pipeline,
            leakage_status: res.leakage_status ?? pipeline.leakage_status,
            validation_errors: res.validation_issues ?? pipeline.validation_errors,
            nodes_status: pipeline.nodes_status.map((s) => statusByKey.get(s.node_key) ?? s),
          },
          activeNodeKey: nodeKey,
          activeBranch: branch,
          healthReport: res.health_report ?? rawHealthReport,
          lastQueryMs: res.total_ms,
          isExecutingPipeline: false,
        });
      } catch (err) {
        set({
          isExecutingPipeline: false,
          errorMessage:
            err instanceof Error ? err.message : "Failed to inspect step.",
        });
      }
    }
  },

  appendAndExecuteStep: async (partialNode) => {
    const { pipeline, activeDatasetId, activeNodeKey } = get();
    if (!pipeline || !activeDatasetId) return false;

    const parentKey =
      activeNodeKey ??
      pipeline.nodes[pipeline.nodes.length - 1]?.node_key ??
      "src_dataset";

    // Linear topology wiring: virtual `__split` isolation is enforced inside the engine.
    const inputs: NodeInputEdge[] = partialNode.inputs ?? [
      {
        source_node_key: parentKey,
        source_port: "out",
        target_port: "in",
      },
    ];

    const fullNode: PipelineNode = {
      ...partialNode,
      schema_version: 1,
      inputs,
      ui_meta: partialNode.ui_meta ?? {
        x: 120 + pipeline.nodes.length * 260,
        y: 140,
      },
    };

    const nextNodes = [...pipeline.nodes, fullNode];
    return await get().replaceAndExecuteNodes(nextNodes);
  },

  replaceAndExecuteNodes: async (nextNodes, options) => {
    const { pipeline, activeDatasetId, computeMode, rawHealthReport, undoStack } = get();
    if (!pipeline || !activeDatasetId) return false;

    const pushUndo = options?.pushUndo ?? true;
    const prevSnapshot = pushUndo
      ? (JSON.parse(JSON.stringify(pipeline.nodes)) as PipelineNode[])
      : null;

    set({ isExecutingPipeline: true, errorMessage: null });
    try {
      const saved = await savePipelineGraph(pipeline.pipeline_id, {
        dataset_id: activeDatasetId,
        name: pipeline.name,
        nodes: nextNodes,
        compute_mode: computeMode,
      });
      if (!saved.is_valid) {
        set({
          pipeline: saved,
          isExecutingPipeline: false,
          errorMessage:
            saved.validation_errors.find((e) => e.severity === "error")?.message ??
            "Pipeline validation failed.",
        });
        return false;
      }

      const execRes = await executePipelineGraph(pipeline.pipeline_id, {
        compute_mode: computeMode,
      });
      const lastStatus = execRes.nodes_status[execRes.nodes_status.length - 1];
      const branch = lastStatus?.branch_outputs.includes("train")
        ? "train"
        : (lastStatus?.branch_outputs[0] ?? "out");

      const statusByKey = new Map(execRes.nodes_status.map((s) => [s.node_key, s]));
      const mergedStatuses = saved.nodes_status.map((s) => ({
        ...(statusByKey.get(s.node_key) ?? s),
        cache_hit: true,
      }));

      set({
        pipeline: {
          ...saved,
          leakage_status: execRes.leakage_status ?? saved.leakage_status,
          validation_errors: execRes.validation_issues ?? saved.validation_errors,
          nodes_status: mergedStatuses,
        },
        activeNodeKey: execRes.active_node_key,
        activeBranch: branch,
        healthReport: execRes.health_report ?? rawHealthReport,
        lastQueryMs: execRes.total_ms,
        sortBy: null,
        isExecutingPipeline: false,
        ...(prevSnapshot
          ? {
              undoStack: [...undoStack.slice(-29), prevSnapshot],
              redoStack: [],
            }
          : {}),
      });
      return true;
    } catch (err) {
      set({
        isExecutingPipeline: false,
        errorMessage:
          err instanceof Error ? err.message : "Pipeline execution failed.",
      });
      return false;
    }
  },

  undoPipeline: async () => {
    const { undoStack, redoStack, pipeline, isExecutingPipeline } = get();
    if (isExecutingPipeline || !pipeline || undoStack.length === 0) return false;
    const prevNodes = undoStack[undoStack.length - 1];
    const currentSnapshot = JSON.parse(JSON.stringify(pipeline.nodes)) as PipelineNode[];
    const ok = await get().replaceAndExecuteNodes(prevNodes, { pushUndo: false });
    if (ok) {
      set({
        undoStack: undoStack.slice(0, -1),
        redoStack: [...redoStack.slice(-29), currentSnapshot],
      });
    }
    return ok;
  },

  redoPipeline: async () => {
    const { undoStack, redoStack, pipeline, isExecutingPipeline } = get();
    if (isExecutingPipeline || !pipeline || redoStack.length === 0) return false;
    const nextNodes = redoStack[redoStack.length - 1];
    const currentSnapshot = JSON.parse(JSON.stringify(pipeline.nodes)) as PipelineNode[];
    const ok = await get().replaceAndExecuteNodes(nextNodes, { pushUndo: false });
    if (ok) {
      set({
        undoStack: [...undoStack.slice(-29), currentSnapshot],
        redoStack: redoStack.slice(0, -1),
      });
    }
    return ok;
  },

  renameColumnInline: async (oldName, newName) => {
    const trimmed = newName.trim();
    if (!trimmed || trimmed === oldName) return false;
    const { pipeline, activeNodeKey, selectedColumns, selectedColumn, pinnedColumns } = get();
    if (!pipeline) return false;

    const lastNode = pipeline.nodes[pipeline.nodes.length - 1];
    const isAtTip = !activeNodeKey || activeNodeKey === lastNode?.node_key;

    let ok = false;
    if (isAtTip && lastNode?.op_name === "rename_columns") {
      const prevMap = { ...((lastNode.params?.mapping as Record<string, string>) ?? {}) };
      const existingOrigKey = Object.keys(prevMap).find((k) => prevMap[k] === oldName);
      if (existingOrigKey !== undefined) {
        if (existingOrigKey === trimmed) {
          delete prevMap[existingOrigKey];
        } else {
          prevMap[existingOrigKey] = trimmed;
        }
      } else {
        prevMap[oldName] = trimmed;
      }
      const cnt = Object.keys(prevMap).length;
      ok =
        cnt === 0
          ? await get().deleteNodeAndRewire(lastNode.node_key)
          : await get().updateNodeAndExecute(lastNode.node_key, {
              label: cnt === 1 ? `Rename ${Object.keys(prevMap)[0]} -> ${Object.values(prevMap)[0]}` : `Rename ${cnt} columns`,
              params: { mapping: prevMap },
            });
    } else {
      ok = await get().appendAndExecuteStep({
        node_key: `rename_cols_${Date.now().toString(36).slice(-4)}`,
        category: "stateless_transform",
        op_name: "rename_columns",
        label: `Rename ${oldName} -> ${trimmed}`,
        params: { mapping: { [oldName]: trimmed } },
      });
    }
    if (ok) {
      set({
        selectedColumn: selectedColumn === oldName ? trimmed : selectedColumn,
        selectedColumns: selectedColumns.map((c) => (c === oldName ? trimmed : c)),
        pinnedColumns: pinnedColumns.map((c) => (c === oldName ? trimmed : c)),
      });
    }
    return ok;
  },

  patchCellInline: async (rowIndex, column, value) => {
    const { pipeline, activeNodeKey } = get();
    if (!pipeline) return false;
    const lastNode = pipeline.nodes[pipeline.nodes.length - 1];
    const isAtTip = !activeNodeKey || activeNodeKey === lastNode?.node_key;
    const newPatch: TableCellPatch = { row_index: rowIndex, column, value };

    if (isAtTip && lastNode?.op_name === "patch_cells") {
      const prev = Array.isArray(lastNode.params?.patches)
        ? (lastNode.params.patches as TableCellPatch[])
        : [];
      const merged = [
        ...prev.filter((p) => !(p.row_index === rowIndex && p.column === column)),
        newPatch,
      ];
      return await get().updateNodeAndExecute(lastNode.node_key, {
        label: merged.length === 1 ? `Edit cell ${column}[${rowIndex + 1}]` : `Edit ${merged.length} cells`,
        params: { patches: merged },
      });
    }
    return await get().appendAndExecuteStep({
      node_key: `patch_cells_${Date.now().toString(36).slice(-4)}`,
      category: "stateless_transform",
      op_name: "patch_cells",
      label: `Edit cell ${column}[${rowIndex + 1}]`,
      params: { patches: [newPatch] },
    });
  },

  dropSelectedRows: async (rowIndices) => {
    const cleanIdx = Array.from(new Set(rowIndices.filter((i) => i >= 0))).sort((a, b) => a - b);
    if (cleanIdx.length === 0) return false;
    const { pipeline, activeNodeKey } = get();
    if (!pipeline) return false;
    const lastNode = pipeline.nodes[pipeline.nodes.length - 1];
    const isAtTip = !activeNodeKey || activeNodeKey === lastNode?.node_key;

    let ok = false;
    if (isAtTip && lastNode?.op_name === "drop_rows") {
      const prevDropped = Array.isArray(lastNode.params?.row_indices)
        ? [...(lastNode.params.row_indices as number[])].sort((a, b) => a - b)
        : [];
      const mapped = cleanIdx.map((visIdx) => {
        let orig = visIdx;
        for (const d of prevDropped) {
          if (d <= orig) orig += 1;
        }
        return orig;
      });
      const merged = Array.from(new Set([...prevDropped, ...mapped])).sort((a, b) => a - b);
      ok = await get().updateNodeAndExecute(lastNode.node_key, {
        label: `Drop ${merged.length} row(s)`,
        params: { row_indices: merged },
      });
    } else {
      ok = await get().appendAndExecuteStep({
        node_key: `drop_rows_${Date.now().toString(36).slice(-4)}`,
        category: "stateless_transform",
        op_name: "drop_rows",
        label: `Drop ${cleanIdx.length} row(s)`,
        params: { row_indices: cleanIdx },
      });
    }
    if (ok) {
      set({ selectedRowIndices: [], activeCell: null });
    }
    return ok;
  },

  reorderColumnsInline: async (order) => {
    if (order.length === 0) return false;
    const { pipeline, activeNodeKey } = get();
    if (!pipeline) return false;
    const lastNode = pipeline.nodes[pipeline.nodes.length - 1];
    const isAtTip = !activeNodeKey || activeNodeKey === lastNode?.node_key;

    if (isAtTip && lastNode?.op_name === "reorder_columns") {
      return await get().updateNodeAndExecute(lastNode.node_key, {
        label: "Reorder columns",
        params: { order },
      });
    }
    return await get().appendAndExecuteStep({
      node_key: `reorder_${Date.now().toString(36).slice(-4)}`,
      category: "stateless_transform",
      op_name: "reorder_columns",
      label: "Reorder columns",
      params: { order },
    });
  },

  forkBranchFromStep: async (nodeKey) => {
    const { pipeline } = get();
    if (!pipeline) return;
    const idx = pipeline.nodes.findIndex((n) => n.node_key === nodeKey);
    if (idx === -1) return;
    const truncated = pipeline.nodes.slice(0, idx + 1);
    await get().replaceAndExecuteNodes(truncated);
  },

  updateNodeAndExecute: async (nodeKey, patch) => {
    const { pipeline } = get();
    if (!pipeline) return false;
    const nextNodes = pipeline.nodes.map((n) =>
      n.node_key === nodeKey
        ? {
            ...n,
            label: patch.label ?? n.label,
            params: patch.params ?? n.params,
            code_spec: patch.code_spec !== undefined ? patch.code_spec : n.code_spec,
          }
        : n
    );
    const ok = await get().replaceAndExecuteNodes(nextNodes);
    if (ok) {
      set({ editingNodeKey: null });
    }
    return ok;
  },

  deleteNodeAndRewire: async (nodeKey) => {
    const { pipeline, activeNodeKey, editingNodeKey } = get();
    if (!pipeline || nodeKey === "src_dataset") return false;
    const target = pipeline.nodes.find((n) => n.node_key === nodeKey);
    if (!target) return false;

    const parentKey = target.inputs[0]?.source_node_key ?? "src_dataset";
    const rewired: PipelineNode[] = pipeline.nodes
      .filter((n) => n.node_key !== nodeKey)
      .map((n, idx) => {
        const referencesDeleted = n.inputs.some((e) => e.source_node_key === nodeKey);
        if (!referencesDeleted) {
          return {
            ...n,
            ui_meta: n.ui_meta ? { ...n.ui_meta, x: 80 + idx * 260 } : undefined,
          };
        }
        const seen = new Set<string>();
        const mappedEdges: NodeInputEdge[] = [];
        for (const e of n.inputs) {
          const src = e.source_node_key === nodeKey ? parentKey : e.source_node_key;
          const sig = `${src}:${e.source_port}:${e.target_port}`;
          if (!seen.has(sig)) {
            seen.add(sig);
            mappedEdges.push({
              source_node_key: src,
              source_port: e.source_node_key === nodeKey ? "out" : e.source_port,
              target_port: e.source_node_key === nodeKey ? "in" : e.target_port,
            });
          }
        }
        return {
          ...n,
          inputs: mappedEdges,
          ui_meta: n.ui_meta ? { ...n.ui_meta, x: 80 + idx * 260 } : undefined,
        };
      });

    if (editingNodeKey === nodeKey) set({ editingNodeKey: null });
    if (activeNodeKey === nodeKey) set({ activeNodeKey: parentKey });
    return await get().replaceAndExecuteNodes(rewired);
  },

  revertSentinelNormalization: async (column, token) => {
    const { pipeline, activeNodeKey, editingNodeKey } = get();
    if (!pipeline) return false;

    const deletedRewireMap = new Map<string, string>();
    const splitChildMap = new Map<string, string>();
    const rebuilt: PipelineNode[] = [];
    let changed = false;

    for (const node of pipeline.nodes) {
      if (node.op_name !== "normalize_sentinels") {
        rebuilt.push(node);
        continue;
      }
      const p = (node.params ?? {}) as Record<string, unknown>;
      const cols = Array.isArray(p.columns)
        ? p.columns.map(String)
        : p.column
          ? [String(p.column)]
          : [];
      if (!cols.includes(column)) {
        rebuilt.push(node);
        continue;
      }

      const toks = Array.isArray(p.tokens) ? p.tokens.map(String) : [];

      if (token === undefined) {
        // Full-column revert
        changed = true;
        const remainingCols = cols.filter((c) => c !== column);
        if (remainingCols.length > 0) {
          const restParams = { ...p };
          delete restParams.column;
          const summary =
            remainingCols.length > 1 ? `${remainingCols.length} cols` : remainingCols[0];
          const castTo = String(p.cast_to ?? "none");
          rebuilt.push({
            ...node,
            label:
              castTo !== "none"
                ? `Normalize sentinels -> ${castTo} (${summary})`
                : `Normalize sentinels (${summary})`,
            params: { ...restParams, columns: remainingCols },
          });
        } else {
          const parentKey = node.inputs[0]?.source_node_key ?? "src_dataset";
          deletedRewireMap.set(node.node_key, parentKey);
        }
        continue;
      }

      // Single-token revert
      if (!toks.includes(token)) {
        rebuilt.push(node);
        continue;
      }
      changed = true;
      const remainingToks = toks.filter((t) => t !== token);
      if (cols.length === 1) {
        if (remainingToks.length > 0) {
          rebuilt.push({
            ...node,
            params: { ...p, columns: cols, tokens: remainingToks },
          });
        } else {
          const parentKey = node.inputs[0]?.source_node_key ?? "src_dataset";
          deletedRewireMap.set(node.node_key, parentKey);
        }
      } else {
        const remainingCols = cols.filter((c) => c !== column);
        const restParams = { ...p };
        delete restParams.column;
        const summary =
          remainingCols.length > 1 ? `${remainingCols.length} cols` : remainingCols[0];
        const castTo = String(p.cast_to ?? "none");
        rebuilt.push({
          ...node,
          label:
            castTo !== "none"
              ? `Normalize sentinels -> ${castTo} (${summary})`
              : `Normalize sentinels (${summary})`,
          params: { ...restParams, columns: remainingCols },
        });
        if (remainingToks.length > 0) {
          const splitKey = `${node.node_key}_${column.replace(/[^a-zA-Z0-9_]/g, "_").slice(0, 12)}_${Date.now().toString(36).slice(-3)}`;
          splitChildMap.set(node.node_key, splitKey);
          rebuilt.push({
            ...node,
            node_key: splitKey,
            label:
              castTo !== "none"
                ? `Normalize sentinels -> ${castTo} (${column})`
                : `Normalize sentinels (${column})`,
            inputs: [{ source_node_key: node.node_key, source_port: "out", target_port: "in" }],
            params: { ...restParams, columns: [column], tokens: remainingToks },
          });
        }
      }
    }

    if (!changed) return false;

    const resolveParent = (srcKey: string): string => {
      let curr = srcKey;
      const seen = new Set<string>();
      while (deletedRewireMap.has(curr) && !seen.has(curr)) {
        seen.add(curr);
        curr = deletedRewireMap.get(curr)!;
      }
      if (splitChildMap.has(curr)) {
        curr = splitChildMap.get(curr)!;
      }
      return curr;
    };

    const rewired: PipelineNode[] = rebuilt.map((n, idx) => {
      if (splitChildMap.has(n.inputs[0]?.source_node_key ?? "") && Array.from(splitChildMap.values()).includes(n.node_key)) {
        // Keep the split child directly connected to its primary node
        return {
          ...n,
          ui_meta: n.ui_meta ? { ...n.ui_meta, x: 80 + idx * 260 } : undefined,
        };
      }
      const seen = new Set<string>();
      const mappedInputs: NodeInputEdge[] = [];
      for (const e of n.inputs) {
        const nextSrc = resolveParent(e.source_node_key);
        const wasDeleted = deletedRewireMap.has(e.source_node_key);
        const sig = `${nextSrc}:${wasDeleted ? "out" : e.source_port}:${wasDeleted ? "in" : e.target_port}`;
        if (!seen.has(sig)) {
          seen.add(sig);
          mappedInputs.push({
            source_node_key: nextSrc,
            source_port: wasDeleted ? "out" : e.source_port,
            target_port: wasDeleted ? "in" : e.target_port,
          });
        }
      }
      return {
        ...n,
        inputs: mappedInputs,
        ui_meta: n.ui_meta ? { ...n.ui_meta, x: 80 + idx * 260 } : undefined,
      };
    });

    if (editingNodeKey && deletedRewireMap.has(editingNodeKey)) {
      set({ editingNodeKey: null });
    }
    if (activeNodeKey && deletedRewireMap.has(activeNodeKey)) {
      set({ activeNodeKey: resolveParent(activeNodeKey) });
    }
    return await get().replaceAndExecuteNodes(rewired);
  },

  applySuggestedFix: async (issue) => {
    const { pipeline, rawHealthReport, healthReport } = get();
    if (!pipeline || !issue.node_key || !issue.suggested_fix) return false;
    const nodes = [...pipeline.nodes];
    const targetIdx = nodes.findIndex((n) => n.node_key === issue.node_key);
    if (targetIdx === -1) return false;
    const targetNode = nodes[targetIdx];

    if (issue.suggested_fix === "insert_split_before") {
      const parentKey = targetNode.inputs[0]?.source_node_key ?? "src_dataset";
      const cols = (healthReport ?? rawHealthReport)?.columns ?? [];
      const targetCol =
        cols.find((c) => c.semantic_role === "target")?.name ??
        cols.find((c) => c.logical_type === "categorical")?.name;
      const splitNode: PipelineNode = {
        node_key: `split_${Date.now().toString(36).slice(-4)}`,
        schema_version: 1,
        category: "split",
        op_name: "split_dataset",
        label: targetCol ? "Split 80/10/10 (stratified)" : "Split 80/10/10 (random)",
        inputs: [{ source_node_key: parentKey, source_port: "out", target_port: "in" }],
        params: {
          strategy: targetCol ? "stratified" : "random",
          target_column: targetCol,
          ratios: { train: 0.8, val: 0.1, test: 0.1 },
          random_seed: 42,
        },
      };
      const updatedTarget: PipelineNode = {
        ...targetNode,
        inputs: [{ source_node_key: splitNode.node_key, source_port: "out", target_port: "in" }],
      };
      const nextNodes = [
        ...nodes.slice(0, targetIdx),
        splitNode,
        updatedTarget,
        ...nodes.slice(targetIdx + 1),
      ].map((n, idx) => ({
        ...n,
        ui_meta: { x: 80 + idx * 260, y: n.ui_meta?.y ?? 140 },
      }));
      return await get().replaceAndExecuteNodes(nextNodes);
    }

    if (issue.suggested_fix === "swap_with_previous") {
      const prevKey = targetNode.inputs[0]?.source_node_key;
      if (!prevKey || prevKey === "src_dataset") return false;
      const prevIdx = nodes.findIndex((n) => n.node_key === prevKey);
      if (prevIdx === -1) return false;
      const prevNode = nodes[prevIdx];
      const grandParentKey = prevNode.inputs[0]?.source_node_key ?? "src_dataset";

      const swappedTarget: PipelineNode = {
        ...targetNode,
        inputs: [{ source_node_key: grandParentKey, source_port: "out", target_port: "in" }],
      };
      const swappedPrev: PipelineNode = {
        ...prevNode,
        inputs: [{ source_node_key: targetNode.node_key, source_port: "out", target_port: "in" }],
      };
      const nextNodes = nodes
        .map((n, idx) => {
          if (idx === prevIdx) return swappedTarget;
          if (idx === targetIdx) return swappedPrev;
          if (n.inputs.some((e) => e.source_node_key === targetNode.node_key)) {
            return {
              ...n,
              inputs: n.inputs.map((e) =>
                e.source_node_key === targetNode.node_key
                  ? { source_node_key: prevNode.node_key, source_port: "out" as const, target_port: "in" as const }
                  : e
              ),
            };
          }
          return n;
        })
        .map((n, idx) => ({
          ...n,
          ui_meta: { x: 80 + idx * 260, y: n.ui_meta?.y ?? 140 },
        }));
      return await get().replaceAndExecuteNodes(nextNodes);
    }

    return false;
  },

  updateColumnSchema: async (overrides) => {
    const { activeDatasetId, pipeline } = get();
    if (!activeDatasetId || overrides.length === 0) return;
    try {
      const updated = await patchDatasetSchema(activeDatasetId, overrides);
      let nextPipeline = pipeline;
      if (pipeline) {
        nextPipeline = await savePipelineGraph(pipeline.pipeline_id, {
          dataset_id: activeDatasetId,
          name: pipeline.name,
          nodes: pipeline.nodes,
          compute_mode: get().computeMode,
        });
      }
      set({
        rawHealthReport: updated,
        healthReport: updated,
        pipeline: nextPipeline,
      });
    } catch (err) {
      set({
        errorMessage:
          err instanceof Error ? err.message : "Failed to update column schema.",
      });
    }
  },
}));
