import { create } from "zustand";
import type {
  ComputeMode,
  DatasetHealthReport,
  DatasetSummary,
  PipelineGraph,
  PipelineNode,
  SplitBranch,
  WorkbenchMode,
} from "@workbench/ts-contracts";
import {
  executePipelineGraph,
  fetchDatasetHealth,
  fetchNodeHealth,
  generateDemoDataset,
  getOrInitPipeline,
  listDatasets,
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
  activeBranch: SplitBranch;
  activeMode: WorkbenchMode;
  computeMode: ComputeMode;
  selectedColumn: string | null;
  sortBy: string | null;
  sortDir: "asc" | "desc";
  lastQueryMs: number | null;
  isUploading: boolean;
  isExecutingPipeline: boolean;
  uploadPct: number;
  uploadStage: string | null;
  errorMessage: string | null;

  setActiveMode: (mode: WorkbenchMode) => void;
  setComputeMode: (mode: ComputeMode) => void;
  setSelectedColumn: (col: string | null) => void;
  setActiveBranch: (branch: SplitBranch) => void;
  setSort: (col: string | null) => void;
  setLastQueryMs: (ms: number | null) => void;
  clearError: () => void;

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
  replaceAndExecuteNodes: (nodes: PipelineNode[]) => Promise<boolean>;
  forkBranchFromStep: (nodeKey: string) => Promise<void>;
}

export const useWorkbenchStore = create<WorkbenchState>((set, get) => ({
  datasets: [],
  activeDatasetId: null,
  healthReport: null,
  rawHealthReport: null,
  pipeline: null,
  activeNodeKey: null,
  activeBranch: "out",
  activeMode: "overview",
  computeMode: "sample_50k",
  selectedColumn: null,
  sortBy: null,
  sortDir: "asc",
  lastQueryMs: null,
  isUploading: false,
  isExecutingPipeline: false,
  uploadPct: 0,
  uploadStage: null,
  errorMessage: null,

  setActiveMode: (activeMode) => set({ activeMode }),
  setComputeMode: (computeMode) => {
    set({ computeMode });
    const { pipeline, activeNodeKey, inspectPipelineStep } = get();
    if (pipeline && activeNodeKey && activeNodeKey !== "src_dataset") {
      void inspectPipelineStep(activeNodeKey);
    }
  },
  setSelectedColumn: (selectedColumn) => set({ selectedColumn }),
  setActiveBranch: (activeBranch) => set({ activeBranch }),
  setSort: (col) => {
    const { sortBy, sortDir } = get();
    if (!col) {
      set({ sortBy: null, sortDir: "asc" });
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
        const refreshed = await getOrInitPipeline(pipeline.dataset_id);
        const status = res.nodes_status.find((s) => s.node_key === nodeKey);
        const branch = status?.branch_outputs.includes("train")
          ? "train"
          : (status?.branch_outputs[0] ?? "out");
        set({
          pipeline: refreshed,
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
    const { pipeline, activeDatasetId, activeNodeKey, computeMode } = get();
    if (!pipeline || !activeDatasetId) return false;

    const parentKey =
      activeNodeKey ??
      pipeline.nodes[pipeline.nodes.length - 1]?.node_key ??
      "src_dataset";
    const parentStatus = pipeline.nodes_status.find((s) => s.node_key === parentKey);
    const parentIsSplit =
      pipeline.nodes.find((n) => n.node_key === parentKey)?.category === "split" ||
      (parentStatus?.branch_outputs.includes("train") ?? false);

    // Determine leakage-safe edges automatically when appending to a post-split step
    let inputs = partialNode.inputs;
    if (!inputs) {
      const splitNode = pipeline.nodes.find((n) => n.category === "split");
      if (partialNode.category === "stateful_fit_transform" && splitNode) {
        if (parentKey === splitNode.node_key) {
          inputs = [
            { source_node_key: splitNode.node_key, source_port: "train", target_port: "fit_ref" },
            { source_node_key: splitNode.node_key, source_port: "train", target_port: "transform_target" },
            { source_node_key: splitNode.node_key, source_port: "val", target_port: "transform_target" },
            { source_node_key: splitNode.node_key, source_port: "test", target_port: "transform_target" },
          ];
        } else {
          const srcPort = parentIsSplit ? "train" : "out";
          inputs = [
            { source_node_key: parentKey, source_port: srcPort, target_port: "fit_ref" },
            { source_node_key: parentKey, source_port: srcPort, target_port: "transform_target" },
          ];
        }
      } else {
        inputs = [
          {
            source_node_key: parentKey,
            source_port: parentIsSplit ? "train" : "out",
            target_port: "in",
          },
        ];
      }
    }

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

  replaceAndExecuteNodes: async (nextNodes) => {
    const { pipeline, activeDatasetId, computeMode, rawHealthReport } = get();
    if (!pipeline || !activeDatasetId) return false;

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
      const refreshed = await savePipelineGraph(pipeline.pipeline_id, {
        dataset_id: activeDatasetId,
        name: pipeline.name,
        nodes: nextNodes,
        compute_mode: computeMode,
      });
      const lastStatus = execRes.nodes_status[execRes.nodes_status.length - 1];
      const branch = lastStatus?.branch_outputs.includes("train")
        ? "train"
        : (lastStatus?.branch_outputs[0] ?? "out");

      set({
        pipeline: refreshed,
        activeNodeKey: execRes.active_node_key,
        activeBranch: branch,
        healthReport: execRes.health_report ?? rawHealthReport,
        lastQueryMs: execRes.total_ms,
        sortBy: null,
        isExecutingPipeline: false,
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

  forkBranchFromStep: async (nodeKey) => {
    const { pipeline } = get();
    if (!pipeline) return;
    const idx = pipeline.nodes.findIndex((n) => n.node_key === nodeKey);
    if (idx === -1) return;
    const truncated = pipeline.nodes.slice(0, idx + 1);
    await get().replaceAndExecuteNodes(truncated);
  },
}));
