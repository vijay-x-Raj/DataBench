"use client";

import React, { useMemo } from "react";
import {
  Background,
  Controls,
  Handle,
  MiniMap,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { AlertTriangle, CheckCircle2, Pencil, Play, Trash2, Wrench } from "lucide-react";
import type { NodeCacheStatus, PipelineNode } from "@workbench/ts-contracts";
import { useWorkbenchStore } from "@/stores/workbenchStore";

interface DagNodeData extends Record<string, unknown> {
  pNode: PipelineNode;
  status?: NodeCacheStatus;
  isSelected: boolean;
  onInspect: (key: string) => void;
  onEdit: (key: string) => void;
  onDelete: (key: string) => void;
}

function DagOperatorNode({ data }: NodeProps<Node<DagNodeData>>) {
  const { pNode, status, isSelected, onInspect, onEdit, onDelete } = data;
  const isSplit = pNode.category === "split";
  const isSource = pNode.category === "source";

  return (
    <div
      onClick={() => onInspect(pNode.node_key)}
      onDoubleClick={(e) => {
        if (!isSource) {
          e.stopPropagation();
          onEdit(pNode.node_key);
        }
      }}
      className={`w-[228px] rounded-[5px] border bg-[#FBFAF6] p-2.5 text-[11px] cursor-pointer transition-colors ${
        isSelected ? "border-[#D63D22]" : "border-[#22211E]"
      }`}
    >
      {!isSource && (
        <Handle
          type="target"
          position={Position.Left}
          className="!w-2.5 !h-2.5 !bg-[#22211E] !border-[#FBFAF6]"
        />
      )}

      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="font-semibold text-[#22211E] truncate">
            {pNode.label}
          </div>
          <div className="text-[10px] font-mono-tabular text-[#5C5952]">
            {pNode.category} · {pNode.op_name}
          </div>
        </div>

        {!isSource && (
          <div className="flex items-center gap-0.5 shrink-0">
            <button
              type="button"
              title="Edit step in Transform Studio"
              onClick={(e) => {
                e.stopPropagation();
                onEdit(pNode.node_key);
              }}
              className="p-1 rounded-[3px] text-[#5C5952] hover:text-[#1F6FEB] hover:bg-[#EBF3FE] cursor-pointer"
            >
              <Pencil className="w-3 h-3" />
            </button>
            <button
              type="button"
              title="Remove step and rewire"
              onClick={(e) => {
                e.stopPropagation();
                onDelete(pNode.node_key);
              }}
              className="p-1 rounded-[3px] text-[#5C5952] hover:text-[#D63D22] hover:bg-[#FDECE9] cursor-pointer"
            >
              <Trash2 className="w-3 h-3" />
            </button>
          </div>
        )}
      </div>

      <div className="mt-2 pt-1.5 border-t border-[#E2DFD5] flex items-center justify-between text-[10px] font-mono-tabular">
        <span
          className={`px-1.5 py-0.5 rounded-[3px] border ${
            status?.cache_hit
              ? "bg-[#DCFCE7] text-[#15803D] border-[#86EFAC]"
              : "bg-[#EBE8DE] text-[#5C5952] border-[#C8C3B4]"
          }`}
        >
          {status?.cache_hit ? `HIT ${status.cache_key.slice(0, 6)}` : "PENDING"}
        </span>
        {status?.row_counts && (
          <span className="text-[#5C5952]">
            {Object.entries(status.row_counts)
              .map(([b, c]) => `${b}:${((c ?? 0) >= 1000 ? `${((c ?? 0) / 1000).toFixed(1)}k` : c)}`)
              .join(" ")}
          </span>
        )}
      </div>

      {isSplit ? (
        <>
          <Handle
            id="train"
            type="source"
            position={Position.Right}
            style={{ top: "28%" }}
            className="!w-2.5 !h-2.5 !bg-[#15803D]"
          />
          <Handle
            id="val"
            type="source"
            position={Position.Right}
            style={{ top: "55%" }}
            className="!w-2.5 !h-2.5 !bg-[#1F6FEB]"
          />
          <Handle
            id="test"
            type="source"
            position={Position.Right}
            style={{ top: "82%" }}
            className="!w-2.5 !h-2.5 !bg-[#D63D22]"
          />
        </>
      ) : (
        <Handle
          id="out"
          type="source"
          position={Position.Right}
          className="!w-2.5 !h-2.5 !bg-[#22211E] !border-[#FBFAF6]"
        />
      )}
    </div>
  );
}

const NODE_TYPES = { operator: DagOperatorNode };

export function PipelineCanvas() {
  const {
    pipeline,
    activeNodeKey,
    isExecutingPipeline,
    inspectPipelineStep,
    replaceAndExecuteNodes,
    deleteNodeAndRewire,
    applySuggestedFix,
    setEditingNodeKey,
    setActiveMode,
  } = useWorkbenchStore();

  const handleDeleteNode = async (nodeKey: string) => {
    await deleteNodeAndRewire(nodeKey);
  };

  const handleEditNode = (nodeKey: string) => {
    setEditingNodeKey(nodeKey);
    setActiveMode("transform");
  };

  const { rfNodes, rfEdges } = useMemo(() => {
    if (!pipeline) return { rfNodes: [], rfEdges: [] };
    const nodes: Node<DagNodeData>[] = pipeline.nodes.map((n, idx) => ({
      id: n.node_key,
      type: "operator",
      position: {
        x: n.ui_meta?.x ?? 60 + idx * 270,
        y: n.ui_meta?.y ?? 140,
      },
      data: {
        pNode: n,
        status: pipeline.nodes_status.find((s) => s.node_key === n.node_key),
        isSelected: activeNodeKey === n.node_key,
        onInspect: (k) => {
          void inspectPipelineStep(k);
        },
        onEdit: (k) => {
          handleEditNode(k);
        },
        onDelete: (k) => {
          void handleDeleteNode(k);
        },
      },
    }));

    const edges: Edge[] = [];
    for (const n of pipeline.nodes) {
      n.inputs.forEach((inp, idx) => {
        const isFitRef = inp.target_port === "fit_ref";
        edges.push({
          id: `${inp.source_node_key}-${inp.source_port}->${n.node_key}-${inp.target_port}-${idx}`,
          source: inp.source_node_key,
          sourceHandle: inp.source_port === "out" ? undefined : inp.source_port,
          target: n.node_key,
          label: isFitRef ? "fit_ref (train)" : inp.source_port !== "out" ? inp.source_port : undefined,
          animated: isExecutingPipeline,
          style: {
            stroke: isFitRef
              ? "#15803D"
              : inp.source_port === "test"
                ? "#D63D22"
                : "#22211E",
            strokeDasharray: isFitRef ? "5 4" : undefined,
            strokeWidth: 1.5,
          },
        });
      });
    }
    return { rfNodes: nodes, rfEdges: edges };
  }, [pipeline, activeNodeKey, isExecutingPipeline]);

  if (!pipeline) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview to view its Pipeline DAG.
      </div>
    );
  }

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC]">
      {/* Top DAG Toolbar */}
      <div className="px-3.5 py-2 bg-[#EBE8DE] border-b border-[#C8C3B4] flex flex-wrap items-center justify-between gap-2 shrink-0">
        <div className="flex flex-wrap items-center gap-2 min-w-0">
          <h1 className="text-[12px] font-semibold uppercase tracking-[0.06em] text-[#22211E]">
            Pipeline DAG · Rev {pipeline.revision}
          </h1>
          {(!pipeline.is_valid || pipeline.leakage_status === "error_leakage") ? (
            <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[4px] bg-[#FDECE9] border border-[#F2B5A7] text-[#D63D22] text-[10px] font-mono-tabular font-semibold">
              <AlertTriangle className="w-3 h-3" />
              <span>{pipeline.validation_errors[0]?.code ?? "Leakage / DAG Error"}</span>
            </span>
          ) : pipeline.leakage_status === "warning_pre_split" ? (
            <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[4px] bg-[#FEF3C7] border border-[#F59E0B] text-[#92400E] text-[10px] font-mono-tabular font-semibold">
              <AlertTriangle className="w-3 h-3" />
              <span>Data Leakage Risk (Pre-Split)</span>
            </span>
          ) : pipeline.leakage_status === "safe" ? (
            <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[4px] bg-[#DCFCE7] border border-[#86EFAC] text-[#15803D] text-[10px] font-mono-tabular font-semibold">
              <CheckCircle2 className="w-3 h-3" />
              <span>Leakage-Safe DAG</span>
            </span>
          ) : (
            <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[4px] bg-[#FBFAF6] border border-[#C8C3B4] text-[#5C5952] text-[10px] font-mono-tabular font-semibold">
              <CheckCircle2 className="w-3 h-3" />
              <span>Stateless Pipeline</span>
            </span>
          )}
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => setActiveMode("transform")}
            className="rounded-[4px] bg-[#FBFAF6] border border-[#C8C3B4] hover:border-[#22211E] px-2.5 py-1 text-[11px] font-medium cursor-pointer"
          >
            + Add Step in Transform
          </button>
          <button
            type="button"
            disabled={isExecutingPipeline}
            onClick={() => replaceAndExecuteNodes(pipeline.nodes)}
            className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#D63D22] hover:bg-[#B8321A] disabled:opacity-50 text-[#FBFAF6] px-3 py-1 text-[11px] font-semibold cursor-pointer"
          >
            <Play className="w-3 h-3" />
            <span>{isExecutingPipeline ? "Running..." : "Execute DAG"}</span>
          </button>
        </div>
      </div>

      {pipeline.validation_errors.length > 0 && (
        <div
          className={`px-3.5 py-1.5 border-b text-[11px] flex items-center justify-between gap-2 shrink-0 ${
            !pipeline.is_valid
              ? "bg-[#FDECE9] border-[#F2B5A7] text-[#991B1B]"
              : "bg-[#FEF3C7] border-[#FCD34D] text-[#92400E]"
          }`}
        >
          <div className="flex items-center gap-2 min-w-0">
            <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
            <span className="truncate">{pipeline.validation_errors[0].message}</span>
          </div>
          {pipeline.validation_errors[0].suggested_fix && (
            <button
              type="button"
              disabled={isExecutingPipeline}
              onClick={() => void applySuggestedFix(pipeline.validation_errors[0])}
              className="shrink-0 inline-flex items-center gap-1 rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] text-[#FBFAF6] px-2.5 py-0.5 text-[10px] font-semibold cursor-pointer"
            >
              <Wrench className="w-3 h-3" />
              <span>
                {pipeline.validation_errors[0].suggested_fix === "insert_split_before"
                  ? "Auto-Fix: Insert Split"
                  : "Auto-Fix: Swap Steps"}
              </span>
            </button>
          )}
        </div>
      )}

      <div className="flex-1 min-h-0">
        <ReactFlow
          nodes={rfNodes}
          edges={rfEdges}
          nodeTypes={NODE_TYPES}
          fitView
          proOptions={{ hideAttribution: true }}
        >
          <Background color="#D2CEC0" gap={18} size={1} />
          <Controls />
          <MiniMap
            className="hidden sm:block"
            nodeColor="#22211E"
            maskColor="rgba(245, 243, 236, 0.72)"
            style={{ background: "#EBE8DE", border: "1px solid #C8C3B4" }}
          />
        </ReactFlow>
      </div>
    </div>
  );
}
