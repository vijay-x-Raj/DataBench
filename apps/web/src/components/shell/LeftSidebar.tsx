"use client";

import React, { useMemo, useState } from "react";
import { AlertTriangle, GitBranch, Layers, Search } from "lucide-react";
import type { ColumnProfile, LogicalType } from "@workbench/ts-contracts";
import { useWorkbenchStore } from "@/stores/workbenchStore";

const TYPE_GROUPS: { id: LogicalType; label: string }[] = [
  { id: "numeric", label: "Numeric" },
  { id: "categorical", label: "Categorical" },
  { id: "datetime", label: "Datetime" },
  { id: "text", label: "Text" },
  { id: "geo", label: "Geo" },
];

const SHORT_TYPE: Record<string, string> = {
  bigint: "i64",
  integer: "i32",
  double: "f64",
  float: "f32",
  varchar: "str",
  boolean: "bool",
  timestamp: "ts",
  date: "date",
};

export function LeftSidebar() {
  const {
    healthReport,
    pipeline,
    activeNodeKey,
    selectedColumn,
    setSelectedColumn,
    inspectPipelineStep,
    forkBranchFromStep,
  } = useWorkbenchStore();

  const [query, setQuery] = useState("");
  const [typeFilter, setTypeFilter] = useState<LogicalType | "all">("all");

  const alertCols = useMemo(() => {
    const set = new Set<string>();
    if (!healthReport) return set;
    for (const a of healthReport.alerts) {
      if (a.column) set.add(a.column);
    }
    return set;
  }, [healthReport]);

  const groupedColumns = useMemo(() => {
    if (!healthReport) return [];
    const q = query.trim().toLowerCase();
    const filtered = healthReport.columns.filter((c) => {
      if (typeFilter !== "all" && c.logical_type !== typeFilter) return false;
      if (q && !c.name.toLowerCase().includes(q)) return false;
      return true;
    });

    const byGroup = new Map<LogicalType, ColumnProfile[]>();
    for (const col of filtered) {
      const list = byGroup.get(col.logical_type) ?? [];
      list.push(col);
      byGroup.set(col.logical_type, list);
    }

    return TYPE_GROUPS.map((g) => ({
      ...g,
      items: byGroup.get(g.id) ?? [],
    })).filter((g) => g.items.length > 0);
  }, [healthReport, query, typeFilter]);

  const steps = pipeline?.nodes ?? [];
  const lastStepKey = steps[steps.length - 1]?.node_key ?? null;
  const isHistoricalStep =
    activeNodeKey !== null && lastStepKey !== null && activeNodeKey !== lastStepKey;

  return (
    <aside className="w-[248px] shrink-0 bg-[#EBE8DE] border-r border-[#C8C3B4] flex flex-col min-h-0 select-none">
      {/* Upper: Schema Explorer */}
      <div className="flex-1 flex flex-col min-h-0 border-b border-[#C8C3B4]">
        <div className="px-3 py-2 border-b border-[#D6D2C4] flex items-center justify-between">
          <h2 className="text-[11px] font-semibold uppercase tracking-[0.07em] text-[#22211E]">
            Schema
          </h2>
          <span className="text-[11px] font-mono-tabular text-[#5C5952]">
            {healthReport ? `${healthReport.column_count} cols` : "0 cols"}
          </span>
        </div>

        <div className="p-2.5 border-b border-[#D6D2C4] space-y-2">
          <div className="relative">
            <Search className="w-3.5 h-3.5 text-[#5C5952] absolute left-2.5 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Filter columns..."
              aria-label="Filter columns"
              className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] pl-7 pr-2 py-1 text-[11px] text-[#22211E] placeholder:text-[#69655C]"
            />
          </div>

          <div className="flex flex-wrap gap-1">
            {(
              [
                ["all", "ALL"],
                ["numeric", "NUM"],
                ["categorical", "CAT"],
                ["datetime", "DT"],
                ["text", "TXT"],
              ] as const
            ).map(([val, lbl]) => (
              <button
                key={val}
                type="button"
                onClick={() => setTypeFilter(val)}
                className={`px-1.5 py-0.5 rounded-[4px] text-[10px] font-mono-tabular font-semibold border cursor-pointer transition-colors ${
                  typeFilter === val
                    ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                    : "bg-[#FBFAF6] text-[#5C5952] border-[#C8C3B4] hover:border-[#22211E]"
                }`}
              >
                {lbl}
              </button>
            ))}
          </div>
        </div>

        <div className="flex-1 overflow-y-auto px-2 py-2">
          {!healthReport ? (
            <p className="text-[11px] text-[#5C5952] px-1.5 py-2">
              Upload a CSV or generate a 1M-row demo dataset to inspect its schema.
            </p>
          ) : groupedColumns.length === 0 ? (
            <p className="text-[11px] text-[#5C5952] px-1.5 py-2">
              No columns match &ldquo;{query}&rdquo;.
            </p>
          ) : (
            groupedColumns.map((group) => (
              <div key={group.id} className="mb-2.5">
                <div className="px-2 py-1 text-[10px] font-semibold uppercase tracking-[0.07em] text-[#6B675E] flex justify-between">
                  <span>{group.label}</span>
                  <span className="font-mono-tabular">{group.items.length}</span>
                </div>
                <div className="space-y-0.5">
                  {group.items.map((col) => {
                    const isSel = selectedColumn === col.name;
                    const hasAlert = alertCols.has(col.name);
                    const physShort =
                      SHORT_TYPE[col.physical_type.split("(")[0]] ??
                      col.physical_type.slice(0, 6);
                    return (
                      <button
                        key={col.name}
                        type="button"
                        onClick={() => setSelectedColumn(col.name)}
                        className={`w-full text-left px-2 py-1 rounded-[4px] text-[11px] flex items-center justify-between gap-1.5 border cursor-pointer transition-colors ${
                          isSel
                            ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                            : "bg-transparent text-[#22211E] border-transparent hover:bg-[#FBFAF6] hover:border-[#C8C3B4]"
                        }`}
                      >
                        <span className="truncate flex items-center gap-1.5 min-w-0">
                          {hasAlert && (
                            <AlertTriangle
                              className={`w-3 h-3 shrink-0 ${
                                isSel ? "text-[#FCA5A5]" : "text-[#D63D22]"
                              }`}
                            />
                          )}
                          <span className="truncate">{col.name}</span>
                        </span>
                        <span className="flex items-center gap-1 shrink-0">
                          {col.semantic_role && col.semantic_role !== "feature" && (
                            <span
                              className={`text-[9px] font-mono-tabular font-semibold px-1 rounded-[2px] uppercase ${
                                isSel
                                  ? "bg-[#35332D] text-[#FBFAF6]"
                                  : col.semantic_role === "target"
                                    ? "bg-[#FDECE9] text-[#B91C1C]"
                                    : "bg-[#DFDCD0] text-[#5C5952]"
                              }`}
                            >
                              {col.semantic_role === "target"
                                ? "TGT"
                                : col.semantic_role === "id"
                                  ? "ID"
                                  : "IGN"}
                            </span>
                          )}
                          <span
                            className={`text-[10px] font-mono-tabular ${
                              isSel ? "text-[#D6D2C4]" : "text-[#6B675E]"
                            }`}
                          >
                            {physShort}
                          </span>
                        </span>
                      </button>
                    );
                  })}
                </div>
              </div>
            ))
          )}
        </div>
      </div>

      {/* Lower: Applied Steps Time-Travel Timeline */}
      <div className="h-[192px] xl:h-[244px] shrink-0 flex flex-col">
        <div className="px-3 py-2 border-b border-[#D6D2C4] flex items-center justify-between">
          <h2 className="text-[11px] font-semibold uppercase tracking-[0.07em] text-[#22211E] flex items-center gap-1.5">
            <Layers className="w-3.5 h-3.5" />
            <span>Applied Steps</span>
          </h2>
          <span className="text-[10px] font-mono-tabular text-[#5C5952]">
            {steps.length} steps
          </span>
        </div>

        <div className="flex-1 overflow-y-auto p-2.5 space-y-1.5">
          {steps.length > 0 ? (
            <>
              {steps.map((step, idx) => {
                const status = pipeline?.nodes_status.find(
                  (s) => s.node_key === step.node_key
                );
                const isSelected = activeNodeKey === step.node_key;
                const hashPrefix = status?.cache_key.slice(0, 6) ?? "------";
                const totalOut = status?.row_counts
                  ? Object.values(status.row_counts).reduce((a, b) => a + (b ?? 0), 0)
                  : null;

                return (
                  <button
                    key={step.node_key}
                    type="button"
                    onClick={() => inspectPipelineStep(step.node_key)}
                    className={`w-full text-left p-2 rounded-[5px] border cursor-pointer transition-colors ${
                      isSelected
                        ? "bg-[#FBFAF6] border-[#22211E]"
                        : "bg-[#F5F3EC] border-[#C8C3B4] hover:border-[#22211E]"
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-[11px] font-semibold text-[#22211E] truncate">
                        {idx + 1}. {step.label}
                      </span>
                      <span
                        className={`text-[10px] font-mono-tabular px-1.5 py-0.5 rounded-[3px] border shrink-0 ${
                          status?.cache_hit
                            ? "bg-[#DCFCE7] text-[#15803D] border-[#86EFAC]"
                            : "bg-[#EBF3FE] text-[#1652B8] border-[#BFDBFE]"
                        }`}
                      >
                        {hashPrefix}
                      </span>
                    </div>
                    <div className="mt-1 flex items-center justify-between text-[10px] font-mono-tabular text-[#5C5952]">
                      <span>{step.op_name}</span>
                      {totalOut !== null && (
                        <span>{totalOut.toLocaleString()} rows</span>
                      )}
                    </div>
                  </button>
                );
              })}

              {isHistoricalStep && activeNodeKey && (
                <button
                  type="button"
                  onClick={() => forkBranchFromStep(activeNodeKey)}
                  className="w-full mt-1 inline-flex items-center justify-center gap-1.5 rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] text-[#FBFAF6] px-2.5 py-1.5 text-[10px] font-semibold uppercase tracking-[0.05em] cursor-pointer"
                >
                  <GitBranch className="w-3 h-3 text-[#D63D22]" />
                  <span>Fork branch from here</span>
                </button>
              )}
            </>
          ) : (
            <div className="p-2.5 rounded-[5px] border border-dashed border-[#C8C3B4] text-[11px] text-[#5C5952]">
              Steps will record here as transforms execute.
            </div>
          )}
        </div>
      </div>
    </aside>
  );
}
