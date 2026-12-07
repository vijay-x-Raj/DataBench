"use client";

import React, { useEffect, useMemo, useRef, useState } from "react";
import { Command, Database, Layers, Search, Sliders, Sparkles, Terminal, Undo2, Redo2 } from "lucide-react";
import type { WorkbenchMode } from "@workbench/ts-contracts";
import { useWorkbenchStore } from "@/stores/workbenchStore";

interface PaletteItem {
  id: string;
  group: "Studios" | "Actions" | "Columns" | "Transforms";
  label: string;
  hint?: string;
  run: () => void;
}

const STUDIO_ITEMS: { id: WorkbenchMode; label: string; hint: string }[] = [
  { id: "overview", label: "Go to Overview Grid", hint: "Spreadsheet & profiles" },
  { id: "visualise", label: "Go to Visualise Studio", hint: "Charts & cross-filter" },
  { id: "transform", label: "Go to Transform Studio", hint: "Lazy operators & code" },
  { id: "stats", label: "Go to Stats Lab", hint: "Tests, VIF, PCA" },
  { id: "pipeline", label: "Go to Pipeline DAG", hint: "Graph & cache status" },
  { id: "export", label: "Go to Export Studio", hint: "Polars, DuckDB SQL, sklearn" },
];

const TRANSFORM_OPS: { op: string; label: string; hint: string }[] = [
  { op: "normalize_sentinels", label: "Transform: Normalize Sentinels", hint: "Convert placeholders & cast" },
  { op: "fill_missing", label: "Transform: Impute Missing Values", hint: "Median, mean, mode, constant" },
  { op: "scale_numeric", label: "Transform: Scale Numeric", hint: "Robust, standard, minmax" },
  { op: "clip_outliers", label: "Transform: Clip Outliers", hint: "IQR or Z-score" },
  { op: "encode_categorical", label: "Transform: Encode Categorical", hint: "One-hot, label, frequency" },
  { op: "filter_rows", label: "Transform: Filter Rows", hint: "Stateless predicate" },
  { op: "log_transform", label: "Transform: Log1p / Sqrt", hint: "Variance stabilizing" },
  { op: "clean_text", label: "Transform: Clean Text", hint: "Strip & case normalize" },
  { op: "drop_columns", label: "Transform: Drop Columns", hint: "Remove selected columns" },
];

export function CommandPalette({
  open,
  onClose,
}: {
  open: boolean;
  onClose: () => void;
}) {
  const {
    healthReport,
    computeMode,
    selectedColumns,
    selectedColumn,
    undoStack,
    redoStack,
    setActiveMode,
    setComputeMode,
    setSelectedColumn,
    openTransformWithPreset,
    undoPipeline,
    redoPipeline,
  } = useWorkbenchStore();

  const [query, setQuery] = useState("");
  const [cursor, setCursor] = useState(0);
  const inputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    if (open) {
      setQuery("");
      setCursor(0);
      window.setTimeout(() => inputRef.current?.focus(), 10);
    }
  }, [open]);

  const items = useMemo<PaletteItem[]>(() => {
    const out: PaletteItem[] = [];
    for (const s of STUDIO_ITEMS) {
      out.push({
        id: `studio_${s.id}`,
        group: "Studios",
        label: s.label,
        hint: s.hint,
        run: () => setActiveMode(s.id),
      });
    }
    out.push({
      id: "toggle_compute",
      group: "Actions",
      label:
        computeMode === "sample_50k"
          ? "Switch to Full Dataset Mode"
          : "Switch to 50k Sample Mode",
      hint: `Currently ${computeMode === "sample_50k" ? "50k sample" : "full"}`,
      run: () => setComputeMode(computeMode === "sample_50k" ? "full_async" : "sample_50k"),
    });
    if (undoStack.length > 0) {
      out.push({
        id: "action_undo",
        group: "Actions",
        label: "Undo Last Pipeline Step",
        hint: "Ctrl+Z",
        run: () => void undoPipeline(),
      });
    }
    if (redoStack.length > 0) {
      out.push({
        id: "action_redo",
        group: "Actions",
        label: "Redo Pipeline Step",
        hint: "Ctrl+Shift+Z",
        run: () => void redoPipeline(),
      });
    }

    const activeCols =
      selectedColumns.length > 0
        ? selectedColumns
        : selectedColumn
          ? [selectedColumn]
          : [];
    for (const t of TRANSFORM_OPS) {
      out.push({
        id: `op_${t.op}`,
        group: "Transforms",
        label: t.label,
        hint: t.hint,
        run: () => openTransformWithPreset(t.op, activeCols),
      });
    }

    for (const col of healthReport?.columns ?? []) {
      out.push({
        id: `col_${col.name}`,
        group: "Columns",
        label: col.name,
        hint: `${col.logical_type} · ${col.physical_type}`,
        run: () => setSelectedColumn(col.name),
      });
    }
    return out;
  }, [
    healthReport,
    computeMode,
    selectedColumns,
    selectedColumn,
    undoStack.length,
    redoStack.length,
    setActiveMode,
    setComputeMode,
    setSelectedColumn,
    openTransformWithPreset,
    undoPipeline,
    redoPipeline,
  ]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items.slice(0, 24);
    const terms = q.split(/\s+/).filter(Boolean);
    return items
      .filter((it) => {
        const hay = `${it.group} ${it.label} ${it.hint ?? ""}`.toLowerCase();
        return terms.every((t) => hay.includes(t));
      })
      .slice(0, 30);
  }, [items, query]);

  useEffect(() => {
    if (cursor >= filtered.length) {
      setCursor(Math.max(0, filtered.length - 1));
    }
  }, [filtered.length, cursor]);

  if (!open) return null;

  const groupIcon = (group: PaletteItem["group"]) => {
    if (group === "Studios") return <Layers className="w-3.5 h-3.5 text-[#D63D22]" />;
    if (group === "Columns") return <Database className="w-3.5 h-3.5 text-[#1B5EC9]" />;
    if (group === "Transforms") return <Sliders className="w-3.5 h-3.5 text-[#15803D]" />;
    if (group === "Actions") return <Sparkles className="w-3.5 h-3.5 text-[#92400E]" />;
    return <Terminal className="w-3.5 h-3.5" />;
  };

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label="Command palette"
      onClick={onClose}
      className="fixed inset-0 z-50 bg-[#22211E]/35 flex items-start justify-center pt-[12vh] px-4"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-[560px] rounded-[6px] border border-[#22211E] bg-[#FBFAF6] shadow-2xl overflow-hidden"
      >
        <div className="flex items-center gap-2 px-3 py-2.5 bg-[#EBE8DE] border-b border-[#C8C3B4]">
          <Search className="w-4 h-4 text-[#5C5952] shrink-0" />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setCursor(0);
            }}
            onKeyDown={(e) => {
              if (e.key === "Escape") {
                e.preventDefault();
                onClose();
              } else if (e.key === "ArrowDown") {
                e.preventDefault();
                setCursor((c) => Math.min(filtered.length - 1, c + 1));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setCursor((c) => Math.max(0, c - 1));
              } else if (e.key === "Enter" && filtered[cursor]) {
                e.preventDefault();
                filtered[cursor].run();
                onClose();
              }
            }}
            placeholder="Jump to column, switch studio, toggle 50k/full, or run operator..."
            className="flex-1 bg-transparent text-[12.5px] text-[#22211E] placeholder:text-[#69655C] focus:outline-none"
          />
          <kbd className="text-[10px] font-mono-tabular px-1.5 py-0.5 rounded-[3px] border border-[#C8C3B4] bg-[#FBFAF6] text-[#5C5952]">
            Esc
          </kbd>
        </div>

        <div className="max-h-[360px] overflow-y-auto divide-y divide-[#EFECE2]">
          {filtered.length === 0 ? (
            <div className="px-4 py-6 text-center text-[12px] text-[#5C5952]">
              No matching commands or columns.
            </div>
          ) : (
            filtered.map((item, idx) => {
              const active = idx === cursor;
              return (
                <button
                  key={item.id}
                  type="button"
                  onMouseEnter={() => setCursor(idx)}
                  onClick={() => {
                    item.run();
                    onClose();
                  }}
                  className={`w-full px-3 py-2 flex items-center justify-between gap-2 text-left cursor-pointer transition-colors ${
                    active ? "bg-[#FDECE9]" : "hover:bg-[#F5F3EC]"
                  }`}
                >
                  <div className="flex items-center gap-2 min-w-0">
                    {groupIcon(item.group)}
                    <div className="min-w-0">
                      <div className="text-[12px] font-medium text-[#22211E] truncate">
                        {item.label}
                      </div>
                      {item.hint && (
                        <div className="text-[10.5px] font-mono-tabular text-[#5C5952] truncate">
                          {item.hint}
                        </div>
                      )}
                    </div>
                  </div>
                  <span className="shrink-0 text-[10px] uppercase tracking-[0.05em] px-1.5 py-0.5 rounded-[3px] bg-[#EBE8DE] text-[#5C5952] font-semibold">
                    {item.group}
                  </span>
                </button>
              );
            })
          )}
        </div>

        <div className="px-3 py-1.5 bg-[#EBE8DE] border-t border-[#C8C3B4] flex items-center justify-between text-[10.5px] text-[#5C5952] font-mono-tabular">
          <span className="inline-flex items-center gap-1">
            <Command className="w-3 h-3" /> Up/Down select · Enter execute
          </span>
          <span className="inline-flex items-center gap-2">
            <span className="inline-flex items-center gap-0.5"><Undo2 className="w-3 h-3" /> Ctrl+Z</span>
            <span className="inline-flex items-center gap-0.5"><Redo2 className="w-3 h-3" /> Ctrl+Shift+Z</span>
          </span>
        </div>
      </div>
    </div>
  );
}
