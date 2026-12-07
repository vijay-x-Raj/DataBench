"use client";

import React, { useRef } from "react";
import {
  Activity,
  Check,
  Database,
  Filter,
  PanelLeft,
  PanelRight,
  Redo2,
  Search,
  Undo2,
  Upload,
  X,
} from "lucide-react";
import type { WorkbenchMode } from "@workbench/ts-contracts";
import { useWorkbenchStore } from "@/stores/workbenchStore";

const MODES: { id: WorkbenchMode; label: string }[] = [
  { id: "overview", label: "Overview" },
  { id: "visualise", label: "Visualise" },
  { id: "transform", label: "Transform" },
  { id: "stats", label: "Stats Lab" },
  { id: "pipeline", label: "Pipeline DAG" },
  { id: "export", label: "Export" },
];

interface TopNavBarProps {
  showLeft?: boolean;
  showRight?: boolean;
  onToggleLeft?: () => void;
  onToggleRight?: () => void;
  onOpenCommandPalette?: () => void;
}

export function TopNavBar({
  showLeft = true,
  showRight = true,
  onToggleLeft,
  onToggleRight,
  onOpenCommandPalette,
}: TopNavBarProps = {}) {
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const {
    datasets,
    activeDatasetId,
    healthReport,
    activeMode,
    computeMode,
    lastQueryMs,
    isUploading,
    isExecutingPipeline,
    uploadPct,
    uploadStage,
    undoStack,
    redoStack,
    activeFilters,
    setActiveMode,
    setComputeMode,
    selectDataset,
    uploadCsv,
    undoPipeline,
    redoPipeline,
    removeGlobalFilter,
    clearGlobalFilters,
    promoteFiltersToDagStep,
  } = useWorkbenchStore();

  const handleFileChange = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (file) {
      await uploadCsv(file);
      e.target.value = "";
    }
  };

  return (
    <div className="relative z-40 shrink-0 select-none">
      <header className="h-[46px] bg-[#22211E] text-[#F5F3EC] border-b-2 border-[#D63D22] px-2.5 sm:px-3.5 flex items-center justify-between gap-2 sm:gap-3 overflow-hidden">
      {/* Left: Sidebar Toggle + Brand + Active Dataset Selector + Quick Upload */}
      <div className="flex items-center gap-2 min-w-0 shrink-0">
        {onToggleLeft && (
          <button
            type="button"
            onClick={onToggleLeft}
            aria-label="Toggle schema sidebar"
            title="Toggle Schema & Steps"
            className={`p-1 rounded-[4px] border cursor-pointer transition-colors ${
              showLeft
                ? "bg-[#35332D] border-[#524E45] text-[#FBFAF6]"
                : "bg-transparent border-transparent text-[#A8A396] hover:text-[#FBFAF6]"
            }`}
          >
            <PanelLeft className="w-3.5 h-3.5" />
          </button>
        )}

        <div className="flex items-center gap-2 shrink-0">
          <svg
            width="18"
            height="18"
            viewBox="0 0 18 18"
            fill="none"
            aria-hidden="true"
            className="shrink-0"
          >
            <rect
              x="1"
              y="1"
              width="16"
              height="16"
              rx="2.5"
              stroke="#F5F3EC"
              strokeWidth="1.4"
            />
            <rect x="3.5" y="10" width="2.5" height="4.5" rx="0.5" fill="#F5F3EC" />
            <rect x="7.75" y="6" width="2.5" height="8.5" rx="0.5" fill="#D63D22" />
            <rect x="12" y="3.5" width="2.5" height="11" rx="0.5" fill="#F5F3EC" />
          </svg>
          <span className="hidden xl:inline font-semibold tracking-[0.06em] text-[12px] uppercase whitespace-nowrap">
            Data Workbench
          </span>
        </div>

        <div className="hidden sm:block h-4 w-px bg-[#44423C]" />

        <div className="hidden sm:flex items-center gap-1.5 min-w-0">
          <Database className="w-3.5 h-3.5 text-[#A8A396] shrink-0" />
          {datasets.length > 0 ? (
            <select
              aria-label="Active dataset"
              value={activeDatasetId ?? ""}
              onChange={(e) => selectDataset(e.target.value)}
              className="bg-[#2F2D28] text-[#F5F3EC] border border-[#49463E] rounded-[4px] px-2 py-1 text-[11px] font-mono-tabular max-w-[115px] lg:max-w-[130px] xl:max-w-[185px] truncate cursor-pointer"
            >
              {datasets.map((ds) => (
                <option key={ds.dataset_id} value={ds.dataset_id}>
                  {ds.name} ({ds.row_count.toLocaleString()} rows)
                </option>
              ))}
            </select>
          ) : (
            <span className="text-[11px] text-[#A8A396] font-mono-tabular whitespace-nowrap">
              No dataset
            </span>
          )}

          <input
            ref={fileInputRef}
            type="file"
            accept=".csv,text/csv"
            className="hidden"
            onChange={handleFileChange}
          />
          <button
            type="button"
            disabled={isUploading}
            title="Import CSV"
            onClick={() => fileInputRef.current?.click()}
            className="inline-flex items-center gap-1 bg-[#2F2D28] hover:bg-[#3C3933] disabled:opacity-50 border border-[#524E45] rounded-[4px] px-2 py-1 text-[11px] font-medium text-[#F5F3EC] cursor-pointer transition-colors whitespace-nowrap"
          >
            <Upload className="w-3 h-3" />
            <span className="hidden xl:inline">Import CSV</span>
          </button>
        </div>
      </div>

      {/* Centre: 6-Mode Switcher */}
      <nav
        aria-label="Workbench modes"
        className="no-scrollbar flex items-center h-full gap-0.5 overflow-x-auto min-w-0"
      >
        {MODES.map((m) => {
          const isActive = activeMode === m.id;
          return (
            <button
              key={m.id}
              type="button"
              onClick={() => setActiveMode(m.id)}
              className={`h-full px-2 xl:px-2.5 text-[11px] font-medium tracking-[0.02em] transition-colors cursor-pointer whitespace-nowrap border-b-2 ${
                isActive
                  ? "bg-[#312F2A] text-[#FBFAF6] border-[#D63D22]"
                  : "bg-transparent text-[#B3AEA0] border-transparent hover:text-[#FBFAF6] hover:bg-[#2F2D28]"
              }`}
            >
              {m.label}
            </button>
          );
        })}
      </nav>

      {/* Right: Undo/Redo + Cmd-K + Compute Mode Toggle + Live Status + Inspector Toggle */}
      <div className="flex items-center gap-1.5 sm:gap-2 shrink-0">
        <div className="inline-flex items-center gap-0.5 rounded-[4px] border border-[#49463E] bg-[#2F2D28] p-0.5">
          <button
            type="button"
            disabled={isExecutingPipeline || undoStack.length === 0}
            onClick={() => void undoPipeline()}
            title="Undo (Ctrl+Z)"
            aria-label="Undo pipeline step"
            className="p-1 rounded-[3px] text-[#E6E2D6] hover:bg-[#3C3933] disabled:opacity-35 cursor-pointer"
          >
            <Undo2 className="w-3 h-3" />
          </button>
          <button
            type="button"
            disabled={isExecutingPipeline || redoStack.length === 0}
            onClick={() => void redoPipeline()}
            title="Redo (Ctrl+Shift+Z)"
            aria-label="Redo pipeline step"
            className="p-1 rounded-[3px] text-[#E6E2D6] hover:bg-[#3C3933] disabled:opacity-35 cursor-pointer"
          >
            <Redo2 className="w-3 h-3" />
          </button>
        </div>

        {onOpenCommandPalette && (
          <button
            type="button"
            onClick={onOpenCommandPalette}
            title="Command Palette (Ctrl+K)"
            aria-label="Open command palette"
            className="hidden sm:inline-flex items-center gap-1 rounded-[4px] border border-[#49463E] bg-[#2F2D28] hover:bg-[#3C3933] px-2 py-1 text-[11px] font-mono-tabular text-[#E6E2D6] cursor-pointer whitespace-nowrap"
          >
            <Search className="w-3 h-3 text-[#A8A396]" />
            <span className="hidden xl:inline text-[10px] text-[#A8A396]">Ctrl+K</span>
          </button>
        )}

        <div
          role="group"
          aria-label="Compute mode"
          className="hidden md:inline-flex rounded-[4px] border border-[#49463E] bg-[#2F2D28] p-0.5 text-[11px] font-mono-tabular whitespace-nowrap"
        >
          <button
            type="button"
            onClick={() => setComputeMode("sample_50k")}
            className={`px-2 py-0.5 rounded-[3px] cursor-pointer transition-colors ${
              computeMode === "sample_50k"
                ? "bg-[#1B5EC9] text-[#FBFAF6] font-semibold"
                : "text-[#B3AEA0] hover:text-[#FBFAF6]"
            }`}
          >
            50k
          </button>
          <button
            type="button"
            onClick={() => setComputeMode("full_async")}
            className={`px-2 py-0.5 rounded-[3px] cursor-pointer transition-colors ${
              computeMode === "full_async"
                ? "bg-[#1B5EC9] text-[#FBFAF6] font-semibold"
                : "text-[#B3AEA0] hover:text-[#FBFAF6]"
            }`}
          >
            Full
            {healthReport ? (
              <span className="hidden xl:inline">
                {" "}
                (
                {healthReport.row_count >= 1_000_000
                  ? `${(healthReport.row_count / 1_000_000).toFixed(1)}M`
                  : healthReport.row_count >= 1_000
                    ? `${Math.round(healthReport.row_count / 1_000)}k`
                    : healthReport.row_count.toLocaleString()}
                )
              </span>
            ) : null}
          </button>
        </div>

        <div className="hidden xl:inline-flex items-center gap-1.5 rounded-[4px] border border-[#49463E] bg-[#2F2D28] px-2 py-1 text-[11px] font-mono-tabular whitespace-nowrap">
          <Activity
            className={`w-3 h-3 shrink-0 ${
              isUploading ? "text-[#D63D22] animate-pulse" : "text-[#60A5FA]"
            }`}
          />
          {isUploading ? (
            <span className="text-[#FBFAF6] max-w-[140px] truncate">
              {uploadStage ?? `Ingesting ${uploadPct}%`}
            </span>
          ) : lastQueryMs !== null ? (
            <span className="text-[#E6E2D6]">{lastQueryMs} ms</span>
          ) : (
            <span className="text-[#A8A396]">Idle</span>
          )}
        </div>

        {onToggleRight && (
          <button
            type="button"
            onClick={onToggleRight}
            aria-label="Toggle right inspector"
            title="Toggle Inspector"
            className={`p-1 rounded-[4px] border cursor-pointer transition-colors ${
              showRight
                ? "bg-[#35332D] border-[#524E45] text-[#FBFAF6]"
                : "bg-transparent border-transparent text-[#A8A396] hover:text-[#FBFAF6]"
            }`}
          >
            <PanelRight className="w-3.5 h-3.5" />
          </button>
        )}
      </div>
    </header>

      {activeFilters.length > 0 && (
        <div className="px-3 py-1 bg-[#EBE8DE] border-b border-[#C8C3B4] flex flex-wrap items-center justify-between gap-2 text-[11px]">
          <div className="flex flex-wrap items-center gap-1.5 min-w-0">
            <span className="inline-flex items-center gap-1 text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
              <Filter className="w-3 h-3 text-[#D63D22]" />
              Global Filters:
            </span>
            {activeFilters.map((f) => {
              const valText = Array.isArray(f.value)
                ? f.value.join("–")
                : String(f.value ?? "");
              return (
                <span
                  key={`${f.column}:${f.op}`}
                  className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[3px] bg-[#FDECE9] border border-[#F2B5A7] text-[#991B1B] font-mono-tabular text-[11px]"
                >
                  <span>
                    {f.column} {f.op} {valText}
                  </span>
                  <button
                    type="button"
                    aria-label={`Remove filter on ${f.column}`}
                    onClick={() => removeGlobalFilter(f.column, f.op)}
                    className="hover:text-[#22211E] cursor-pointer"
                  >
                    <X className="w-3 h-3" />
                  </button>
                </span>
              );
            })}
          </div>
          <div className="flex items-center gap-1.5 shrink-0">
            <button
              type="button"
              disabled={isExecutingPipeline}
              onClick={() => void promoteFiltersToDagStep()}
              className="inline-flex items-center gap-1 rounded-[3px] bg-[#22211E] hover:bg-[#3A3832] disabled:opacity-50 text-[#FBFAF6] px-2 py-0.5 text-[10.5px] font-semibold cursor-pointer"
            >
              <Check className="w-3 h-3" />
              <span>Commit to DAG</span>
            </button>
            <button
              type="button"
              onClick={() => clearGlobalFilters()}
              className="rounded-[3px] border border-[#C8C3B4] bg-[#FBFAF6] hover:bg-[#F5F3EC] text-[#5C5952] px-2 py-0.5 text-[10.5px] cursor-pointer"
            >
              Clear
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
