"use client";

import React, { useRef } from "react";
import { Activity, Database, Upload } from "lucide-react";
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

export function TopNavBar() {
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const {
    datasets,
    activeDatasetId,
    healthReport,
    activeMode,
    computeMode,
    lastQueryMs,
    isUploading,
    uploadPct,
    uploadStage,
    setActiveMode,
    setComputeMode,
    selectDataset,
    uploadCsv,
  } = useWorkbenchStore();

  const handleFileChange = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (file) {
      await uploadCsv(file);
      e.target.value = "";
    }
  };

  return (
    <header className="h-[46px] shrink-0 bg-[#22211E] text-[#F5F3EC] border-b-2 border-[#D63D22] px-3.5 flex items-center justify-between gap-4 select-none">
      {/* Left: Brand + Active Dataset Selector + Quick Upload */}
      <div className="flex items-center gap-3 min-w-0">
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
          <span className="font-semibold tracking-[0.06em] text-[12px] uppercase">
            Data Workbench
          </span>
        </div>

        <div className="h-4 w-px bg-[#44423C]" />

        <div className="flex items-center gap-1.5 min-w-0">
          <Database className="w-3.5 h-3.5 text-[#A8A396] shrink-0" />
          {datasets.length > 0 ? (
            <select
              aria-label="Active dataset"
              value={activeDatasetId ?? ""}
              onChange={(e) => selectDataset(e.target.value)}
              className="bg-[#2F2D28] text-[#F5F3EC] border border-[#49463E] rounded-[4px] px-2.5 py-1 text-[11px] font-mono-tabular max-w-[225px] truncate cursor-pointer"
            >
              {datasets.map((ds) => (
                <option key={ds.dataset_id} value={ds.dataset_id}>
                  {ds.name} ({ds.row_count.toLocaleString()} rows)
                </option>
              ))}
            </select>
          ) : (
            <span className="text-[11px] text-[#A8A396] font-mono-tabular">
              No dataset loaded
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
            onClick={() => fileInputRef.current?.click()}
            className="inline-flex items-center gap-1 bg-[#2F2D28] hover:bg-[#3C3933] disabled:opacity-50 border border-[#524E45] rounded-[4px] px-2.5 py-1 text-[11px] font-medium text-[#F5F3EC] cursor-pointer transition-colors"
          >
            <Upload className="w-3 h-3" />
            <span>Import CSV</span>
          </button>
        </div>
      </div>

      {/* Centre: 6-Mode Switcher */}
      <nav aria-label="Workbench modes" className="flex items-center gap-1">
        {MODES.map((m) => {
          const isActive = activeMode === m.id;
          return (
            <button
              key={m.id}
              type="button"
              onClick={() => setActiveMode(m.id)}
              className={`px-2.5 py-1 rounded-[4px] text-[11px] font-medium tracking-[0.03em] transition-colors cursor-pointer border ${
                isActive
                  ? "bg-[#35332D] text-[#FBFAF6] border-[#D63D22]"
                  : "bg-transparent text-[#B3AEA0] border-transparent hover:text-[#FBFAF6] hover:bg-[#2F2D28]"
              }`}
            >
              {m.label}
            </button>
          );
        })}
      </nav>

      {/* Right: Compute Mode Toggle + Live Status */}
      <div className="flex items-center gap-2 shrink-0">
        <div
          role="group"
          aria-label="Compute mode"
          className="inline-flex rounded-[4px] border border-[#49463E] bg-[#2F2D28] p-0.5 text-[11px] font-mono-tabular"
        >
          <button
            type="button"
            onClick={() => setComputeMode("sample_50k")}
            className={`px-2 py-0.5 rounded-[3px] cursor-pointer transition-colors ${
              computeMode === "sample_50k"
                ? "bg-[#1F6FEB] text-[#FBFAF6] font-semibold"
                : "text-[#B3AEA0] hover:text-[#FBFAF6]"
            }`}
          >
            Sample 50k
          </button>
          <button
            type="button"
            onClick={() => setComputeMode("full_async")}
            className={`px-2 py-0.5 rounded-[3px] cursor-pointer transition-colors ${
              computeMode === "full_async"
                ? "bg-[#1F6FEB] text-[#FBFAF6] font-semibold"
                : "text-[#B3AEA0] hover:text-[#FBFAF6]"
            }`}
          >
            Full
            {healthReport
              ? ` (${
                  healthReport.row_count >= 1_000_000
                    ? `${(healthReport.row_count / 1_000_000).toFixed(1)}M`
                    : healthReport.row_count.toLocaleString()
                })`
              : ""}
          </button>
        </div>

        <div className="inline-flex items-center gap-1.5 rounded-[4px] border border-[#49463E] bg-[#2F2D28] px-2.5 py-1 text-[11px] font-mono-tabular">
          <Activity
            className={`w-3 h-3 ${
              isUploading ? "text-[#D63D22] animate-pulse" : "text-[#60A5FA]"
            }`}
          />
          {isUploading ? (
            <span className="text-[#FBFAF6] max-w-[175px] truncate">
              {uploadStage ?? `Ingesting ${uploadPct}%`}
            </span>
          ) : lastQueryMs !== null ? (
            <span className="text-[#E6E2D6]">DuckDB {lastQueryMs} ms</span>
          ) : (
            <span className="text-[#A8A396]">Idle</span>
          )}
        </div>
      </div>
    </header>
  );
}
