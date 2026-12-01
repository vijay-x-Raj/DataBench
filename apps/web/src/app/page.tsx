"use client";

import React, { useEffect, useRef, useState } from "react";
import { TopNavBar } from "@/components/shell/TopNavBar";
import { LeftSidebar } from "@/components/shell/LeftSidebar";
import { RightInspector } from "@/components/shell/RightInspector";
import { ColumnProfileCards } from "@/components/profiler/ColumnProfileCards";
import { VirtualArrowGrid } from "@/components/profiler/VirtualArrowGrid";
import { EmptyDropZone } from "@/components/profiler/EmptyDropZone";
import { TransformStudio } from "@/components/transform/TransformStudio";
import { PipelineCanvas } from "@/components/dag/PipelineCanvas";
import { ChartStudio } from "@/components/viz/ChartStudio";
import { StatsLab } from "@/components/stats/StatsLab";
import { ExportStudio } from "@/components/export/ExportStudio";
import { useWorkbenchStore } from "@/stores/workbenchStore";

export default function WorkbenchPage() {
  const {
    activeMode,
    healthReport,
    isUploading,
    uploadPct,
    uploadStage,
    errorMessage,
    loadInitialDatasets,
    clearError,
  } = useWorkbenchStore();

  const [splitPct, setSplitPct] = useState(34);
  const centreRef = useRef<HTMLDivElement | null>(null);
  const draggingSplitRef = useRef(false);

  useEffect(() => {
    void loadInitialDatasets();
  }, [loadInitialDatasets]);

  useEffect(() => {
    const onMouseMove = (e: MouseEvent) => {
      if (!draggingSplitRef.current || !centreRef.current) return;
      const rect = centreRef.current.getBoundingClientRect();
      const rel = ((e.clientY - rect.top) / rect.height) * 100;
      setSplitPct(Math.max(22, Math.min(55, rel)));
    };
    const onMouseUp = () => {
      draggingSplitRef.current = false;
    };
    window.addEventListener("mousemove", onMouseMove);
    window.addEventListener("mouseup", onMouseUp);
    return () => {
      window.removeEventListener("mousemove", onMouseMove);
      window.removeEventListener("mouseup", onMouseUp);
    };
  }, []);

  const renderCenterStage = () => {
    if (activeMode === "visualise") return <ChartStudio />;
    if (activeMode === "transform") return <TransformStudio />;
    if (activeMode === "stats") return <StatsLab />;
    if (activeMode === "pipeline") return <PipelineCanvas />;
    if (activeMode === "export") return <ExportStudio />;

    if (!healthReport) return <EmptyDropZone />;
    return (
      <>
        <div
          style={{ height: `${splitPct}%` }}
          className="min-h-[190px] overflow-hidden"
        >
          <ColumnProfileCards />
        </div>
        <div
          role="separator"
          aria-orientation="horizontal"
          aria-label="Resize profile cards and data grid"
          onMouseDown={() => {
            draggingSplitRef.current = true;
          }}
          className="h-[5px] shrink-0 bg-[#EBE8DE] hover:bg-[#D63D22] border-y border-[#C8C3B4] cursor-row-resize transition-colors"
        />
        <VirtualArrowGrid />
      </>
    );
  };

  return (
    <div className="h-screen w-screen flex flex-col overflow-hidden bg-[#F5F3EC] text-[#22211E]">
      <TopNavBar />

      {healthReport && (isUploading || errorMessage) && (
        <div className="px-3.5 py-1.5 border-b border-[#C8C3B4] bg-[#FBFAF6] flex items-center justify-between text-[11px]">
          {isUploading ? (
            <div className="flex items-center gap-3 w-full">
              <span className="font-semibold text-[#22211E]">
                {uploadStage ?? "Ingesting..."}
              </span>
              <div className="flex-1 max-w-[260px] h-2 rounded-[3px] bg-[#EBE8DE] border border-[#C8C3B4] overflow-hidden">
                <div
                  className="h-full bg-[#1F6FEB]"
                  style={{ width: `${uploadPct}%` }}
                />
              </div>
              <span className="font-mono-tabular text-[#1F6FEB]">
                {uploadPct}%
              </span>
            </div>
          ) : (
            <div className="flex items-center justify-between w-full text-[#D63D22]">
              <span className="font-semibold">{errorMessage}</span>
              <button
                type="button"
                onClick={clearError}
                className="underline cursor-pointer"
              >
                Dismiss
              </button>
            </div>
          )}
        </div>
      )}

      <div className="flex-1 flex min-h-0 overflow-hidden">
        <LeftSidebar />

        <main
          ref={centreRef}
          className="flex-1 flex flex-col min-w-0 min-h-0 bg-[#F5F3EC]"
        >
          {renderCenterStage()}
        </main>

        <RightInspector />
      </div>
    </div>
  );
}
