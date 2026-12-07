"use client";

import React, { useEffect, useRef, useState } from "react";
import { TopNavBar } from "@/components/shell/TopNavBar";
import { LeftSidebar } from "@/components/shell/LeftSidebar";
import { RightInspector } from "@/components/shell/RightInspector";
import { CommandPalette } from "@/components/shell/CommandPalette";
import { StudioErrorBoundary } from "@/components/shell/StudioErrorBoundary";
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
    undoPipeline,
    redoPipeline,
  } = useWorkbenchStore();

  const [splitPct, setSplitPct] = useState(34);
  const [showLeft, setShowLeft] = useState(true);
  const [showRight, setShowRight] = useState(true);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const centreRef = useRef<HTMLDivElement | null>(null);
  const draggingSplitRef = useRef(false);

  // Auto-collapse sidebars on narrow screens so Centre Stage always stays visible
  useEffect(() => {
    const syncPanels = () => {
      if (window.innerWidth < 1024) {
        setShowLeft(false);
        setShowRight(false);
      } else {
        setShowLeft(true);
        setShowRight(true);
      }
    };
    syncPanels();
    window.addEventListener("resize", syncPanels);
    return () => window.removeEventListener("resize", syncPanels);
  }, []);

  useEffect(() => {
    void loadInitialDatasets();
  }, [loadInitialDatasets]);

  // Global keyboard shortcuts: Ctrl/Cmd+K (Command Palette), Ctrl/Cmd+Z (Undo), Ctrl/Cmd+Shift+Z or Ctrl+Y (Redo)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const tag = target?.tagName ?? "";
      const isEditable =
        tag === "INPUT" ||
        tag === "TEXTAREA" ||
        tag === "SELECT" ||
        Boolean(target?.isContentEditable);

      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((v) => !v);
        return;
      }
      if (isEditable) return;

      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "z") {
        e.preventDefault();
        if (e.shiftKey) {
          void redoPipeline();
        } else {
          void undoPipeline();
        }
        return;
      }
      if (e.ctrlKey && e.key.toLowerCase() === "y") {
        e.preventDefault();
        void redoPipeline();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [undoPipeline, redoPipeline]);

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
    if (activeMode === "visualise") {
      return (
        <StudioErrorBoundary key="visualise" studioName="Visualise Studio">
          <ChartStudio />
        </StudioErrorBoundary>
      );
    }
    if (activeMode === "transform") {
      return (
        <StudioErrorBoundary key="transform" studioName="Transform Studio">
          <TransformStudio />
        </StudioErrorBoundary>
      );
    }
    if (activeMode === "stats") {
      return (
        <StudioErrorBoundary key="stats" studioName="Stats Lab">
          <StatsLab />
        </StudioErrorBoundary>
      );
    }
    if (activeMode === "pipeline") {
      return (
        <StudioErrorBoundary key="pipeline" studioName="Pipeline DAG">
          <PipelineCanvas />
        </StudioErrorBoundary>
      );
    }
    if (activeMode === "export") {
      return (
        <StudioErrorBoundary key="export" studioName="Export Studio">
          <ExportStudio />
        </StudioErrorBoundary>
      );
    }

    if (!healthReport) return <EmptyDropZone />;
    return (
      <StudioErrorBoundary key="overview" studioName="Overview Grid">
        <div
          style={{ height: `${splitPct}%` }}
          className="min-h-[214px] overflow-hidden"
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
      </StudioErrorBoundary>
    );
  };

  return (
    <div className="h-screen w-screen flex flex-col overflow-hidden bg-[#F5F3EC] text-[#22211E]">
      <TopNavBar
        showLeft={showLeft}
        showRight={showRight}
        onToggleLeft={() => setShowLeft((v) => !v)}
        onToggleRight={() => setShowRight((v) => !v)}
        onOpenCommandPalette={() => setPaletteOpen(true)}
      />
      <CommandPalette open={paletteOpen} onClose={() => setPaletteOpen(false)} />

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

      <div className="flex-1 flex min-h-0 overflow-hidden relative">
        {(showLeft || showRight) && (
          <div
            aria-hidden="true"
            onClick={() => {
              setShowLeft(false);
              setShowRight(false);
            }}
            className="lg:hidden absolute inset-0 z-20 bg-[#22211E]/25"
          />
        )}

        {showLeft && (
          <div className="absolute inset-y-0 left-0 z-30 lg:static lg:z-20 flex shadow-lg lg:shadow-none shrink-0">
            <LeftSidebar />
          </div>
        )}

        <main
          ref={centreRef}
          className="@container flex-1 flex flex-col min-w-0 min-h-0 overflow-hidden relative z-0 bg-[#F5F3EC]"
        >
          {renderCenterStage()}
        </main>

        {showRight && (
          <div className="absolute inset-y-0 right-0 z-30 lg:static lg:z-20 flex shadow-lg lg:shadow-none shrink-0">
            <RightInspector />
          </div>
        )}
      </div>
    </div>
  );
}
