"use client";

import React, { useRef, useState } from "react";
import { FileSpreadsheet, Sparkles, Upload } from "lucide-react";
import { useWorkbenchStore } from "@/stores/workbenchStore";

export function EmptyDropZone() {
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [isDragging, setIsDragging] = useState(false);
  const {
    isUploading,
    uploadPct,
    uploadStage,
    errorMessage,
    uploadCsv,
    loadDemoDataset,
    clearError,
  } = useWorkbenchStore();

  const onDrop = async (e: React.DragEvent<HTMLDivElement>) => {
    e.preventDefault();
    setIsDragging(false);
    const file = e.dataTransfer.files?.[0];
    if (file) {
      await uploadCsv(file);
    }
  };

  const onSelectFile = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (file) {
      await uploadCsv(file);
      e.target.value = "";
    }
  };

  return (
    <div className="flex-1 flex items-center justify-center p-8 bg-[#F5F3EC]">
      <div
        onDragOver={(e) => {
          e.preventDefault();
          setIsDragging(true);
        }}
        onDragLeave={() => setIsDragging(false)}
        onDrop={onDrop}
        className={`w-full max-w-[620px] bg-[#FBFAF6] border rounded-[6px] p-7 transition-colors ${
          isDragging
            ? "border-[#D63D22] bg-[#FDECE9]/45"
            : "border-[#C8C3B4]"
        }`}
      >
        <div className="flex items-start justify-between gap-4 border-b border-[#E2DFD5] pb-4">
          <div>
            <h1 className="text-[18px] font-semibold tracking-[-0.01em] text-[#22211E]">
              Ingest CSV into Out-of-Core Parquet
            </h1>
            <p className="mt-1.5 text-[13px] text-[#5C5952] max-w-[52ch] leading-relaxed">
              Drop any CSV file (10k to 10M+ rows). The backend streams it into
              Zstd-compressed Parquet, computes single-pass column sketches, and
              pages 500-row Apache Arrow IPC blocks to the virtualised grid.
            </p>
          </div>
          <FileSpreadsheet className="w-6 h-6 text-[#22211E] shrink-0" />
        </div>

        {errorMessage && (
          <div className="mt-4 rounded-[4px] border border-[#D63D22] bg-[#FDECE9] px-3 py-2 text-[12px] text-[#22211E] flex items-center justify-between gap-3">
            <span>{errorMessage}</span>
            <button
              type="button"
              onClick={clearError}
              className="text-[11px] font-semibold underline cursor-pointer shrink-0"
            >
              Dismiss
            </button>
          </div>
        )}

        {isUploading ? (
          <div className="mt-6 space-y-2">
            <div className="flex items-center justify-between text-[12px] font-mono-tabular">
              <span className="font-semibold text-[#22211E]">
                {uploadStage ?? "Processing..."}
              </span>
              <span className="text-[#1F6FEB] font-semibold">{uploadPct}%</span>
            </div>
            <div className="h-2.5 w-full rounded-[3px] bg-[#EBE8DE] border border-[#C8C3B4] overflow-hidden">
              <div
                className="h-full bg-[#1F6FEB] transition-all duration-200"
                style={{ width: `${uploadPct}%` }}
              />
            </div>
          </div>
        ) : (
          <div className="mt-6 flex flex-col sm:flex-row items-stretch sm:items-center gap-3">
            <input
              ref={inputRef}
              type="file"
              accept=".csv,text/csv"
              className="hidden"
              onChange={onSelectFile}
            />
            <button
              type="button"
              onClick={() => inputRef.current?.click()}
              className="inline-flex items-center justify-center gap-2 rounded-[4px] bg-[#D63D22] hover:bg-[#B8321A] text-[#FBFAF6] px-4 py-2 text-[12px] font-semibold tracking-[0.03em] cursor-pointer transition-colors"
            >
              <Upload className="w-4 h-4" />
              <span>Drop or Choose CSV File</span>
            </button>

            <button
              type="button"
              onClick={() => loadDemoDataset(1_000_000)}
              className="inline-flex items-center justify-center gap-2 rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] text-[#22211E] border border-[#C8C3B4] px-4 py-2 text-[12px] font-medium cursor-pointer transition-colors"
            >
              <Sparkles className="w-4 h-4 text-[#1F6FEB]" />
              <span>Generate 1,000,000-Row Demo CSV</span>
            </button>
          </div>
        )}

        <div className="mt-6 pt-4 border-t border-[#E2DFD5] grid grid-cols-3 gap-4 text-[11px] font-mono-tabular text-[#5C5952]">
          <div>
            <div className="font-semibold text-[#22211E]">PARQUET SINK</div>
            <div>Polars streaming + Zstd</div>
          </div>
          <div>
            <div className="font-semibold text-[#22211E]">COLUMN SKETCHES</div>
            <div>DuckDB HLL + Quantiles</div>
          </div>
          <div>
            <div className="font-semibold text-[#22211E]">GRID STREAM</div>
            <div>500-row Arrow IPC</div>
          </div>
        </div>
      </div>
    </div>
  );
}
