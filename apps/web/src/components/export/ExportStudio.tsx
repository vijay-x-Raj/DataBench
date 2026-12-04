"use client";

import React, { useEffect, useState } from "react";
import { Check, Copy, Download, FileCode2, FileText } from "lucide-react";
import { downloadExportFile, exportPipelineCode } from "@/lib/arrowClient";
import { useWorkbenchStore } from "@/stores/workbenchStore";

type CodeFmt = "sklearn_pipeline" | "polars" | "duckdb_sql" | "json_recipe";

export function ExportStudio() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
  } = useWorkbenchStore();

  const [format, setFormat] = useState<CodeFmt>("sklearn_pipeline");
  const [code, setCode] = useState("");
  const [filename, setFilename] = useState("pipeline.py");
  const [copied, setCopied] = useState(false);
  const [downloading, setDownloading] = useState<string | null>(null);

  useEffect(() => {
    if (!activeDatasetId) return;
    let cancelled = false;
    void exportPipelineCode({
      dataset_id: activeDatasetId,
      pipeline_id: pipeline?.pipeline_id ?? null,
      format,
    }).then((res) => {
      if (!cancelled) {
        setCode(res.content);
        setFilename(res.filename);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [activeDatasetId, pipeline?.pipeline_id, pipeline?.revision, format]);

  if (!healthReport || !activeDatasetId) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview before exporting code or datasets.
      </div>
    );
  }

  const handleCopy = async () => {
    await navigator.clipboard.writeText(code);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  const handleDownloadData = async (fmt: "parquet" | "csv" | "feather") => {
    setDownloading(fmt);
    try {
      await downloadExportFile(
        "/export/data",
        {
          dataset_id: activeDatasetId,
          pipeline_id: pipeline?.pipeline_id ?? null,
          node_key:
            activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
          branch: activeBranch,
          mode: computeMode,
          format: fmt,
        },
        `export.${fmt}`
      );
    } finally {
      setDownloading(null);
    }
  };

  const handleDownloadReport = async () => {
    setDownloading("report");
    try {
      await downloadExportFile(
        "/export/report",
        {
          dataset_id: activeDatasetId,
          pipeline_id: pipeline?.pipeline_id ?? null,
        },
        "eda_report.html"
      );
    } finally {
      setDownloading(null);
    }
  };

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC] overflow-y-auto p-3.5 space-y-3">
      {/* Artifact & Data Export Row */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
        <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3.5 space-y-2.5">
          <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-[#22211E]">
            Processed Dataset Export ({activeBranch} branch)
          </div>
          <div className="flex flex-wrap gap-2">
            {(["parquet", "csv", "feather"] as const).map((fmt) => (
              <button
                key={fmt}
                type="button"
                disabled={downloading !== null}
                onClick={() => void handleDownloadData(fmt)}
                className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] px-3 py-1.5 text-[11px] font-mono-tabular font-semibold uppercase cursor-pointer"
              >
                <Download className="w-3.5 h-3.5 text-[#D63D22]" />
                <span>{downloading === fmt ? "Exporting..." : fmt}</span>
              </button>
            ))}
          </div>
        </div>

        <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3.5 space-y-2.5">
          <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-[#22211E]">
            Shareable EDA &amp; Pipeline Report
          </div>
          <button
            type="button"
            disabled={downloading !== null}
            onClick={() => void handleDownloadReport()}
            className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#D63D22] hover:bg-[#B8321A] text-[#FBFAF6] px-3.5 py-1.5 text-[11px] font-semibold cursor-pointer"
          >
            <FileText className="w-3.5 h-3.5" />
            <span>
              {downloading === "report"
                ? "Generating HTML..."
                : "Download Standalone HTML EDA Report"}
            </span>
          </button>
        </div>
      </div>

      {/* Reproducible Code Export */}
      <div className="flex-1 flex flex-col min-h-[320px] rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] overflow-hidden">
        <div className="px-3 py-2 bg-[#EBE8DE] border-b border-[#C8C3B4] flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
            <FileCode2 className="w-4 h-4 text-[#1F6FEB]" />
            {(
              [
                ["sklearn_pipeline", "Scikit-learn Pipeline"],
                ["polars", "Polars Script"],
                ["duckdb_sql", "DuckDB SQL"],
                ["json_recipe", "JSON Recipe"],
              ] as const
            ).map(([fmt, label]) => (
              <button
                key={fmt}
                type="button"
                onClick={() => setFormat(fmt)}
                className={`px-2.5 py-1 rounded-[4px] border cursor-pointer ${
                  format === fmt
                    ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E] font-semibold"
                    : "bg-[#FBFAF6] text-[#5C5952] border-[#C8C3B4]"
                }`}
              >
                {label}
              </button>
            ))}
          </div>

          <button
            type="button"
            onClick={() => void handleCopy()}
            className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#FBFAF6] border border-[#C8C3B4] px-2.5 py-1 text-[11px] font-mono-tabular cursor-pointer"
          >
            {copied ? (
              <>
                <Check className="w-3 h-3 text-[#15803D]" />
                <span>Copied {filename}</span>
              </>
            ) : (
              <>
                <Copy className="w-3 h-3" />
                <span>Copy {filename}</span>
              </>
            )}
          </button>
        </div>

        <pre className="flex-1 overflow-auto p-4 bg-[#22211E] text-[#F5F3EC] text-[12px] font-mono-tabular leading-relaxed">
          <code>{code}</code>
        </pre>
      </div>
    </div>
  );
}
