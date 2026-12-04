"use client";

import React, { useMemo } from "react";
import { AlertTriangle, CheckCircle2, Wand2 } from "lucide-react";
import { useWorkbenchStore } from "@/stores/workbenchStore";

function fmtNum(val: number | string | null | undefined): string {
  if (val === null || val === undefined) return "—";
  if (typeof val === "string") return val;
  if (Number.isInteger(val)) return val.toLocaleString();
  return val.toFixed(4);
}

export function RightInspector() {
  const {
    healthReport,
    selectedColumn,
    setSelectedColumn,
    setActiveMode,
    appendAndExecuteStep,
    isExecutingPipeline,
  } = useWorkbenchStore();

  const column = useMemo(
    () =>
      healthReport?.columns.find((c) => c.name === selectedColumn) ?? null,
    [healthReport, selectedColumn]
  );

  const columnAlerts = useMemo(() => {
    if (!healthReport || !column) return [];
    return healthReport.alerts.filter((a) => a.column === column.name);
  }, [healthReport, column]);

  return (
    <aside className="w-[288px] shrink-0 bg-[#EBE8DE] border-l border-[#C8C3B4] flex flex-col min-h-0">
      <div className="px-3 py-2 border-b border-[#D6D2C4] flex items-center justify-between gap-2">
        <h2 className="text-[11px] font-semibold uppercase tracking-[0.07em] text-[#22211E] truncate">
          {column ? column.name : "Diagnostics"}
        </h2>
        {column && (
          <span className="text-[10px] font-mono-tabular px-1.5 py-0.5 rounded-[3px] bg-[#FBFAF6] border border-[#C8C3B4] text-[#22211E]">
            {column.physical_type}
          </span>
        )}
      </div>

      <div className="flex-1 overflow-y-auto p-3 space-y-2.5">
        {!healthReport ? (
          <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-3 text-[12px] text-[#5C5952]">
            Select or upload a dataset to inspect column moments, quantiles, and
            data health diagnostics.
          </div>
        ) : !column ? (
          <div className="space-y-2.5">
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 text-[11px] font-mono-tabular space-y-1">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952] mb-1">
                Ingestion Summary
              </div>
              <div className="flex justify-between">
                <span>Rows</span>
                <span className="font-semibold">
                  {healthReport.row_count.toLocaleString()}
                </span>
              </div>
              <div className="flex justify-between">
                <span>Columns</span>
                <span className="font-semibold">{healthReport.column_count}</span>
              </div>
              <div className="flex justify-between">
                <span>Parquet Zstd</span>
                <span>
                  {(healthReport.parquet_size_bytes / (1024 * 1024)).toFixed(2)}{" "}
                  MB
                </span>
              </div>
            </div>

            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-2">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                Health Alerts ({healthReport.alerts.length})
              </div>
              {healthReport.alerts.length === 0 ? (
                <div className="flex items-center gap-1.5 text-[11px] text-[#15803D]">
                  <CheckCircle2 className="w-3.5 h-3.5" />
                  <span>No structural health alerts</span>
                </div>
              ) : (
                healthReport.alerts.map((al, i) => (
                  <button
                    key={i}
                    type="button"
                    onClick={() => al.column && setSelectedColumn(al.column)}
                    className="w-full text-left p-2 rounded-[4px] border border-[#F2B5A7] bg-[#FDECE9] text-[11px] cursor-pointer"
                  >
                    <div className="font-semibold text-[#D63D22]">
                      {al.column} · {al.code}
                    </div>
                    <div className="text-[#22211E] mt-0.5">{al.message}</div>
                  </button>
                ))
              )}
            </div>
          </div>
        ) : (
          <>
            {/* Cardinality & Completeness */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                Completeness & Cardinality
              </div>
              <div className="grid grid-cols-2 gap-2 text-[11px] font-mono-tabular">
                <div>
                  <div className="text-[#5C5952] text-[10px]">Missing</div>
                  <div className="font-semibold">
                    {column.null_count.toLocaleString()} (
                    {(column.null_pct * 100).toFixed(2)}%)
                  </div>
                </div>
                <div>
                  <div className="text-[#5C5952] text-[10px]">Unique (HLL)</div>
                  <div className="font-semibold">
                    {column.unique_est.toLocaleString()} (
                    {(column.unique_pct * 100).toFixed(1)}%)
                  </div>
                </div>
              </div>
            </div>

            {/* Moments (if numeric) */}
            {column.logical_type === "numeric" && (
              <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-2">
                <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                  Statistical Moments
                </div>
                <div className="grid grid-cols-2 gap-1.5 text-[11px] font-mono-tabular">
                  <div className="bg-[#F5F3EC] border border-[#E2DFD5] rounded-[3px] px-2 py-1">
                    <div className="text-[9.5px] text-[#5C5952] uppercase">mean</div>
                    <div className="font-semibold truncate">{fmtNum(column.moments.mean)}</div>
                  </div>
                  <div className="bg-[#F5F3EC] border border-[#E2DFD5] rounded-[3px] px-2 py-1">
                    <div className="text-[9.5px] text-[#5C5952] uppercase">std</div>
                    <div className="font-semibold truncate">{fmtNum(column.moments.std)}</div>
                  </div>
                  <div className="bg-[#F5F3EC] border border-[#E2DFD5] rounded-[3px] px-2 py-1">
                    <div className="text-[9.5px] text-[#5C5952] uppercase">skew</div>
                    <div
                      className={`font-semibold truncate ${
                        column.moments.skewness !== null &&
                        Math.abs(column.moments.skewness) >= 2
                          ? "text-[#D63D22]"
                          : ""
                      }`}
                    >
                      {fmtNum(column.moments.skewness)}
                    </div>
                  </div>
                  <div className="bg-[#F5F3EC] border border-[#E2DFD5] rounded-[3px] px-2 py-1">
                    <div className="text-[9.5px] text-[#5C5952] uppercase">kurt</div>
                    <div className="font-semibold truncate">{fmtNum(column.moments.kurtosis)}</div>
                  </div>
                </div>
              </div>
            )}

            {/* Quantiles / Range */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                {column.logical_type === "numeric"
                  ? "Quantile Calipers (KLL)"
                  : "Value Bounds"}
              </div>
              <div className="space-y-1 text-[11px] font-mono-tabular">
                <div className="flex justify-between">
                  <span className="text-[#5C5952]">min</span>
                  <span className="truncate max-w-[165px]">
                    {fmtNum(column.quantiles.min)}
                  </span>
                </div>
                {column.quantiles.p25 !== null && (
                  <>
                    <div className="flex justify-between">
                      <span className="text-[#5C5952]">p25</span>
                      <span>{fmtNum(column.quantiles.p25)}</span>
                    </div>
                    <div className="flex justify-between font-semibold text-[#22211E]">
                      <span>p50 (median)</span>
                      <span>{fmtNum(column.quantiles.p50)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-[#5C5952]">p75</span>
                      <span>{fmtNum(column.quantiles.p75)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-[#5C5952]">IQR</span>
                      <span>{fmtNum(column.quantiles.iqr)}</span>
                    </div>
                  </>
                )}
                <div className="flex justify-between">
                  <span className="text-[#5C5952]">max</span>
                  <span className="truncate max-w-[165px]">
                    {fmtNum(column.quantiles.max)}
                  </span>
                </div>
              </div>
            </div>

            {/* Categorical Top Frequencies */}
            {column.histogram.kind === "categorical" &&
              column.histogram.labels &&
              column.histogram.labels.length > 0 && (
                <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
                  <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                    Top Categories
                  </div>
                  <div className="space-y-1.5">
                    {column.histogram.labels.map((lbl, idx) => {
                      const cnt = column.histogram.counts[idx] ?? 0;
                      const pct =
                        healthReport.row_count > 0
                          ? (cnt / healthReport.row_count) * 100
                          : 0;
                      return (
                        <div key={idx} className="text-[11px]">
                          <div className="flex justify-between font-mono-tabular">
                            <span className="truncate max-w-[150px] text-[#22211E]">
                              {lbl}
                            </span>
                            <span className="text-[#5C5952]">
                              {pct.toFixed(1)}%
                            </span>
                          </div>
                          <div className="h-1.5 bg-[#EBE8DE] rounded-[2px] overflow-hidden mt-0.5">
                            <div
                              className="h-full bg-[#22211E]"
                              style={{ width: `${Math.min(100, pct)}%` }}
                            />
                          </div>
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}

            {/* Health Alerts for Selected Column */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                Health Signals
              </div>
              {columnAlerts.length === 0 ? (
                <div className="flex items-center gap-1.5 text-[11px] text-[#15803D]">
                  <CheckCircle2 className="w-3.5 h-3.5" />
                  <span>No anomalies flagged</span>
                </div>
              ) : (
                columnAlerts.map((al, i) => (
                  <div
                    key={i}
                    className="p-2 rounded-[4px] border border-[#F2B5A7] bg-[#FDECE9] text-[11px] space-y-0.5"
                  >
                    <div className="flex items-center gap-1 font-semibold text-[#D63D22]">
                      <AlertTriangle className="w-3 h-3 shrink-0" />
                      <span>{al.code}</span>
                    </div>
                    <p className="text-[#22211E]">{al.message}</p>
                  </div>
                ))
              )}
            </div>

            <div className="p-2.5 rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] space-y-2">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952] flex items-center gap-1.5">
                <Wand2 className="w-3 h-3 text-[#D63D22]" />
                <span>Quick Actions</span>
              </div>
              <div className="grid grid-cols-2 gap-1.5 text-[11px]">
                {column.null_count > 0 && (
                  <button
                    type="button"
                    disabled={isExecutingPipeline}
                    onClick={() =>
                      void appendAndExecuteStep({
                        node_key: `impute_${column.name}_${Date.now().toString(36).slice(-3)}`,
                        category: "stateful_fit_transform",
                        op_name: "fill_missing",
                        label: `Impute ${column.name}`,
                        params: {
                          column: column.name,
                          strategy: column.logical_type === "numeric" ? "median" : "mode",
                          add_indicator: true,
                        },
                      })
                    }
                    className="rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] px-2 py-1 font-medium cursor-pointer"
                  >
                    Impute Nulls
                  </button>
                )}
                {column.logical_type === "numeric" && (
                  <button
                    type="button"
                    disabled={isExecutingPipeline}
                    onClick={() =>
                      void appendAndExecuteStep({
                        node_key: `scale_${column.name}_${Date.now().toString(36).slice(-3)}`,
                        category: "stateful_fit_transform",
                        op_name: "scale_numeric",
                        label: `RobustScale ${column.name}`,
                        params: { columns: [column.name], method: "robust" },
                      })
                    }
                    className="rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] px-2 py-1 font-medium cursor-pointer"
                  >
                    RobustScale
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => setActiveMode("visualise")}
                  className="rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] px-2 py-1 font-medium cursor-pointer"
                >
                  Plot Chart
                </button>
                <button
                  type="button"
                  onClick={() => setActiveMode("transform")}
                  className="rounded-[4px] bg-[#22211E] text-[#FBFAF6] px-2 py-1 font-medium cursor-pointer"
                >
                  Open Transform
                </button>
              </div>
            </div>
          </>
        )}
      </div>
    </aside>
  );
}
