"use client";

import React from "react";
import { AlertTriangle } from "lucide-react";
import type { ColumnProfile, HealthAlert } from "@workbench/ts-contracts";
import { useWorkbenchStore } from "@/stores/workbenchStore";

function formatCompact(val: number | string | null): string {
  if (val === null || val === undefined) return "—";
  if (typeof val === "string") return val.slice(0, 12);
  if (Math.abs(val) >= 1_000_000) return `${(val / 1_000_000).toFixed(1)}M`;
  if (Math.abs(val) >= 10_000) return `${(val / 1_000).toFixed(1)}k`;
  if (Number.isInteger(val)) return val.toLocaleString();
  return val.toFixed(2);
}

interface ColumnCardProps {
  col: ColumnProfile;
  alerts: HealthAlert[];
  selected: boolean;
  onSelect: () => void;
}

function ColumnCard({ col, alerts, selected, onSelect }: ColumnCardProps) {
  const maxCount = Math.max(1, ...col.histogram.counts);
  const topAlert = alerts[0];

  return (
    <button
      type="button"
      onClick={onSelect}
      className={`w-[238px] shrink-0 text-left p-2.5 rounded-[5px] border flex flex-col justify-between gap-1.5 cursor-pointer transition-colors ${
        selected
          ? "bg-[#FDF7F5] border-[#D63D22]"
          : "bg-[#FBFAF6] border-[#C8C3B4] hover:border-[#22211E]"
      }`}
    >
      {/* Header */}
      <div className="flex items-start justify-between gap-1.5">
        <div className="min-w-0">
          <div className="text-[12px] font-semibold text-[#22211E] truncate">
            {col.name}
          </div>
          <div className="text-[10px] font-mono-tabular text-[#5C5952] flex items-center gap-1">
            <span>{col.logical_type}</span>
            <span>·</span>
            <span>{col.physical_type}</span>
          </div>
        </div>

        {topAlert ? (
          <span
            title={topAlert.message}
            className="shrink-0 inline-flex items-center gap-1 px-1.5 py-0.5 rounded-[3px] text-[10px] font-mono-tabular font-semibold bg-[#FDECE9] text-[#D63D22] border border-[#F2B5A7]"
          >
            <AlertTriangle className="w-2.5 h-2.5" />
            {topAlert.code === "HIGH_SKEWNESS"
              ? `SKEW ${topAlert.metric}`
              : topAlert.code === "HIGH_MISSINGNESS"
                ? `MISS ${topAlert.metric}%`
                : topAlert.code === "HIGH_CARDINALITY"
                  ? `UNIQ ${topAlert.metric}%`
                  : "CONST"}
          </span>
        ) : (
          <span className="shrink-0 px-1.5 py-0.5 rounded-[3px] text-[10px] font-mono-tabular text-[#5C5952] bg-[#EBE8DE] border border-[#D6D2C4]">
            OK
          </span>
        )}
      </div>

      {/* Bertin Proportional Histogram / Top Categories */}
      <div
        className="h-[54px] border-b border-[#8C877A] flex items-end gap-[2px] pt-1"
        aria-label={`Distribution for ${col.name}`}
      >
        {col.histogram.counts.length === 0 ? (
          <div className="w-full h-full flex items-center justify-center text-[10px] font-mono-tabular text-[#69655C]">
            No non-null values
          </div>
        ) : (
          col.histogram.counts.map((cnt, idx) => {
            const pct = Math.max(4, Math.round((cnt / maxCount) * 100));
            const label =
              col.histogram.kind === "numeric" && col.histogram.edges
                ? `[${formatCompact(col.histogram.edges[idx])} – ${formatCompact(
                    col.histogram.edges[idx + 1] ?? col.histogram.edges[idx]
                  )}]: ${cnt.toLocaleString()}`
                : `${col.histogram.labels?.[idx] ?? idx}: ${cnt.toLocaleString()}`;
            return (
              <div
                key={idx}
                title={label}
                className={`flex-1 rounded-t-[1.5px] transition-colors ${
                  selected ? "bg-[#D63D22]" : "bg-[#2C2A26]"
                }`}
                style={{ height: `${pct}%` }}
              />
            );
          })
        )}
      </div>

      {/* Aligned 2x2 Metrics Grid */}
      <div className="grid grid-cols-2 gap-x-4 gap-y-0.5 text-[10px] font-mono-tabular text-[#5C5952]">
        <div className="flex justify-between gap-1">
          <span>miss</span>
          <span
            className={
              col.null_pct >= 0.3
                ? "text-[#D63D22] font-semibold"
                : "text-[#22211E]"
            }
          >
            {(col.null_pct * 100).toFixed(1)}%
          </span>
        </div>
        <div className="flex justify-between gap-1">
          <span>uniq</span>
          <span className="text-[#22211E]">
            {(col.unique_pct * 100).toFixed(1)}%
          </span>
        </div>
        <div className="flex justify-between gap-1">
          <span>min</span>
          <span className="text-[#22211E] truncate max-w-[66px] text-right">
            {col.logical_type === "numeric"
              ? formatCompact(col.quantiles.min)
              : (col.min_display?.slice(0, 10) ?? "—")}
          </span>
        </div>
        <div className="flex justify-between gap-1">
          <span>{col.quantiles.p50 !== null ? "p50" : "max"}</span>
          <span className="text-[#22211E] truncate max-w-[66px] text-right">
            {col.quantiles.p50 !== null
              ? formatCompact(col.quantiles.p50)
              : col.logical_type === "numeric"
                ? formatCompact(col.quantiles.max)
                : (col.max_display?.slice(0, 10) ?? "—")}
          </span>
        </div>
      </div>
    </button>
  );
}

export function ColumnProfileCards() {
  const { healthReport, selectedColumn, setSelectedColumn } =
    useWorkbenchStore();

  if (!healthReport) return null;

  return (
    <div className="h-full flex flex-col bg-[#F5F3EC] min-h-0 min-w-0 overflow-hidden">
      <div className="px-3.5 py-1.5 bg-[#EBE8DE] border-b border-[#C8C3B4] flex items-center justify-between gap-2 text-[11px] shrink-0">
        <div className="flex items-center gap-2.5 min-w-0">
          <span className="font-semibold uppercase tracking-[0.07em] text-[#22211E] whitespace-nowrap">
            Column Profiles
          </span>
          <span className="font-mono-tabular text-[#5C5952] truncate">
            {healthReport.row_count.toLocaleString()} rows ·{" "}
            {healthReport.column_count} cols · {healthReport.ingest_ms} ms
          </span>
        </div>
        <div className="font-mono-tabular text-[#5C5952] shrink-0 whitespace-nowrap">
          {healthReport.alerts.length > 0 ? (
            <span className="px-2 py-0.5 rounded-[3px] bg-[#FDECE9] border border-[#F2B5A7] text-[#D63D22] font-semibold">
              {healthReport.alerts.length} alerts
            </span>
          ) : (
            <span>0 alerts</span>
          )}
        </div>
      </div>

      <div className="flex-1 overflow-x-auto overflow-y-hidden min-h-0">
        <div className="inline-flex min-w-full h-full items-stretch gap-2.5 px-2.5 py-2">
          {healthReport.columns.map((col) => {
            const colAlerts = healthReport.alerts.filter(
              (a) => a.column === col.name
            );
            return (
              <ColumnCard
                key={col.name}
                col={col}
                alerts={colAlerts}
                selected={selectedColumn === col.name}
                onSelect={() => setSelectedColumn(col.name)}
              />
            );
          })}
        </div>
      </div>
    </div>
  );
}
