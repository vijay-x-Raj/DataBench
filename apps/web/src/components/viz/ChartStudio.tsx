"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import { BarChart3, FilterX, RefreshCw } from "lucide-react";
import type { VizAggregateResponse, VizChartType } from "@workbench/ts-contracts";
import { fetchMosaicCube, fetchVizAggregate } from "@/lib/arrowClient";
import { useWorkbenchStore } from "@/stores/workbenchStore";

const SERIES_PALETTE = [
  "#D63D22",
  "#1F6FEB",
  "#15803D",
  "#B45309",
  "#6D28D9",
  "#0E7490",
];

function fmtTick(v: number): string {
  if (!Number.isFinite(v)) return "";
  if (Math.abs(v) >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`;
  if (Math.abs(v) >= 10_000) return `${(v / 1_000).toFixed(1)}k`;
  if (Math.abs(v) >= 100 || Number.isInteger(v)) return v.toFixed(0);
  return v.toFixed(2);
}

export function ChartStudio() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
    selectedColumns,
    activeFilters,
    setLastQueryMs,
    setGlobalFilter,
    removeGlobalFilter,
  } = useWorkbenchStore();

  const columns = healthReport?.columns ?? [];
  const numericCols = useMemo(
    () => columns.filter((c) => c.logical_type === "numeric"),
    [columns]
  );
  const catCols = useMemo(
    () =>
      columns.filter(
        (c) => c.logical_type === "categorical" || c.logical_type === "text"
      ),
    [columns]
  );
  // Exclude ID and high-cardinality columns (>90% unique) from default color / cross-filter cubes
  const cleanCatCols = useMemo(
    () =>
      catCols.filter(
        (c) => c.semantic_role !== "id" && (c.unique_pct ?? 0) <= 0.90
      ),
    [catCols]
  );
  const dtCols = useMemo(
    () => columns.filter((c) => c.logical_type === "datetime"),
    [columns]
  );

  const [chartType, setChartType] = useState<VizChartType>("bar");
  const [xCol, setXCol] = useState("");
  const [yCol, setYCol] = useState("");
  const [colorCol, setColorCol] = useState<string>("");
  const [barAgg, setBarAgg] = useState<"count" | "avg" | "sum" | "median">("count");
  const [corrMethod, setCorrMethod] = useState<"pearson" | "spearman">("pearson");
  const [selectedMultiCols, setSelectedMultiCols] = useState<string[]>([]);
  const [bins, setBins] = useState(24);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  const [result, setResult] = useState<VizAggregateResponse | null>(null);

  // Sync active dataset defaults & selectedColumns context
  useEffect(() => {
    if (columns.length === 0) return;

    // Default chartType to bar (count) whenever < 2 numeric columns
    if (numericCols.length < 2) {
      setChartType((prev) =>
        prev === "scatter" || prev === "heatmap_corr" || prev === "pairplot" || prev === "parallel_coords"
          ? "bar"
          : prev
      );
      setBarAgg((prev) => (numericCols.length === 0 ? "count" : prev));
    } else if (selectedColumns.length === 0) {
      setChartType((prev) => prev);
    }

    const selNumeric = selectedColumns.filter((s) =>
      numericCols.some((c) => c.name === s)
    );
    const selCat = selectedColumns.filter((s) =>
      catCols.some((c) => c.name === s)
    );

    if (selNumeric.length >= 2) {
      setChartType("scatter");
      setXCol(selNumeric[0]);
      setYCol(selNumeric[1]);
      setSelectedMultiCols(selNumeric.slice(0, 6));
    } else if (selNumeric.length === 1 && numericCols.length >= 1) {
      setXCol(selNumeric[0]);
      setYCol(numericCols.find((c) => c.name !== selNumeric[0])?.name ?? "");
    } else if (selCat.length === 1) {
      setChartType("bar");
      setBarAgg(numericCols.length > 0 ? "avg" : "count");
      setXCol(selCat[0]);
      setYCol(numericCols[0]?.name ?? "");
    } else {
      setXCol((prev) =>
        prev && columns.some((c) => c.name === prev)
          ? prev
          : numericCols.length >= 2
            ? numericCols[0].name
            : (cleanCatCols[0]?.name ?? catCols[0]?.name ?? columns[0].name)
      );
      setYCol((prev) =>
        prev && numericCols.some((c) => c.name === prev)
          ? prev
          : numericCols[1]?.name ?? numericCols[0]?.name ?? ""
      );
    }

    setColorCol((prev) =>
      prev && cleanCatCols.some((c) => c.name === prev)
        ? prev
        : (cleanCatCols[0]?.name ?? "")
    );
    setSelectedMultiCols((prev) => {
      const valid = prev.filter((p) => numericCols.some((c) => c.name === p));
      if (valid.length >= 2) return valid;
      return numericCols.slice(0, 4).map((c) => c.name);
    });
  }, [columns, numericCols, catCols, cleanCatCols, selectedColumns]);

  // Adjust X/Y defaults gracefully when switching between categorical/datetime/numeric chart types
  const handleChartTypeChange = (next: VizChartType) => {
    setChartType(next);
    if (next === "bar" || next === "boxplot" || next === "contingency") {
      if (catCols.length > 0 && !catCols.some((c) => c.name === xCol)) {
        setXCol(catCols[0].name);
      }
      if (next === "contingency" && catCols.length > 1) {
        setYCol(catCols[1].name);
      } else if (next !== "contingency" && numericCols.length > 0 && !numericCols.some((c) => c.name === yCol)) {
        setYCol(numericCols[0].name);
      }
    } else if (next === "timeseries") {
      if (dtCols.length > 0) setXCol(dtCols[0].name);
      if (numericCols.length > 0) setYCol(numericCols[0].name);
    } else if (next === "scatter" || next === "histogram" || next === "qq") {
      if (numericCols.length > 0 && !numericCols.some((c) => c.name === xCol)) {
        setXCol(numericCols[0].name);
      }
      if (next === "scatter" && numericCols.length > 1 && (!numericCols.some((c) => c.name === yCol) || yCol === xCol)) {
        setYCol(numericCols[1].name);
      }
    }
  };

  const toggleMultiCol = (name: string) => {
    setSelectedMultiCols((prev) => {
      if (prev.includes(name)) {
        if (prev.length <= 2) return prev;
        return prev.filter((c) => c !== name);
      }
      if (prev.length >= 6) return [...prev.slice(1), name];
      return [...prev, name];
    });
  };

  const [cubeViews, setCubeViews] = useState<
    Record<string, { key: string; count: number }[]>
  >({});
  const [cubeMs, setCubeMs] = useState<number | null>(null);

  const missingTypeReason = useMemo(() => {
    if (columns.length === 0) return null;
    if (chartType === "scatter" && numericCols.length < 2) {
      return "Scatter plots require at least 2 numeric columns. Cast numeric text columns in Transform or Right Inspector, or choose Grouped Bar (count).";
    }
    if ((chartType === "histogram" || chartType === "qq" || chartType === "boxplot") && numericCols.length === 0) {
      return "This chart requires at least 1 numeric column. Choose Grouped Bar (count) or Categorical Contingency instead.";
    }
    if (chartType === "timeseries" && (dtCols.length === 0 || numericCols.length === 0)) {
      return "Time-series plots require both a datetime column and a numeric column.";
    }
    if (chartType === "parallel_coords" && numericCols.length < 3) {
      return "Parallel Coordinates requires at least 3 numeric columns.";
    }
    if ((chartType === "heatmap_corr" || chartType === "pairplot") && numericCols.length < 2) {
      return "Matrix plots require at least 2 numeric columns.";
    }
    return null;
  }, [columns.length, chartType, numericCols.length, dtCols.length]);

  const runChart = useCallback(async (signal?: AbortSignal) => {
    if (!activeDatasetId || !healthReport) return;
    if (missingTypeReason) {
      setResult(null);
      setErr(null);
      setLoading(false);
      return;
    }
    setLoading(true);
    setErr(null);

    const effX =
      chartType === "bar" || chartType === "boxplot" || chartType === "contingency"
        ? (xCol || cleanCatCols[0]?.name || catCols[0]?.name || numericCols[0]?.name || "")
        : chartType === "timeseries"
          ? (xCol && dtCols.some((d) => d.name === xCol) ? xCol : dtCols[0]?.name || "")
          : (xCol && numericCols.some((n) => n.name === xCol) ? xCol : numericCols[0]?.name || "");

    const effY =
      chartType === "contingency"
        ? (yCol || cleanCatCols[1]?.name || catCols[1]?.name || catCols[0]?.name || "")
        : (yCol && numericCols.some((n) => n.name === yCol)
            ? yCol
            : numericCols[1]?.name ?? numericCols[0]?.name ?? "");

    const effColor = colorCol && cleanCatCols.some((c) => c.name === colorCol) ? colorCol : null;

    let encodings: Record<string, unknown> = {};
    if (chartType === "heatmap_corr") {
      encodings = { columns: selectedMultiCols, method: corrMethod };
    } else if (chartType === "pairplot") {
      encodings = {
        columns: selectedMultiCols.slice(0, 5),
        color: effColor ? { column: effColor } : {},
      };
    } else if (chartType === "parallel_coords") {
      encodings = {
        columns: selectedMultiCols.slice(0, 6),
        color: effColor ? { column: effColor } : {},
      };
    } else if (chartType === "boxplot") {
      encodings = { x: { column: effX || null }, y: { column: effY } };
    } else if (chartType === "bar") {
      encodings = {
        x: { column: effX },
        y: { column: barAgg !== "count" && effY ? effY : undefined, agg: effY ? barAgg : "count" },
        color: effColor && effColor !== effX ? { column: effColor } : {},
      };
    } else if (chartType === "scatter") {
      encodings = {
        x: { column: effX },
        y: { column: effY },
        color: effColor ? { column: effColor } : {},
      };
    } else if (chartType === "contingency" || chartType === "timeseries") {
      encodings = { x: { column: effX }, y: { column: effY } };
    } else {
      encodings = { x: { column: effX, bins } };
    }

    try {
      const res = await fetchVizAggregate(
        {
          dataset_id: activeDatasetId,
          pipeline_id: pipeline?.pipeline_id ?? null,
          node_key:
            activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
          branch: activeBranch,
          mode: computeMode,
          chart_type: chartType,
          encodings,
          filters: activeFilters,
        },
        signal
      );
      if (signal?.aborted) return;
      setResult(res);
      setLastQueryMs(res.query_ms);
    } catch (e) {
      if (e instanceof Error && e.name === "AbortError") return;
      setErr(e instanceof Error ? e.message : "Failed to render chart.");
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [
    activeDatasetId,
    healthReport,
    missingTypeReason,
    chartType,
    xCol,
    yCol,
    colorCol,
    barAgg,
    corrMethod,
    selectedMultiCols,
    bins,
    activeFilters,
    pipeline?.pipeline_id,
    activeNodeKey,
    activeBranch,
    computeMode,
    numericCols,
    catCols,
    cleanCatCols,
    dtCols,
    setLastQueryMs,
  ]);

  const activeEqBrush = useMemo(
    () => activeFilters.find((f) => f.op === "eq") ?? null,
    [activeFilters]
  );

  const runCube = useCallback(async (signal?: AbortSignal) => {
    if (!activeDatasetId || cleanCatCols.length === 0) {
      setCubeViews({});
      return;
    }
    const views = cleanCatCols.slice(0, 2).map((c) => ({
      view_id: c.name,
      group_by: [c.name],
    }));
    try {
      const res = await fetchMosaicCube(
        {
          dataset_id: activeDatasetId,
          pipeline_id: pipeline?.pipeline_id ?? null,
          node_key:
            activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
          branch: activeBranch,
          mode: computeMode,
          active_brush: activeEqBrush
            ? { column: activeEqBrush.column, values: [String(activeEqBrush.value)] }
            : null,
          views,
        },
        signal
      );
      if (signal?.aborted) return;
      setCubeViews(res.views);
      setCubeMs(res.query_ms);
    } catch {
      // optional cross-filter strip
    }
  }, [
    activeDatasetId,
    cleanCatCols,
    pipeline?.pipeline_id,
    activeNodeKey,
    activeBranch,
    computeMode,
    activeEqBrush,
  ]);

  useEffect(() => {
    const ac = new AbortController();
    const delayMs = chartType === "histogram" ? 100 : 0;
    const timer = window.setTimeout(() => {
      void runChart(ac.signal);
    }, delayMs);
    return () => {
      window.clearTimeout(timer);
      ac.abort();
    };
  }, [runChart, chartType]);

  useEffect(() => {
    const ac = new AbortController();
    void runCube(ac.signal);
    return () => ac.abort();
  }, [runCube]);

  if (!healthReport) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview to use the Visualise Chart Studio.
      </div>
    );
  }

  const isMultiFeatureMode =
    chartType === "heatmap_corr" ||
    chartType === "pairplot" ||
    chartType === "parallel_coords";

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC] overflow-y-auto">
      {/* Encoding Bar */}
      <div className="px-3.5 py-2.5 bg-[#EBE8DE] border-b border-[#C8C3B4] space-y-2 shrink-0">
        <div className="flex flex-wrap items-center justify-between gap-2.5">
          <div className="flex flex-wrap items-center gap-2 text-[11px]">
            <BarChart3 className="w-4 h-4 text-[#D63D22]" />
            <select
              aria-label="Chart type"
              value={chartType}
              onChange={(e) => handleChartTypeChange(e.target.value as VizChartType)}
              className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1 font-semibold text-[#22211E]"
            >
              <optgroup label="Feature-to-Feature (Numeric)">
                <option value="scatter">Scatter &amp; Regression / 2D Density (&gt;50k)</option>
                <option value="pairplot">Pairplot Matrix (SPLOM)</option>
                <option value="parallel_coords">Parallel Coordinates</option>
                <option value="heatmap_corr">Correlation Heatmap</option>
              </optgroup>
              <optgroup label="Feature-to-Feature (Categorical / Mixed)">
                <option value="bar">Grouped / Aggregated Bar (X vs Y)</option>
                <option value="boxplot">Box Plot by Group (Cat vs Num)</option>
                <option value="contingency">Categorical Contingency Matrix</option>
                <option value="timeseries">Time-Series Trend (Date vs Num)</option>
              </optgroup>
              <optgroup label="Univariate Diagnostics">
                <option value="histogram">Histogram</option>
                <option value="qq">Normal Q-Q Plot</option>
              </optgroup>
            </select>

            {!isMultiFeatureMode && (
              <label className="flex items-center gap-1">
                <span className="text-[#5C5952] font-semibold">X</span>
                <select
                  value={xCol}
                  onChange={(e) => setXCol(e.target.value)}
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                >
                  {(chartType === "bar" ||
                  chartType === "boxplot" ||
                  chartType === "contingency"
                    ? [...catCols, ...numericCols]
                    : chartType === "timeseries"
                      ? [...dtCols, ...columns]
                      : numericCols
                  ).map((c) => (
                    <option key={c.name} value={c.name}>
                      {c.name} ({c.logical_type})
                    </option>
                  ))}
                </select>
              </label>
            )}

            {(chartType === "scatter" ||
              chartType === "boxplot" ||
              chartType === "contingency" ||
              chartType === "timeseries" ||
              (chartType === "bar" && barAgg !== "count")) && (
              <label className="flex items-center gap-1">
                <span className="text-[#5C5952] font-semibold">Y</span>
                <select
                  value={yCol}
                  onChange={(e) => setYCol(e.target.value)}
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                >
                  {(chartType === "contingency"
                    ? [...catCols, ...columns]
                    : numericCols
                  ).map((c) => (
                    <option key={c.name} value={c.name}>
                      {c.name}
                    </option>
                  ))}
                </select>
              </label>
            )}

            {chartType === "bar" && (
              <label className="flex items-center gap-1">
                <span className="text-[#5C5952] font-semibold">Agg</span>
                <select
                  value={barAgg}
                  onChange={(e) =>
                    setBarAgg(e.target.value as "count" | "avg" | "sum" | "median")
                  }
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                >
                  <option value="avg">avg(Y)</option>
                  <option value="median">median(Y)</option>
                  <option value="sum">sum(Y)</option>
                  <option value="count">count</option>
                </select>
              </label>
            )}

            {(chartType === "scatter" ||
              chartType === "bar" ||
              chartType === "pairplot" ||
              chartType === "parallel_coords") &&
              catCols.length > 0 && (
                <label className="flex items-center gap-1">
                  <span className="text-[#5C5952] font-semibold">Color</span>
                  <select
                    value={colorCol}
                    onChange={(e) => setColorCol(e.target.value)}
                    className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                  >
                    <option value="">None</option>
                    {catCols.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name}
                      </option>
                    ))}
                  </select>
                </label>
              )}

            {chartType === "heatmap_corr" && (
              <label className="flex items-center gap-1">
                <span className="text-[#5C5952] font-semibold">Method</span>
                <select
                  value={corrMethod}
                  onChange={(e) =>
                    setCorrMethod(e.target.value as "pearson" | "spearman")
                  }
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                >
                  <option value="pearson">Pearson r</option>
                  <option value="spearman">Spearman rho</option>
                </select>
              </label>
            )}

            {chartType === "histogram" && (
              <label className="flex items-center gap-1.5">
                <span className="text-[#5C5952]">Bins: {bins}</span>
                <input
                  type="range"
                  min={8}
                  max={48}
                  value={bins}
                  onChange={(e) => setBins(Number(e.target.value))}
                  className="w-24 accent-[#D63D22]"
                />
              </label>
            )}

            {activeEqBrush && (
              <button
                type="button"
                onClick={() => removeGlobalFilter(activeEqBrush.column, activeEqBrush.op)}
                className="inline-flex items-center gap-1 px-2 py-1 rounded-[4px] bg-[#FDECE9] border border-[#F2B5A7] text-[#991B1B] font-mono-tabular cursor-pointer"
              >
                <FilterX className="w-3 h-3" />
                <span>
                  {activeEqBrush.column} = {String(activeEqBrush.value)}
                </span>
              </button>
            )}
          </div>

          <div className="flex items-center gap-2 text-[11px] font-mono-tabular">
            {result && (
              <span
                className={`px-2 py-0.5 rounded-[4px] border ${
                  result.threshold_triggered
                    ? "bg-[#EBF3FE] border-[#BFDBFE] text-[#1F6FEB]"
                    : "bg-[#FBFAF6] border-[#C8C3B4] text-[#5C5952]"
                }`}
              >
                {result.render_strategy} · {result.total_points.toLocaleString()} pts ·{" "}
                {result.query_ms} ms
              </span>
            )}
            <button
              type="button"
              onClick={() => void runChart()}
              className="inline-flex items-center gap-1 rounded-[4px] bg-[#22211E] text-[#FBFAF6] px-2.5 py-1 cursor-pointer"
            >
              <RefreshCw className={`w-3 h-3 ${loading ? "animate-spin" : ""}`} />
              <span>Run</span>
            </button>
          </div>
        </div>

        {/* Multi-feature column selector chips for SPLOM, Corr Heatmap & Parallel Coords */}
        {isMultiFeatureMode && (
          <div className="flex flex-wrap items-center gap-1.5 pt-1 border-t border-[#D6D2C4] text-[10.5px] font-mono-tabular">
            <span className="text-[#5C5952] font-semibold uppercase mr-1">
              Features ({selectedMultiCols.length}):
            </span>
            {numericCols.map((c) => {
              const active = selectedMultiCols.includes(c.name);
              return (
                <button
                  key={c.name}
                  type="button"
                  onClick={() => toggleMultiCol(c.name)}
                  className={`px-2 py-0.5 rounded-[3px] border cursor-pointer transition-colors ${
                    active
                      ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                      : "bg-[#FBFAF6] text-[#5C5952] border-[#C8C3B4] hover:border-[#22211E]"
                  }`}
                >
                  {c.name}
                </button>
              );
            })}
          </div>
        )}
      </div>

      {/* Main Chart Canvas */}
      <div className="p-3 space-y-3">
        {err && (
          <div className="p-2.5 rounded-[4px] border border-[#D63D22] bg-[#FDECE9] text-[12px] text-[#D63D22]">
            {err}
          </div>
        )}

        <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-4 min-h-[340px]">
          {missingTypeReason ? (
            <div className="h-[280px] flex flex-col items-center justify-center gap-2 text-center px-6">
              <div className="text-[12.5px] font-semibold text-[#22211E]">
                Incompatible Column Types for {chartType}
              </div>
              <p className="text-[12px] text-[#5C5952] max-w-[440px]">
                {missingTypeReason}
              </p>
            </div>
          ) : !result ? (
            <div className="h-[280px] flex items-center justify-center text-[12px] text-[#5C5952]">
              Running DuckDB aggregation...
            </div>
          ) : result.chart_type === "histogram" ? (
            <HistogramView
              data={result.data as { column: string; edges: number[]; counts: number[] }}
            />
          ) : result.chart_type === "bar" ? (
            <BarView
              data={
                result.data as {
                  column: string;
                  color_column?: string;
                  series?: string[];
                  metric?: string;
                  items: {
                    label: string;
                    value: number;
                    breakdown?: Record<string, number>;
                  }[];
                }
              }
            />
          ) : result.chart_type === "scatter" ? (
            <ScatterOrDensityView result={result} />
          ) : result.chart_type === "heatmap_corr" ? (
            <CorrelationMatrixView
              data={
                result.data as {
                  columns: string[];
                  method?: string;
                  matrix: number[][];
                }
              }
            />
          ) : result.chart_type === "boxplot" ? (
            <BoxPlotView
              data={
                result.data as {
                  column: string;
                  group_by?: string | null;
                  groups: {
                    group: string;
                    count: number;
                    min: number;
                    p25: number;
                    p50: number;
                    p75: number;
                    max: number;
                    mean: number;
                  }[];
                }
              }
            />
          ) : result.chart_type === "contingency" ? (
            <ContingencyMatrixView
              data={
                result.data as {
                  x_column: string;
                  y_column: string;
                  x_categories: string[];
                  y_categories: string[];
                  matrix: number[][];
                  max_count: number;
                }
              }
            />
          ) : result.chart_type === "pairplot" ? (
            <PairplotMatrixView
              data={
                result.data as {
                  columns: string[];
                  color_column?: string | null;
                  categories: string[];
                  domains: Record<string, [number, number]>;
                  histograms: Record<string, number[]>;
                  correlations: Record<string, number | null>;
                  rows: Record<string, number | string | null>[];
                }
              }
            />
          ) : result.chart_type === "parallel_coords" ? (
            <ParallelCoordsView
              data={
                result.data as {
                  columns: string[];
                  color_column?: string | null;
                  categories: string[];
                  domains: Record<string, [number, number]>;
                  lines: { values: (number | null)[]; category: string | null }[];
                }
              }
            />
          ) : result.chart_type === "timeseries" ? (
            <TimeSeriesView
              data={
                result.data as {
                  x_column: string;
                  y_column: string;
                  interval: string;
                  series: {
                    ts: string;
                    count: number;
                    mean: number | null;
                    p25: number | null;
                    p50: number | null;
                    p75: number | null;
                  }[];
                }
              }
            />
          ) : (
            <QqView data={result.data as { column: string; points: [number, number][] }} />
          )}
        </div>

        {/* Mosaic Cross-Filter Strip */}
        {Object.keys(cubeViews).length > 0 && (
          <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3 space-y-2">
            <div className="flex items-center justify-between text-[11px]">
              <span className="font-semibold uppercase tracking-[0.06em] text-[#22211E]">
                Linked Mosaic Cross-Filter Cubes (Click any bar to filter active chart)
              </span>
              {cubeMs !== null && (
                <span className="font-mono-tabular text-[#5C5952]">{cubeMs} ms</span>
              )}
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              {Object.entries(cubeViews).map(([colName, items]) => {
                const maxC = Math.max(1, ...items.map((i) => i.count));
                return (
                  <div
                    key={colName}
                    className="p-2.5 rounded-[4px] border border-[#E2DFD5] bg-[#F5F3EC] space-y-1.5"
                  >
                    <div className="text-[11px] font-semibold font-mono-tabular text-[#22211E]">
                      {colName}
                    </div>
                    {items.slice(0, 6).map((item) => {
                      const active =
                        activeEqBrush?.column === colName &&
                        String(activeEqBrush.value) === item.key;
                      return (
                        <button
                          key={item.key}
                          type="button"
                          onClick={() => {
                            if (active) {
                              removeGlobalFilter(colName, "eq");
                            } else {
                              setGlobalFilter({
                                column: colName,
                                op: "eq",
                                value: item.key,
                              });
                            }
                          }}
                          className={`w-full text-left text-[10.5px] font-mono-tabular p-1 rounded-[3px] cursor-pointer transition-colors ${
                            active ? "bg-[#FDECE9] text-[#D63D22]" : "hover:bg-[#EBE8DE]"
                          }`}
                        >
                          <div className="flex justify-between">
                            <span className="truncate max-w-[160px]">{item.key}</span>
                            <span>{item.count.toLocaleString()}</span>
                          </div>
                          <div className="h-1.5 bg-[#DFDCD0] rounded-[2px] mt-0.5 overflow-hidden">
                            <div
                              className={`h-full ${active ? "bg-[#D63D22]" : "bg-[#22211E]"}`}
                              style={{ width: `${Math.round((item.count / maxC) * 100)}%` }}
                            />
                          </div>
                        </button>
                      );
                    })}
                  </div>
                );
              })}
            </div>
          </div>
        )}
      </div>
    </div>
  );
}

/* -------------------------------------------------------------------------
   Chart Renderers
------------------------------------------------------------------------- */

function HistogramView({
  data,
}: {
  data: { column: string; edges: number[]; counts: number[] };
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const maxC = Math.max(1, ...data.counts);
  return (
    <div className="space-y-2">
      <div className="flex items-center justify-between text-[12px] font-mono-tabular">
        <span className="font-semibold">Distribution · {data.column}</span>
        {hoverIdx !== null && (
          <span className="text-[#D63D22]">
            [{fmtTick(data.edges[hoverIdx])} – {fmtTick(data.edges[hoverIdx + 1])}] :{" "}
            {data.counts[hoverIdx]?.toLocaleString()} rows
          </span>
        )}
      </div>
      <div className="h-[240px] border-b border-[#22211E] flex items-end gap-1 pt-4">
        {data.counts.map((c, i) => (
          <div
            key={i}
            onMouseEnter={() => setHoverIdx(i)}
            onMouseLeave={() => setHoverIdx(null)}
            className="flex-1 bg-[#22211E] hover:bg-[#D63D22] rounded-t-[2px] transition-colors cursor-crosshair"
            style={{ height: `${Math.max(2, Math.round((c / maxC) * 100))}%` }}
          />
        ))}
      </div>
      <div className="flex justify-between text-[10px] font-mono-tabular text-[#5C5952]">
        <span>{fmtTick(data.edges[0] ?? 0)}</span>
        <span>{fmtTick(data.edges[Math.floor(data.edges.length / 2)] ?? 0)}</span>
        <span>{fmtTick(data.edges[data.edges.length - 1] ?? 0)}</span>
      </div>
    </div>
  );
}

function BarView({
  data,
}: {
  data: {
    column: string;
    color_column?: string;
    series?: string[];
    metric?: string;
    items: {
      label: string;
      value: number;
      breakdown?: Record<string, number>;
    }[];
  };
}) {
  const maxV = Math.max(1, ...data.items.map((i) => i.value));
  const hasSeries = Boolean(data.series && data.series.length > 0);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-tabular">
        <span className="font-semibold">
          {data.column} · {data.metric ?? "count"}
          {data.color_column ? ` (stacked by ${data.color_column})` : ""}
        </span>
        {hasSeries && (
          <div className="flex flex-wrap gap-2 text-[10px]">
            {data.series!.map((s, idx) => (
              <span key={s} className="inline-flex items-center gap-1">
                <span
                  className="w-2.5 h-2.5 rounded-[2px]"
                  style={{ backgroundColor: SERIES_PALETTE[idx % SERIES_PALETTE.length] }}
                />
                <span>{s}</span>
              </span>
            ))}
          </div>
        )}
      </div>

      <div className="space-y-2">
        {data.items.map((item) => (
          <div key={item.label} className="text-[11px] font-mono-tabular">
            <div className="flex justify-between">
              <span className="font-medium text-[#22211E]">{item.label}</span>
              <span className="text-[#5C5952]">{fmtTick(item.value)}</span>
            </div>
            <div className="h-3.5 bg-[#EBE8DE] rounded-[3px] mt-0.5 overflow-hidden flex">
              {hasSeries && item.breakdown ? (
                data.series!.map((s, idx) => {
                  const sv = item.breakdown![s] ?? 0;
                  const wPct = (sv / maxV) * 100;
                  return (
                    <div
                      key={s}
                      title={`${item.label} · ${s}: ${fmtTick(sv)}`}
                      style={{
                        width: `${wPct}%`,
                        backgroundColor: SERIES_PALETTE[idx % SERIES_PALETTE.length],
                      }}
                    />
                  );
                })
              ) : (
                <div
                  className="h-full bg-[#D63D22]"
                  style={{ width: `${Math.max(1, (item.value / maxV) * 100)}%` }}
                />
              )}
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

function ScatterOrDensityView({ result }: { result: VizAggregateResponse }) {
  const d = result.data as {
    x_column: string;
    y_column: string;
    color_column?: string | null;
    categories?: string[];
    x_domain: [number, number];
    y_domain: [number, number];
    points?: [number, number, string | null][];
    grid_size?: number;
    max_density?: number;
    cells?: [number, number, number][];
    regression?: {
      slope: number | null;
      intercept: number | null;
      r: number | null;
      r2?: number | null;
    };
  };

  const [hoverText, setHoverText] = useState<string | null>(null);
  const w = 680;
  const h = 290;
  const pad = { l: 56, r: 18, t: 16, b: 36 };
  const plotW = w - pad.l - pad.r;
  const plotH = h - pad.t - pad.b;

  const [x0, x1] = d.x_domain ?? [0, 1];
  const [y0, y1] = d.y_domain ?? [0, 1];
  const dx = Math.max(1e-9, x1 - x0);
  const dy = Math.max(1e-9, y1 - y0);

  const colorMap = new Map<string, string>();
  (d.categories ?? []).forEach((c, idx) =>
    colorMap.set(c, SERIES_PALETTE[idx % SERIES_PALETTE.length])
  );

  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => x0 + t * dx);
  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => y0 + t * dy);

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-tabular">
        <span className="font-semibold">
          {d.y_column} vs {d.x_column}{" "}
          {result.render_strategy === "binned_2d"
            ? "(2D Density Bins · >50k)"
            : d.color_column
              ? `(colored by ${d.color_column})`
              : ""}
        </span>
        <div className="flex items-center gap-3 text-[11px]">
          {hoverText && <span className="text-[#D63D22]">{hoverText}</span>}
          {d.regression?.r !== null && d.regression?.r !== undefined && (
            <span className="text-[#1F6FEB]">
              r = {d.regression.r} · R² = {d.regression.r2}
            </span>
          )}
        </div>
      </div>

      {d.categories && d.categories.length > 0 && result.render_strategy === "vector" && (
        <div className="flex flex-wrap gap-3 text-[10.5px] font-mono-tabular">
          {d.categories.map((cat) => (
            <span key={cat} className="inline-flex items-center gap-1.5">
              <span
                className="w-2.5 h-2.5 rounded-full"
                style={{ backgroundColor: colorMap.get(cat) ?? "#22211E" }}
              />
              <span>{cat}</span>
            </span>
          ))}
        </div>
      )}

      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="w-full h-[290px] border border-[#E2DFD5] bg-[#F5F3EC] rounded-[4px]"
      >
        {/* Gridlines & Ticks */}
        {yTicks.map((tv, i) => {
          const py = pad.t + plotH - ((tv - y0) / dy) * plotH;
          return (
            <g key={`yt-${i}`}>
              <line x1={pad.l} y1={py} x2={pad.l + plotW} y2={py} stroke="#E2DFD5" />
              <text
                x={pad.l - 6}
                y={py + 3}
                textAnchor="end"
                fontSize="9.5"
                fill="#5C5952"
                fontFamily="monospace"
              >
                {fmtTick(tv)}
              </text>
            </g>
          );
        })}
        {xTicks.map((tv, i) => {
          const px = pad.l + ((tv - x0) / dx) * plotW;
          return (
            <g key={`xt-${i}`}>
              <line x1={px} y1={pad.t} x2={px} y2={pad.t + plotH} stroke="#E2DFD5" />
              <text
                x={px}
                y={pad.t + plotH + 14}
                textAnchor="middle"
                fontSize="9.5"
                fill="#5C5952"
                fontFamily="monospace"
              >
                {fmtTick(tv)}
              </text>
            </g>
          );
        })}

        {/* Axis Lines & Labels */}
        <line x1={pad.l} y1={pad.t} x2={pad.l} y2={pad.t + plotH} stroke="#22211E" />
        <line
          x1={pad.l}
          y1={pad.t + plotH}
          x2={pad.l + plotW}
          y2={pad.t + plotH}
          stroke="#22211E"
        />
        <text
          x={pad.l + plotW / 2}
          y={h - 6}
          textAnchor="middle"
          fontSize="10"
          fontWeight="600"
          fill="#22211E"
        >
          {d.x_column}
        </text>
        <text
          x={12}
          y={pad.t + plotH / 2}
          textAnchor="middle"
          fontSize="10"
          fontWeight="600"
          fill="#22211E"
          transform={`rotate(-90 12 ${pad.t + plotH / 2})`}
        >
          {d.y_column}
        </text>

        {/* Data Layer */}
        {result.render_strategy === "binned_2d" && d.cells && d.grid_size
          ? d.cells.map(([bx, by, cnt], idx) => {
              const cw = plotW / d.grid_size!;
              const ch = plotH / d.grid_size!;
              const alpha = Math.min(
                0.95,
                Math.max(0.14, Math.log1p(cnt) / Math.log1p(d.max_density ?? 1))
              );
              const binX = x0 + (bx / d.grid_size!) * dx;
              const binY = y0 + (by / d.grid_size!) * dy;
              return (
                <rect
                  key={idx}
                  x={pad.l + bx * cw}
                  y={pad.t + plotH - (by + 1) * ch}
                  width={cw + 0.5}
                  height={ch + 0.5}
                  fill={`rgba(214, 61, 34, ${alpha.toFixed(2)})`}
                  onMouseEnter={() =>
                    setHoverText(
                      `bin (${fmtTick(binX)}, ${fmtTick(binY)}): ${cnt.toLocaleString()} pts`
                    )
                  }
                  onMouseLeave={() => setHoverText(null)}
                />
              );
            })
          : (d.points ?? []).map(([px, py, cat], idx) => {
              const fill = cat ? colorMap.get(cat) ?? "#5C5952" : "#22211E";
              return (
                <circle
                  key={idx}
                  cx={pad.l + ((px - x0) / dx) * plotW}
                  cy={pad.t + plotH - ((py - y0) / dy) * plotH}
                  r={2.2}
                  fill={fill}
                  fillOpacity={0.62}
                  onMouseEnter={() =>
                    setHoverText(
                      `(${fmtTick(px)}, ${fmtTick(py)})${cat ? ` · ${cat}` : ""}`
                    )
                  }
                  onMouseLeave={() => setHoverText(null)}
                />
              );
            })}

        {/* OLS Regression Trendline */}
        {d.regression?.slope !== null &&
          d.regression?.slope !== undefined &&
          d.regression?.intercept !== null &&
          d.regression?.intercept !== undefined && (
            <line
              x1={pad.l}
              y1={Math.max(
                pad.t,
                Math.min(
                  pad.t + plotH,
                  pad.t +
                    plotH -
                    ((d.regression.slope * x0 + d.regression.intercept - y0) / dy) *
                      plotH
                )
              )}
              x2={pad.l + plotW}
              y2={Math.max(
                pad.t,
                Math.min(
                  pad.t + plotH,
                  pad.t +
                    plotH -
                    ((d.regression.slope * x1 + d.regression.intercept - y0) / dy) *
                      plotH
                )
              )}
              stroke="#1F6FEB"
              strokeWidth={2}
            />
          )}
      </svg>
    </div>
  );
}

function CorrelationMatrixView({
  data,
}: {
  data: { columns: string[]; method?: string; matrix: number[][] };
}) {
  return (
    <div className="space-y-2 overflow-x-auto">
      <div className="text-[12px] font-semibold font-mono-tabular">
        {data.method === "spearman" ? "Spearman Rank" : "Pearson"} Correlation Matrix
      </div>
      <table className="border-collapse text-[11px] font-mono-tabular">
        <thead>
          <tr>
            <th className="p-1.5" />
            {data.columns.map((c) => (
              <th key={c} className="p-1.5 text-left max-w-[100px] truncate">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {data.columns.map((rowCol, i) => (
            <tr key={rowCol}>
              <td className="p-1.5 font-semibold pr-3">{rowCol}</td>
              {data.matrix[i].map((val, j) => {
                const intensity = Math.min(0.88, Math.abs(val) * 0.88);
                const bg =
                  val >= 0
                    ? `rgba(214, 61, 34, ${intensity.toFixed(2)})`
                    : `rgba(31, 111, 235, ${intensity.toFixed(2)})`;
                return (
                  <td
                    key={j}
                    style={{
                      backgroundColor: bg,
                      color: Math.abs(val) > 0.5 ? "#FBFAF6" : "#22211E",
                    }}
                    className="p-2 border border-[#E2DFD5] text-center min-w-[66px]"
                  >
                    {val.toFixed(2)}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function BoxPlotView({
  data,
}: {
  data: {
    column: string;
    group_by?: string | null;
    groups: {
      group: string;
      count: number;
      min: number;
      p25: number;
      p50: number;
      p75: number;
      max: number;
      mean: number;
    }[];
  };
}) {
  const gMin = Math.min(...data.groups.map((g) => g.min ?? 0));
  const gMax = Math.max(...data.groups.map((g) => g.max ?? 1));
  const span = Math.max(1e-9, gMax - gMin);
  const pct = (v: number) => ((v - gMin) / span) * 100;

  return (
    <div className="space-y-3">
      <div className="flex justify-between text-[12px] font-mono-tabular">
        <span className="font-semibold">
          {data.column} across {data.group_by ?? "all"}
        </span>
        <span className="text-[#5C5952]">
          range [{fmtTick(gMin)} – {fmtTick(gMax)}]
        </span>
      </div>
      <div className="space-y-2.5">
        {data.groups.map((g) => (
          <div
            key={g.group}
            className="grid grid-cols-[130px_1fr_140px] items-center gap-3 text-[11px] font-mono-tabular"
          >
            <span className="truncate font-semibold" title={g.group}>
              {g.group} ({g.count.toLocaleString()})
            </span>
            <div className="relative h-6 bg-[#F5F3EC] border border-[#E2DFD5] rounded-[3px]">
              <div
                className="absolute top-1/2 -translate-y-1/2 h-px bg-[#22211E]"
                style={{
                  left: `${pct(g.min)}%`,
                  width: `${Math.max(1, pct(g.max) - pct(g.min))}%`,
                }}
              />
              <div
                className="absolute top-1 bottom-1 bg-[#FDECE9] border border-[#D63D22]"
                style={{
                  left: `${pct(g.p25)}%`,
                  width: `${Math.max(2, pct(g.p75) - pct(g.p25))}%`,
                }}
              />
              <div
                className="absolute top-0.5 bottom-0.5 w-0.5 bg-[#D63D22]"
                style={{ left: `${pct(g.p50)}%` }}
              />
            </div>
            <span className="text-right text-[#5C5952]">
              med {fmtTick(g.p50)} · avg {fmtTick(g.mean)}
            </span>
          </div>
        ))}
      </div>
    </div>
  );
}

function ContingencyMatrixView({
  data,
}: {
  data: {
    x_column: string;
    y_column: string;
    x_categories: string[];
    y_categories: string[];
    matrix: number[][];
    max_count: number;
  };
}) {
  return (
    <div className="space-y-2 overflow-x-auto">
      <div className="text-[12px] font-semibold font-mono-tabular">
        Categorical Contingency Matrix: {data.y_column} (rows) vs {data.x_column} (cols)
      </div>
      <table className="border-collapse text-[11px] font-mono-tabular">
        <thead>
          <tr>
            <th className="p-1.5 text-left text-[#5C5952]">{data.y_column} \ {data.x_column}</th>
            {data.x_categories.map((xc) => (
              <th key={xc} className="p-2 text-center border border-[#E2DFD5] bg-[#EBE8DE]">
                {xc}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {data.y_categories.map((yc, rIdx) => (
            <tr key={yc}>
              <td className="p-2 font-semibold border border-[#E2DFD5] bg-[#EBE8DE]">
                {yc}
              </td>
              {data.matrix[rIdx].map((cnt, cIdx) => {
                const alpha = Math.max(0.06, Math.min(0.88, cnt / Math.max(1, data.max_count)));
                return (
                  <td
                    key={cIdx}
                    style={{
                      backgroundColor: `rgba(31, 111, 235, ${alpha.toFixed(2)})`,
                      color: alpha > 0.52 ? "#FBFAF6" : "#22211E",
                    }}
                    className="p-2 border border-[#E2DFD5] text-center min-w-[74px]"
                  >
                    {cnt.toLocaleString()}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function PairplotMatrixView({
  data,
}: {
  data: {
    columns: string[];
    color_column?: string | null;
    categories: string[];
    domains: Record<string, [number, number]>;
    histograms: Record<string, number[]>;
    correlations: Record<string, number | null>;
    rows: Record<string, number | string | null>[];
  };
}) {
  const n = data.columns.length;
  const colorMap = new Map<string, string>();
  data.categories.forEach((c, idx) =>
    colorMap.set(c, SERIES_PALETTE[idx % SERIES_PALETTE.length])
  );

  return (
    <div className="space-y-2.5 overflow-x-auto">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-tabular">
        <span className="font-semibold">
          Pairplot Matrix ({n}x{n}) {data.color_column ? `· colored by ${data.color_column}` : ""}
        </span>
        {data.categories.length > 0 && (
          <div className="flex flex-wrap gap-2.5 text-[10.5px]">
            {data.categories.map((cat) => (
              <span key={cat} className="inline-flex items-center gap-1">
                <span
                  className="w-2.5 h-2.5 rounded-full"
                  style={{ backgroundColor: colorMap.get(cat) ?? "#22211E" }}
                />
                <span>{cat}</span>
              </span>
            ))}
          </div>
        )}
      </div>

      <div
        className="grid gap-1.5"
        style={{ gridTemplateColumns: `repeat(${n}, minmax(120px, 1fr))` }}
      >
        {data.columns.map((rowCol, rIdx) =>
          data.columns.map((colCol, cIdx) => {
            if (rIdx === cIdx) {
              const hist = data.histograms[rowCol] ?? [];
              const maxH = Math.max(1, ...hist);
              return (
                <div
                  key={`${rIdx}-${cIdx}`}
                  className="h-[116px] rounded-[4px] border border-[#C8C3B4] bg-[#F5F3EC] p-2 flex flex-col justify-between"
                >
                  <div className="text-[10px] font-mono-tabular font-semibold truncate">
                    {rowCol}
                  </div>
                  <div className="h-[72px] flex items-end gap-[2px] border-b border-[#22211E]">
                    {hist.map((cnt, bi) => (
                      <div
                        key={bi}
                        className="flex-1 bg-[#22211E] rounded-t-[1px]"
                        style={{ height: `${Math.max(4, (cnt / maxH) * 100)}%` }}
                      />
                    ))}
                  </div>
                </div>
              );
            }

            if (rIdx < cIdx) {
              const rVal = data.correlations[`${rIdx}_${cIdx}`];
              const absR = Math.abs(rVal ?? 0);
              return (
                <div
                  key={`${rIdx}-${cIdx}`}
                  className="h-[116px] rounded-[4px] border border-[#E2DFD5] bg-[#FBFAF6] p-2 flex flex-col items-center justify-center font-mono-tabular"
                >
                  <span className="text-[9.5px] text-[#5C5952] truncate max-w-full">
                    {rowCol} × {colCol}
                  </span>
                  <span
                    className={`text-[15px] font-semibold mt-1 ${
                      absR >= 0.5 ? "text-[#D63D22]" : "text-[#22211E]"
                    }`}
                  >
                    r = {rVal !== null && rVal !== undefined ? rVal.toFixed(2) : "—"}
                  </span>
                </div>
              );
            }

            const [x0, x1] = data.domains[colCol] ?? [0, 1];
            const [y0, y1] = data.domains[rowCol] ?? [0, 1];
            return (
              <svg
                key={`${rIdx}-${cIdx}`}
                viewBox="0 0 120 116"
                className="w-full h-[116px] rounded-[4px] border border-[#E2DFD5] bg-[#F5F3EC]"
              >
                {data.rows.slice(0, 260).map((row, pIdx) => {
                  const xv = Number(row[colCol] ?? 0);
                  const yv = Number(row[rowCol] ?? 0);
                  const cat = row.__color ? String(row.__color) : null;
                  return (
                    <circle
                      key={pIdx}
                      cx={8 + ((xv - x0) / Math.max(1e-9, x1 - x0)) * 104}
                      cy={108 - ((yv - y0) / Math.max(1e-9, y1 - y0)) * 100}
                      r={1.6}
                      fill={cat ? colorMap.get(cat) ?? "#5C5952" : "#22211E"}
                      fillOpacity={0.55}
                    />
                  );
                })}
              </svg>
            );
          })
        )}
      </div>
    </div>
  );
}

function ParallelCoordsView({
  data,
}: {
  data: {
    columns: string[];
    color_column?: string | null;
    categories: string[];
    domains: Record<string, [number, number]>;
    lines: { values: (number | null)[]; category: string | null }[];
  };
}) {
  const w = 680;
  const h = 260;
  const padX = 48;
  const padY = 28;
  const n = data.columns.length;
  const stepX = (w - padX * 2) / Math.max(1, n - 1);

  const colorMap = new Map<string, string>();
  data.categories.forEach((c, idx) =>
    colorMap.set(c, SERIES_PALETTE[idx % SERIES_PALETTE.length])
  );

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-tabular">
        <span className="font-semibold">
          Parallel Coordinates ({data.columns.length} features)
          {data.color_column ? ` · ${data.color_column}` : ""}
        </span>
        {data.categories.length > 0 && (
          <div className="flex flex-wrap gap-2.5 text-[10.5px]">
            {data.categories.map((c) => (
              <span key={c} className="inline-flex items-center gap-1">
                <span
                  className="w-2.5 h-2.5 rounded-[2px]"
                  style={{ backgroundColor: colorMap.get(c) ?? "#22211E" }}
                />
                <span>{c}</span>
              </span>
            ))}
          </div>
        )}
      </div>

      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="w-full h-[260px] border border-[#E2DFD5] bg-[#F5F3EC] rounded-[4px]"
      >
        {data.lines.map((line, idx) => {
          const pts = line.values
            .map((v, axIdx) => {
              if (v === null) return null;
              const [lo, hi] = data.domains[data.columns[axIdx]] ?? [0, 1];
              const x = padX + axIdx * stepX;
              const y = h - padY - ((v - lo) / Math.max(1e-9, hi - lo)) * (h - padY * 2);
              return `${x.toFixed(1)},${y.toFixed(1)}`;
            })
            .filter(Boolean)
            .join(" ");
          const stroke = line.category ? colorMap.get(line.category) ?? "#5C5952" : "#22211E";
          return (
            <polyline
              key={idx}
              fill="none"
              stroke={stroke}
              strokeOpacity={0.28}
              strokeWidth={1.1}
              points={pts}
            />
          );
        })}

        {data.columns.map((cname, idx) => {
          const x = padX + idx * stepX;
          const [lo, hi] = data.domains[cname] ?? [0, 1];
          return (
            <g key={cname}>
              <line x1={x} y1={padY} x2={x} y2={h - padY} stroke="#22211E" strokeWidth={1.5} />
              <text x={x} y={14} textAnchor="middle" fontSize="10" fontWeight="600" fill="#22211E">
                {cname}
              </text>
              <text x={x + 4} y={padY + 6} fontSize="9" fill="#5C5952" fontFamily="monospace">
                {fmtTick(hi)}
              </text>
              <text x={x + 4} y={h - padY - 2} fontSize="9" fill="#5C5952" fontFamily="monospace">
                {fmtTick(lo)}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

function TimeSeriesView({
  data,
}: {
  data: {
    x_column: string;
    y_column: string;
    interval: string;
    series: {
      ts: string;
      count: number;
      mean: number | null;
      p25: number | null;
      p50: number | null;
      p75: number | null;
    }[];
  };
}) {
  const valid = data.series.filter((s) => s.mean !== null);
  const w = 680;
  const h = 260;
  const pad = { l: 54, r: 16, t: 16, b: 32 };
  const plotW = w - pad.l - pad.r;
  const plotH = h - pad.t - pad.b;

  const vals = valid.flatMap((s) => [s.p25 ?? s.mean!, s.p75 ?? s.mean!]);
  const y0 = Math.min(...vals, 0);
  const y1 = Math.max(...vals, 1);
  const dy = Math.max(1e-9, y1 - y0);

  const meanPts = valid
    .map((s, i) => {
      const x = pad.l + (i / Math.max(1, valid.length - 1)) * plotW;
      const y = pad.t + plotH - (((s.mean ?? 0) - y0) / dy) * plotH;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");

  return (
    <div className="space-y-2">
      <div className="flex justify-between text-[12px] font-mono-tabular">
        <span className="font-semibold">
          {data.y_column} over {data.x_column} ({data.interval} buckets)
        </span>
        <span className="text-[#5C5952]">{valid.length} intervals</span>
      </div>

      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="w-full h-[260px] border border-[#E2DFD5] bg-[#F5F3EC] rounded-[4px]"
      >
        <line x1={pad.l} y1={pad.t} x2={pad.l} y2={pad.t + plotH} stroke="#22211E" />
        <line
          x1={pad.l}
          y1={pad.t + plotH}
          x2={pad.l + plotW}
          y2={pad.t + plotH}
          stroke="#22211E"
        />
        <text x={pad.l - 6} y={pad.t + 8} textAnchor="end" fontSize="9.5" fill="#5C5952" fontFamily="monospace">
          {fmtTick(y1)}
        </text>
        <text x={pad.l - 6} y={pad.t + plotH} textAnchor="end" fontSize="9.5" fill="#5C5952" fontFamily="monospace">
          {fmtTick(y0)}
        </text>
        {valid.length > 0 && (
          <>
            <text x={pad.l} y={h - 8} fontSize="9.5" fill="#5C5952" fontFamily="monospace">
              {valid[0].ts.slice(0, 10)}
            </text>
            <text x={pad.l + plotW} y={h - 8} textAnchor="end" fontSize="9.5" fill="#5C5952" fontFamily="monospace">
              {valid[valid.length - 1].ts.slice(0, 10)}
            </text>
          </>
        )}
        <polyline fill="none" stroke="#D63D22" strokeWidth={2} points={meanPts} />
      </svg>
    </div>
  );
}

function QqView({
  data,
}: {
  data: { column: string; points: [number, number][] };
}) {
  const xs = data.points.map((p) => p[0]);
  const ys = data.points.map((p) => p[1]);
  const x0 = Math.min(...xs, -3);
  const x1 = Math.max(...xs, 3);
  const y0 = Math.min(...ys, 0);
  const y1 = Math.max(...ys, 1);
  const w = 600;
  const h = 240;

  return (
    <div className="space-y-2">
      <div className="text-[12px] font-semibold font-mono-tabular">
        Normal Q-Q Plot · {data.column}
      </div>
      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="w-full h-[240px] border border-[#E2DFD5] bg-[#F5F3EC] rounded-[4px]"
      >
        <line x1={40} y1={h - 24} x2={w - 20} y2={16} stroke="#1F6FEB" strokeDasharray="4 4" />
        {data.points.map(([tx, ey], idx) => (
          <circle
            key={idx}
            cx={40 + ((tx - x0) / Math.max(1e-9, x1 - x0)) * (w - 60)}
            cy={h - 24 - ((ey - y0) / Math.max(1e-9, y1 - y0)) * (h - 40)}
            r={3}
            fill="#D63D22"
          />
        ))}
      </svg>
    </div>
  );
}
