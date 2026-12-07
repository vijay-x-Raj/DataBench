"use client";

import React, { useEffect, useMemo, useState } from "react";
import { AlertTriangle, Ban, CheckCircle2, RotateCcw, Wand2, X } from "lucide-react";
import type {
  LogicalType,
  SemanticRole,
  SentinelCastTarget,
  SentinelPreviewResponse,
  SentinelPreviewTokenMatch,
} from "@workbench/ts-contracts";
import { fetchSentinelPreview } from "@/lib/arrowClient";
import { SentinelTokenInput } from "@/components/transform/SentinelTokenInput";
import { useWorkbenchStore } from "@/stores/workbenchStore";

function fmtNum(val: number | string | null | undefined): string {
  if (val === null || val === undefined) return "—";
  if (typeof val === "string") return val;
  if (Number.isInteger(val)) return val.toLocaleString();
  return val.toFixed(4);
}

export function RightInspector() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
    selectedColumn,
    setSelectedColumn,
    setActiveMode,
    appendAndExecuteStep,
    revertSentinelNormalization,
    openTransformWithPreset,
    plotSelectedColumns,
    updateColumnSchema,
    dismissedSentinelCols,
    dismissSentinelWarning,
    isExecutingPipeline,
  } = useWorkbenchStore();

  const [customTokensMap, setCustomTokensMap] = useState<Record<string, string[]>>({});
  const [caseInsensitiveMap, setCaseInsensitiveMap] = useState<Record<string, boolean>>({});
  const [trimWhitespaceMap, setTrimWhitespaceMap] = useState<Record<string, boolean>>({});
  const [applyAllCols, setApplyAllCols] = useState(false);
  const [catAddIndicator, setCatAddIndicator] = useState(false);
  const [previewData, setPreviewData] = useState<SentinelPreviewResponse | null>(null);
  const [isPreviewLoading, setIsPreviewLoading] = useState(false);

  const column = useMemo(
    () =>
      healthReport?.columns.find((c) => c.name === selectedColumn) ?? null,
    [healthReport, selectedColumn]
  );

  const sentinelScopeKey = `${activeDatasetId ?? ""}:${column?.name ?? ""}`;
  const isSentinelDismissed = Boolean(
    activeDatasetId && column && dismissedSentinelCols[sentinelScopeKey]
  );

  const visibleAlerts = useMemo(() => {
    if (!healthReport) return [];
    return healthReport.alerts.filter((a) => {
      if (
        activeDatasetId &&
        a.column &&
        (a.code === "SUSPECTED_SENTINELS" || a.code === "POLLUTED_TYPE_SENTINELS") &&
        dismissedSentinelCols[`${activeDatasetId}:${a.column}`]
      ) {
        return false;
      }
      return true;
    });
  }, [healthReport, activeDatasetId, dismissedSentinelCols]);

  const columnAlerts = useMemo(() => {
    if (!column) return [];
    return visibleAlerts.filter((a) => a.column === column.name);
  }, [visibleAlerts, column]);

  const sentinels = useMemo(() => column?.suspected_sentinels ?? [], [column]);
  const detectedTokenSet = useMemo(
    () => new Set(sentinels.map((s) => s.token)),
    [sentinels]
  );

  const defaultTokensForCol = useMemo(
    () => sentinels.map((s) => s.token),
    [sentinels]
  );
  const activeCustomTokens = useMemo(
    () =>
      sentinelScopeKey in customTokensMap
        ? customTokensMap[sentinelScopeKey]
        : defaultTokensForCol,
    [customTokensMap, sentinelScopeKey, defaultTokensForCol]
  );

  const isStringLikeCol = column ? column.logical_type !== "numeric" : true;
  const caseInsensitive =
    sentinelScopeKey in caseInsensitiveMap
      ? caseInsensitiveMap[sentinelScopeKey]
      : isStringLikeCol;
  const trimWhitespace =
    sentinelScopeKey in trimWhitespaceMap
      ? trimWhitespaceMap[sentinelScopeKey]
      : isStringLikeCol;

  const setTokensForCol = (next: string[]) => {
    setCustomTokensMap((prev) => ({
      ...prev,
      [sentinelScopeKey]: next,
    }));
    if (activeDatasetId && column && isSentinelDismissed) {
      dismissSentinelWarning(activeDatasetId, column.name, false);
    }
  };

  const addTokenToCol = (tok: string) => {
    if (!activeCustomTokens.includes(tok)) {
      setTokensForCol([...activeCustomTokens, tok]);
    }
  };

  // Upstream active normalize_sentinels tokens for the selected column
  const activeRuleTokens = useMemo(() => {
    if (!pipeline || !column) return [];
    const seen = new Set<string>();
    const out: string[] = [];
    for (const node of pipeline.nodes) {
      if (node.is_disabled || node.op_name !== "normalize_sentinels") continue;
      const p = (node.params ?? {}) as Record<string, unknown>;
      const cols = Array.isArray(p.columns)
        ? p.columns.map(String)
        : p.column
          ? [String(p.column)]
          : [];
      if (!cols.includes(column.name)) continue;
      const toks = Array.isArray(p.tokens) ? p.tokens.map(String) : [];
      for (const t of toks) {
        if (!seen.has(t)) {
          seen.add(t);
          out.push(t);
        }
      }
    }
    return out;
  }, [pipeline, column]);

  // Debounced live sentinel match preview (~200ms) with AbortController
  useEffect(() => {
    if (!activeDatasetId || !column || !healthReport || activeCustomTokens.length === 0) {
      setPreviewData(null);
      setIsPreviewLoading(false);
      return;
    }

    const ctrl = new AbortController();
    const targetCols = applyAllCols
      ? healthReport.columns.map((c) => c.name)
      : [column.name];

    const timer = window.setTimeout(() => {
      setIsPreviewLoading(true);
      void fetchSentinelPreview(
        activeDatasetId,
        {
          pipeline_id: pipeline?.pipeline_id ?? null,
          node_key: activeNodeKey ?? null,
          branch: activeBranch,
          mode: computeMode === "sample_50k" ? "sample_50k" : "full",
          columns: targetCols,
          tokens: activeCustomTokens,
          case_insensitive: caseInsensitive,
          trim_whitespace: trimWhitespace,
        },
        ctrl.signal
      )
        .then((res) => {
          setPreviewData(res);
          setIsPreviewLoading(false);
        })
        .catch((err: unknown) => {
          if (err instanceof DOMException && err.name === "AbortError") return;
          setIsPreviewLoading(false);
        });
    }, 200);

    return () => {
      window.clearTimeout(timer);
      ctrl.abort();
    };
  }, [
    activeDatasetId,
    column,
    healthReport,
    activeCustomTokens,
    caseInsensitive,
    trimWhitespace,
    applyAllCols,
    pipeline?.pipeline_id,
    activeNodeKey,
    activeBranch,
    computeMode,
  ]);

  const previewSummary = useMemo(() => {
    if (!previewData || !column) {
      return {
        matchedRows: 0,
        matchedPct: 0,
        totalRows: healthReport?.row_count ?? 0,
        perToken: {} as Record<string, SentinelPreviewTokenMatch>,
      };
    }
    const perToken: Record<string, SentinelPreviewTokenMatch> = {};
    let totalMatched = 0;
    const entries = applyAllCols
      ? Object.values(previewData.columns)
      : previewData.columns[column.name]
        ? [previewData.columns[column.name]]
        : [];
    for (const colRes of entries) {
      totalMatched += colRes.matched_rows;
      for (const [tok, m] of Object.entries(colRes.per_token)) {
        const prev = perToken[tok] ?? { count: 0, pct: 0 };
        const nextCnt = prev.count + m.count;
        perToken[tok] = {
          count: nextCnt,
          pct:
            previewData.total_rows > 0
              ? Number((nextCnt / previewData.total_rows).toFixed(4))
              : 0,
        };
      }
    }
    const pct =
      previewData.total_rows > 0 ? (totalMatched / previewData.total_rows) * 100 : 0;
    return {
      matchedRows: totalMatched,
      matchedPct: pct,
      totalRows: previewData.total_rows,
      perToken,
    };
  }, [previewData, column, applyAllCols, healthReport?.row_count]);

  const runNormalizeSentinels = async (
    addIndicators: boolean,
    castTo: SentinelCastTarget
  ) => {
    if (!column || !healthReport || activeCustomTokens.length === 0) return;
    const targetCols = applyAllCols
      ? healthReport.columns.map((c) => c.name)
      : [column.name];
    const colLabel =
      targetCols.length > 1 ? `${targetCols.length} cols` : column.name;
    const typeLabel =
      castTo === "float64"
        ? "Float64"
        : castTo === "datetime"
          ? "Datetime"
          : "Null";
    const modeLabel = addIndicators
      ? `Extract Flags & Normalize ${colLabel} -> ${typeLabel}`
      : `Normalize ${colLabel} sentinels -> ${typeLabel}`;
    const ok = await appendAndExecuteStep({
      node_key: `sentinels_${column.name.replace(/[^a-zA-Z0-9_]/g, "_")}_${Date.now().toString(36).slice(-3)}`,
      category: "stateless_transform",
      op_name: "normalize_sentinels",
      label: modeLabel,
      params: {
        columns: targetCols,
        tokens: activeCustomTokens,
        case_insensitive: caseInsensitive,
        trim_whitespace: trimWhitespace,
        add_indicators: addIndicators,
        cast_to: castTo,
      },
    });
    if (ok) {
      setCustomTokensMap((prev) => {
        const next = { ...prev };
        delete next[sentinelScopeKey];
        return next;
      });
    }
  };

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

      <div className="flex-1 overflow-y-auto p-2.5 space-y-2">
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
                Health Alerts ({visibleAlerts.length})
              </div>
              {visibleAlerts.length === 0 ? (
                <div className="flex items-center gap-1.5 text-[11px] text-[#15803D]">
                  <CheckCircle2 className="w-3.5 h-3.5" />
                  <span>No structural health alerts</span>
                </div>
              ) : (
                visibleAlerts.map((al, i) => (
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
            {/* Semantic Role & Type Controls */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                Schema Classification
              </div>
              <div className="grid grid-cols-2 gap-1.5 text-[11px]">
                <label className="flex flex-col gap-0.5">
                  <span className="text-[10px] text-[#5C5952]">Type</span>
                  <select
                    aria-label="Logical type"
                    value={column.logical_type}
                    onChange={(e) =>
                      void updateColumnSchema([
                        {
                          column: column.name,
                          logical_type: e.target.value as LogicalType,
                        },
                      ])
                    }
                    className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[3px] px-1.5 py-1 font-mono-tabular text-[#22211E]"
                  >
                    <option value="numeric">numeric</option>
                    <option value="categorical">categorical</option>
                    <option value="datetime">datetime</option>
                    <option value="text">text</option>
                    <option value="geo">geo</option>
                  </select>
                </label>
                <label className="flex flex-col gap-0.5">
                  <span className="text-[10px] text-[#5C5952]">ML Role</span>
                  <select
                    aria-label="Semantic role"
                    value={column.semantic_role ?? "feature"}
                    onChange={(e) =>
                      void updateColumnSchema([
                        {
                          column: column.name,
                          semantic_role: e.target.value as SemanticRole,
                        },
                      ])
                    }
                    className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[3px] px-1.5 py-1 font-mono-tabular text-[#22211E]"
                  >
                    <option value="feature">feature</option>
                    <option value="target">target</option>
                    <option value="id">id</option>
                    <option value="ignore">ignore</option>
                  </select>
                </label>
              </div>
            </div>

            {/* Cardinality & Completeness */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-1.5">
              <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                Completeness & Cardinality
              </div>
              <div className="grid grid-cols-2 gap-2 text-[11px] font-mono-tabular">
                <div>
                  <div className="text-[#5C5952] text-[10px]">Missing (null)</div>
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

            {/* Active Null Rules & Non-Destructive Revert */}
            {activeRuleTokens.length > 0 && (
              <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-2">
                <div className="flex items-center justify-between gap-2">
                  <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                    Active Null Rules ({activeRuleTokens.length})
                  </div>
                  <button
                    type="button"
                    disabled={isExecutingPipeline}
                    onClick={() => void revertSentinelNormalization(column.name)}
                    className="inline-flex items-center gap-1 rounded-[3px] border border-[#F2B5A7] bg-[#FDECE9] hover:bg-[#FAD7D0] px-1.5 py-0.5 text-[10px] font-semibold text-[#991B1B] cursor-pointer disabled:opacity-50"
                  >
                    <RotateCcw className="w-2.5 h-2.5" />
                    <span>Revert Column</span>
                  </button>
                </div>
                <div className="flex flex-wrap gap-1">
                  {activeRuleTokens.map((tok) => (
                    <span
                      key={tok}
                      className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-[3px] bg-[#F5F3EC] border border-[#C8C3B4] text-[11px] font-mono-tabular text-[#22211E]"
                    >
                      <span>{tok === "" ? "(empty)" : `"${tok}"`}</span>
                      <button
                        type="button"
                        disabled={isExecutingPipeline}
                        aria-label={`Revert token ${tok}`}
                        onClick={() => void revertSentinelNormalization(column.name, tok)}
                        className="text-[#5C5952] hover:text-[#991B1B] cursor-pointer disabled:opacity-50"
                      >
                        <X className="w-3 h-3" />
                      </button>
                    </span>
                  ))}
                </div>
              </div>
            )}

            {/* Custom Null / Invalid Values + Auto-Detected Sentinels */}
            <div className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[5px] p-2.5 space-y-2">
              <div className="flex items-center justify-between gap-2">
                <div className="text-[10px] font-semibold uppercase tracking-[0.06em] text-[#5C5952]">
                  Custom Null / Invalid Values
                </div>
                {column.polluted_target_type && (
                  <span className="text-[9.5px] font-semibold uppercase px-1.5 py-0.5 rounded-[3px] bg-[#FEF3C7] border border-[#FCD34D] text-[#92400E]">
                    Polluted {column.polluted_target_type}
                  </span>
                )}
              </div>

              {isSentinelDismissed && sentinels.length > 0 && activeCustomTokens.length === sentinels.length ? (
                <div className="flex items-center justify-between text-[11px] text-[#5C5952] bg-[#F5F3EC] border border-[#E2DFD5] rounded-[4px] px-2 py-1.5">
                  <span>Detected sentinels marked as valid</span>
                  {activeDatasetId && (
                    <button
                      type="button"
                      onClick={() => dismissSentinelWarning(activeDatasetId, column.name, false)}
                      className="text-[#22211E] underline font-medium cursor-pointer"
                    >
                      Review
                    </button>
                  )}
                </div>
              ) : (
                <>
                  <SentinelTokenInput
                    tokens={activeCustomTokens}
                    onChangeTokens={setTokensForCol}
                    detectedTokens={detectedTokenSet}
                    perTokenMatches={previewSummary.perToken}
                    totalRows={previewSummary.totalRows}
                    disabled={isExecutingPipeline}
                    placeholder={
                      column.logical_type === "numeric"
                        ? "e.g. -999, -1 (Enter)..."
                        : "Type value & press Enter..."
                    }
                  />

                  <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-[#5C5952]">
                    {isStringLikeCol && (
                      <>
                        <label className="inline-flex items-center gap-1 cursor-pointer">
                          <input
                            type="checkbox"
                            checked={caseInsensitive}
                            onChange={(e) =>
                              setCaseInsensitiveMap((prev) => ({
                                ...prev,
                                [sentinelScopeKey]: e.target.checked,
                              }))
                            }
                            className="accent-[#D63D22]"
                          />
                          <span>Case-insensitive</span>
                        </label>
                        <label className="inline-flex items-center gap-1 cursor-pointer">
                          <input
                            type="checkbox"
                            checked={trimWhitespace}
                            onChange={(e) =>
                              setTrimWhitespaceMap((prev) => ({
                                ...prev,
                                [sentinelScopeKey]: e.target.checked,
                              }))
                            }
                            className="accent-[#D63D22]"
                          />
                          <span>Trim whitespace</span>
                        </label>
                      </>
                    )}
                    <label className="inline-flex items-center gap-1 cursor-pointer">
                      <input
                        type="checkbox"
                        checked={applyAllCols}
                        onChange={(e) => setApplyAllCols(e.target.checked)}
                        className="accent-[#D63D22]"
                      />
                      <span>Apply to all columns</span>
                    </label>
                  </div>

                  {activeCustomTokens.length > 0 && (
                    <div className="flex items-center justify-between px-2 py-1 rounded-[3px] bg-[#F5F3EC] border border-[#E2DFD5] text-[11px] font-mono-tabular">
                      <span className="text-[#5C5952]">
                        {isPreviewLoading ? "Scanning matches..." : "Live match preview"}
                      </span>
                      <span className="font-semibold text-[#22211E]">
                        {previewSummary.matchedRows.toLocaleString()} rows (
                        {previewSummary.matchedPct.toFixed(1)}%) matched
                      </span>
                    </div>
                  )}

                  {!applyAllCols && column.polluted_target_type ? (
                    <div className="space-y-1.5 pt-0.5 text-[11px]">
                      <button
                        type="button"
                        disabled={isExecutingPipeline || activeCustomTokens.length === 0}
                        onClick={() =>
                          void runNormalizeSentinels(
                            true,
                            column.polluted_target_type === "numeric" ? "float64" : "datetime"
                          )
                        }
                        className="w-full rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] disabled:opacity-50 text-[#FBFAF6] px-2.5 py-1.5 font-medium cursor-pointer"
                      >
                        Extract Flags + Cast to{" "}
                        {column.polluted_target_type === "numeric" ? "Numeric" : "Datetime"}
                      </button>
                      <button
                        type="button"
                        disabled={isExecutingPipeline || activeCustomTokens.length === 0}
                        onClick={() =>
                          void runNormalizeSentinels(
                            false,
                            column.polluted_target_type === "numeric" ? "float64" : "datetime"
                          )
                        }
                        className="w-full rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] disabled:opacity-50 border border-[#C8C3B4] text-[#22211E] px-2.5 py-1 font-medium cursor-pointer"
                      >
                        Convert to Null &amp; Cast
                      </button>
                    </div>
                  ) : (
                    <div className="space-y-1.5 pt-0.5 text-[11px]">
                      <label className="flex items-center gap-1.5 text-[11px] text-[#5C5952] cursor-pointer">
                        <input
                          type="checkbox"
                          checked={catAddIndicator}
                          onChange={(e) => setCatAddIndicator(e.target.checked)}
                          className="accent-[#D63D22]"
                        />
                        <span>Extract boolean indicator flags</span>
                      </label>
                      <div className={`grid gap-1.5 ${sentinels.length > 0 ? "grid-cols-2" : "grid-cols-1"}`}>
                        <button
                          type="button"
                          disabled={isExecutingPipeline || activeCustomTokens.length === 0}
                          onClick={() => void runNormalizeSentinels(catAddIndicator, "none")}
                          className="rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] disabled:opacity-50 text-[#FBFAF6] px-2 py-1.5 font-medium cursor-pointer"
                        >
                          {applyAllCols ? "Apply to All Columns" : "Convert Selected to Null"}
                        </button>
                        {sentinels.length > 0 && (
                          <button
                            type="button"
                            disabled={!activeDatasetId}
                            onClick={() =>
                              activeDatasetId && dismissSentinelWarning(activeDatasetId, column.name, true)
                            }
                            className="rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] text-[#22211E] px-2 py-1.5 font-medium cursor-pointer"
                          >
                            Mark as Valid
                          </button>
                        )}
                      </div>
                    </div>
                  )}
                </>
              )}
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
                      const alreadyQueued = activeCustomTokens.includes(lbl);
                      return (
                        <div key={idx} className="group text-[11px]">
                          <div className="flex items-center justify-between gap-1 font-mono-tabular">
                            <span className="truncate max-w-[135px] text-[#22211E]">
                              {lbl}
                            </span>
                            <div className="flex items-center gap-1 shrink-0">
                              <button
                                type="button"
                                disabled={alreadyQueued}
                                onClick={() => addTokenToCol(lbl)}
                                title={alreadyQueued ? "Already in Null Rules" : "Mark as Null"}
                                aria-label={`Mark ${lbl} as null`}
                                className={`inline-flex items-center gap-0.5 px-1 py-0.5 rounded-[2px] text-[10px] font-sans transition-opacity cursor-pointer ${
                                  alreadyQueued
                                    ? "opacity-100 text-[#92400E] bg-[#FEF3C7]"
                                    : "opacity-0 group-hover:opacity-100 focus:opacity-100 text-[#5C5952] hover:text-[#991B1B] hover:bg-[#FDECE9]"
                                }`}
                              >
                                <Ban className="w-2.5 h-2.5" />
                                <span>{alreadyQueued ? "Added" : "Null"}</span>
                              </button>
                              <span className="text-[#5C5952]">
                                {pct.toFixed(1)}%
                              </span>
                            </div>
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
                    onClick={() => openTransformWithPreset("fill_missing", [column.name])}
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
                  onClick={() => plotSelectedColumns([column.name])}
                  className="rounded-[4px] bg-[#EBE8DE] hover:bg-[#E2DFD5] border border-[#C8C3B4] px-2 py-1 font-medium cursor-pointer"
                >
                  Plot Chart
                </button>
                <button
                  type="button"
                  onClick={() => openTransformWithPreset("normalize_sentinels", [column.name])}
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
