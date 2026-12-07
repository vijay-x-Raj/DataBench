"use client";

import React, { useEffect, useMemo, useState } from "react";
import { AlertTriangle, Check, Code2, Play, Split, Wand2, Wrench, X } from "lucide-react";
import type {
  NodeCategory,
  SentinelCastTarget,
  SentinelPreviewResponse,
  SentinelPreviewTokenMatch,
  SplitBranch,
} from "@workbench/ts-contracts";
import { fetchSentinelPreview } from "@/lib/arrowClient";
import { SentinelTokenInput } from "@/components/transform/SentinelTokenInput";
import { useWorkbenchStore } from "@/stores/workbenchStore";
import { VirtualArrowGrid } from "@/components/profiler/VirtualArrowGrid";

type OpPresetId =
  | "fill_missing"
  | "clip_outliers"
  | "scale_numeric"
  | "encode_categorical"
  | "filter_rows"
  | "log_transform"
  | "formula_column"
  | "clean_text"
  | "normalize_sentinels"
  | "drop_columns"
  | "split_dataset"
  | "custom_code";

const MULTI_COL_OPS = new Set<OpPresetId>([
  "fill_missing",
  "clip_outliers",
  "scale_numeric",
  "encode_categorical",
  "log_transform",
  "clean_text",
  "normalize_sentinels",
  "drop_columns",
]);

export function TransformStudio() {
  const {
    healthReport,
    pipeline,
    activeDatasetId,
    activeNodeKey,
    editingNodeKey,
    activeBranch,
    computeMode,
    isExecutingPipeline,
    selectedColumn,
    selectedColumns,
    transformPresetRequest,
    setActiveBranch,
    setEditingNodeKey,
    appendAndExecuteStep,
    updateNodeAndExecute,
    applySuggestedFix,
    forkBranchFromStep,
  } = useWorkbenchStore();

  const columns = healthReport?.columns ?? [];
  const defaultCol = selectedColumn ?? columns[0]?.name ?? "";
  const numericCols = useMemo(
    () => columns.filter((c) => c.logical_type === "numeric"),
    [columns]
  );
  const catCols = useMemo(
    () => columns.filter((c) => c.logical_type === "categorical" || c.logical_type === "text"),
    [columns]
  );

  const [op, setOp] = useState<OpPresetId>("fill_missing");
  const [targetCol, setTargetCol] = useState<string>(defaultCol);
  const [selectedCols, setSelectedCols] = useState<string[]>(defaultCol ? [defaultCol] : []);
  const [strategy, setStrategy] = useState("median");
  const [formulaMode, setFormulaMode] = useState<"scalar" | "column">("scalar");
  const [paramA, setParamA] = useState("1.5");
  const [paramB, setParamB] = useState("");
  const [addIndicator, setAddIndicator] = useState(true);
  const [sentinelTokens, setSentinelTokens] = useState<string[]>([
    "ERROR",
    "UNKNOWN",
    "N/A",
    "NA",
    "null",
    "-",
  ]);
  const [sentinelCastTo, setSentinelCastTo] = useState<SentinelCastTarget>("none");
  const [sentinelCaseInsensitive, setSentinelCaseInsensitive] = useState(true);
  const [sentinelTrimWhitespace, setSentinelTrimWhitespace] = useState(true);
  const [sentinelPreview, setSentinelPreview] = useState<SentinelPreviewResponse | null>(null);
  const [isSentinelPreviewLoading, setIsSentinelPreviewLoading] = useState(false);
  const [codeLang, setCodeLang] = useState<"polars_python" | "duckdb_sql">("polars_python");
  const [codeSource, setCodeSource] = useState(
    `def transform(lf: pl.LazyFrame) -> pl.LazyFrame:\n    return lf.with_columns((pl.col("${defaultCol || "amount_usd"}").fill_null(0)).alias("${defaultCol || "amount_usd"}_clean"))`
  );

  // Populate editor when user opens an existing DAG node for in-place editing
  const editingNode = useMemo(
    () => (editingNodeKey ? pipeline?.nodes.find((n) => n.node_key === editingNodeKey) ?? null : null),
    [pipeline, editingNodeKey]
  );

  useEffect(() => {
    if (!editingNode) return;
    const p = (editingNode.params ?? {}) as Record<string, unknown>;
    const rawOp = editingNode.op_name as OpPresetId;
    const resolvedOp: OpPresetId =
      rawOp === "split_stratified" as unknown as OpPresetId ? "split_dataset" : rawOp;
    setOp(resolvedOp);

    const colsList = Array.isArray(p.columns)
      ? p.columns.map(String)
      : p.column
        ? [String(p.column)]
        : p.left_column
          ? [String(p.left_column)]
          : [];
    if (colsList.length > 0) {
      setSelectedCols(colsList);
      setTargetCol(colsList[0]);
    }
    if (resolvedOp === "fill_missing") {
      setStrategy(String(p.strategy ?? "median"));
      setParamA(String(p.fill_value ?? "0"));
      setAddIndicator(Boolean(p.add_indicator ?? false));
    } else if (resolvedOp === "clip_outliers") {
      setStrategy(String(p.method ?? "iqr"));
      setParamA(String(p.factor ?? "1.5"));
    } else if (resolvedOp === "scale_numeric") {
      setStrategy(String(p.method ?? "robust"));
    } else if (resolvedOp === "encode_categorical") {
      setStrategy(String(p.method ?? "onehot"));
      setParamB(String(p.target_column ?? ""));
    } else if (resolvedOp === "filter_rows") {
      setStrategy(String(p.operator ?? "is_not_null"));
      setParamA(String(p.value ?? ""));
    } else if (resolvedOp === "log_transform") {
      setStrategy(String(p.method ?? "log1p"));
      setParamB(String(p.output_column ?? ""));
    } else if (resolvedOp === "formula_column") {
      setStrategy(String(p.operator ?? "*"));
      if (p.right_column) {
        setFormulaMode("column");
        setParamA(String(p.right_column));
      } else {
        setFormulaMode("scalar");
        setParamA(String(p.scalar ?? "1.0"));
      }
      setParamB(String(p.output_column ?? ""));
    } else if (resolvedOp === "clean_text") {
      setStrategy(String(p.mode ?? "strip_lower"));
    } else if (resolvedOp === "normalize_sentinels") {
      const toks = Array.isArray(p.tokens) ? p.tokens.map(String) : [];
      setSentinelTokens(toks);
      setAddIndicator(Boolean(p.add_indicators ?? false));
      setSentinelCastTo(String(p.cast_to ?? "none") as SentinelCastTarget);
      setSentinelCaseInsensitive(Boolean(p.case_insensitive ?? true));
      setSentinelTrimWhitespace(Boolean(p.trim_whitespace ?? true));
    } else if (resolvedOp === "split_dataset") {
      setStrategy(String(p.strategy ?? "random"));
      setTargetCol(String(p.target_column ?? p.time_column ?? defaultCol));
    } else if (resolvedOp === "custom_code" && editingNode.code_spec) {
      setCodeLang(editingNode.code_spec.language);
      setCodeSource(editingNode.code_spec.source);
    }
  }, [editingNode, defaultCol]);

  // Keep valid selection when dataset or global selectedColumns change
  useEffect(() => {
    if (columns.length === 0 || editingNode) return;
    if (selectedColumns.length > 0) {
      const valid = selectedColumns.filter((c) => columns.some((col) => col.name === c));
      if (valid.length > 0) {
        setSelectedCols(valid);
        setTargetCol(valid[0]);
        return;
      }
    }
    setSelectedCols((prev) => {
      const valid = prev.filter((c) => columns.some((col) => col.name === c));
      if (valid.length > 0) return valid;
      return defaultCol ? [defaultCol] : columns[0] ? [columns[0].name] : [];
    });
  }, [columns, defaultCol, selectedColumns, editingNode]);

  // Honor explicit studio hand-off presets (e.g. RightInspector "Impute Nulls", Grid Floating Action Bar, Cmd+K)
  useEffect(() => {
    if (!transformPresetRequest || editingNode) return;
    const reqOp = transformPresetRequest.op as OpPresetId;
    setOp(reqOp);
    if (transformPresetRequest.columns.length > 0) {
      setSelectedCols(transformPresetRequest.columns);
      setTargetCol(transformPresetRequest.columns[0]);
    }
    if (reqOp === "fill_missing") {
      const activeProf = columns.find(
        (c) => c.name === (transformPresetRequest.columns[0] ?? defaultCol)
      );
      setStrategy(activeProf?.logical_type === "numeric" ? "median" : "mode");
      setAddIndicator(true);
    } else if (reqOp === "scale_numeric") {
      setStrategy("robust");
    } else if (reqOp === "normalize_sentinels") {
      const activeProf = columns.find(
        (c) => c.name === (transformPresetRequest.columns[0] ?? defaultCol)
      );
      const detected = activeProf?.suspected_sentinels ?? [];
      if (detected.length > 0) {
        setSentinelTokens(detected.map((s) => s.token));
      }
      setSentinelCastTo(
        activeProf?.polluted_target_type === "numeric"
          ? "float64"
          : activeProf?.polluted_target_type === "datetime"
            ? "datetime"
            : "none"
      );
      setAddIndicator(Boolean(activeProf?.polluted_target_type));
    }
  }, [transformPresetRequest, columns, defaultCol, editingNode]);

  const activeCol = targetCol && columns.some((c) => c.name === targetCol) ? targetCol : defaultCol;
  const activeCols = selectedCols.length > 0 ? selectedCols : activeCol ? [activeCol] : [];

  // Debounced live match preview when normalize_sentinels is active
  useEffect(() => {
    if (
      op !== "normalize_sentinels" ||
      !activeDatasetId ||
      activeCols.length === 0 ||
      sentinelTokens.length === 0
    ) {
      setSentinelPreview(null);
      setIsSentinelPreviewLoading(false);
      return;
    }

    const ctrl = new AbortController();
    const timer = window.setTimeout(() => {
      setIsSentinelPreviewLoading(true);
      void fetchSentinelPreview(
        activeDatasetId,
        {
          pipeline_id: pipeline?.pipeline_id ?? null,
          node_key: activeNodeKey ?? null,
          branch: activeBranch,
          mode: computeMode === "sample_50k" ? "sample_50k" : "full",
          columns: activeCols,
          tokens: sentinelTokens,
          case_insensitive: sentinelCaseInsensitive,
          trim_whitespace: sentinelTrimWhitespace,
        },
        ctrl.signal
      )
        .then((res) => {
          setSentinelPreview(res);
          setIsSentinelPreviewLoading(false);
        })
        .catch((err: unknown) => {
          if (err instanceof DOMException && err.name === "AbortError") return;
          setIsSentinelPreviewLoading(false);
        });
    }, 200);

    return () => {
      window.clearTimeout(timer);
      ctrl.abort();
    };
  }, [
    op,
    activeDatasetId,
    activeCols,
    sentinelTokens,
    sentinelCaseInsensitive,
    sentinelTrimWhitespace,
    pipeline?.pipeline_id,
    activeNodeKey,
    activeBranch,
    computeMode,
  ]);

  const sentinelPreviewStats = useMemo(() => {
    if (!sentinelPreview) {
      return {
        matchedRows: 0,
        matchedPct: 0,
        totalRows: healthReport?.row_count ?? 0,
        perToken: {} as Record<string, SentinelPreviewTokenMatch>,
      };
    }
    const perToken: Record<string, SentinelPreviewTokenMatch> = {};
    let totalMatched = 0;
    for (const cRes of Object.values(sentinelPreview.columns)) {
      totalMatched += cRes.matched_rows;
      for (const [tok, m] of Object.entries(cRes.per_token)) {
        const prev = perToken[tok] ?? { count: 0, pct: 0 };
        const nextCnt = prev.count + m.count;
        perToken[tok] = {
          count: nextCnt,
          pct:
            sentinelPreview.total_rows > 0
              ? Number((nextCnt / sentinelPreview.total_rows).toFixed(4))
              : 0,
        };
      }
    }
    const pct =
      sentinelPreview.total_rows > 0
        ? (totalMatched / sentinelPreview.total_rows) * 100
        : 0;
    return {
      matchedRows: totalMatched,
      matchedPct: pct,
      totalRows: sentinelPreview.total_rows,
      perToken,
    };
  }, [sentinelPreview, healthReport?.row_count]);

  const lastNodeKey = pipeline?.nodes[pipeline.nodes.length - 1]?.node_key ?? null;
  const isHistorical =
    !editingNode &&
    activeNodeKey !== null &&
    lastNodeKey !== null &&
    activeNodeKey !== lastNodeKey;

  const activeStatus = pipeline?.nodes_status.find(
    (s) => s.node_key === activeNodeKey
  );
  const availableBranches: SplitBranch[] = activeStatus?.branch_outputs ?? ["out"];
  const isMultiCol = MULTI_COL_OPS.has(op);

  const toggleColSelection = (colName: string) => {
    setSelectedCols((prev) => {
      if (prev.includes(colName)) {
        return prev.length > 1 ? prev.filter((c) => c !== colName) : prev;
      }
      return [...prev, colName];
    });
  };

  const handleApply = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!healthReport) return;

    const uid = `${op}_${Date.now().toString(36).slice(-4)}`;
    let category: NodeCategory = "stateless_transform";
    let opName: string = op;
    let label = "";
    let params: Record<string, unknown> = {};
    let codeSpec: { language: "polars_python" | "duckdb_sql"; source: string } | null = null;
    const colsSummary = activeCols.length > 1 ? `${activeCols.length} cols` : activeCols[0] ?? activeCol;

    if (op === "fill_missing") {
      category = "stateful_fit_transform";
      label = `Impute ${colsSummary} (${strategy})`;
      params = {
        columns: activeCols,
        strategy,
        fill_value: strategy === "constant" ? Number(paramA) || 0 : undefined,
        add_indicator: addIndicator,
      };
    } else if (op === "clip_outliers") {
      category = "stateful_fit_transform";
      label = `Clip ${colsSummary} (${strategy})`;
      params = {
        columns: activeCols,
        method: strategy === "zscore" ? "zscore" : "iqr",
        factor: Number(paramA) || 1.5,
      };
    } else if (op === "scale_numeric") {
      category = "stateful_fit_transform";
      label = `Scale ${colsSummary} (${strategy})`;
      params = {
        columns: activeCols,
        method: ["standard", "minmax", "robust"].includes(strategy) ? strategy : "robust",
      };
    } else if (op === "encode_categorical") {
      category = "stateful_fit_transform";
      const encMethod = ["onehot", "frequency", "label", "target_oof"].includes(strategy)
        ? strategy
        : "onehot";
      label = `Encode ${colsSummary} (${encMethod})`;
      params = {
        columns: activeCols,
        method: encMethod,
        max_categories: 8,
        target_column: paramB || numericCols[0]?.name || activeCol,
      };
    } else if (op === "filter_rows") {
      category = "stateless_transform";
      const fOp = ["is_not_null", "is_null", "gt", "lt", "eq", "contains"].includes(strategy)
        ? strategy
        : "is_not_null";
      label = `Filter ${activeCol} ${fOp}`;
      params = { column: activeCol, operator: fOp, value: paramA };
    } else if (op === "log_transform") {
      category = "stateless_transform";
      label = `${strategy === "sqrt" ? "Sqrt" : "Log1p"} ${colsSummary}`;
      params = {
        columns: activeCols,
        method: strategy === "sqrt" ? "sqrt" : "log1p",
        output_column: activeCols.length === 1 ? paramB || `${activeCols[0]}_log` : undefined,
      };
    } else if (op === "formula_column") {
      category = "stateless_transform";
      const outCol = paramB || `${activeCol}_calc`;
      const fOp = ["+", "-", "*", "/"].includes(strategy) ? strategy : "*";
      label = `Formula -> ${outCol}`;
      if (formulaMode === "column") {
        const rightC = columns.some((c) => c.name === paramA)
          ? paramA
          : numericCols[1]?.name ?? activeCol;
        params = {
          left_column: activeCol,
          operator: fOp,
          right_column: rightC,
          output_column: outCol,
        };
      } else {
        params = {
          left_column: activeCol,
          operator: fOp,
          scalar: Number(paramA) || 1.0,
          output_column: outCol,
        };
      }
    } else if (op === "clean_text") {
      category = "stateless_transform";
      label = `Clean text ${colsSummary}`;
      params = {
        columns: activeCols,
        mode: ["strip", "strip_lower", "strip_upper"].includes(strategy)
          ? strategy
          : "strip_lower",
      };
    } else if (op === "normalize_sentinels") {
      category = "stateless_transform";
      label =
        sentinelCastTo !== "none"
          ? `Normalize sentinels -> ${sentinelCastTo} (${colsSummary})`
          : `Normalize sentinels (${colsSummary})`;
      params = {
        columns: activeCols,
        tokens: sentinelTokens,
        case_insensitive: sentinelCaseInsensitive,
        trim_whitespace: sentinelTrimWhitespace,
        add_indicators: addIndicator,
        cast_to: sentinelCastTo,
      };
    } else if (op === "drop_columns") {
      category = "stateless_transform";
      label = `Drop ${colsSummary}`;
      params = { columns: activeCols };
    } else if (op === "split_dataset") {
      category = "split";
      opName = "split_dataset";
      const strat = ["random", "stratified", "time_based"].includes(strategy)
        ? strategy
        : "random";
      label = `Split 80/10/10 (${strat})`;
      params = {
        strategy: strat,
        target_column: strat === "stratified" ? activeCol : undefined,
        time_column: strat === "time_based" ? activeCol : undefined,
        ratios: { train: 0.8, val: 0.1, test: 0.1 },
        random_seed: 42,
      };
    } else {
      category = "code_escape";
      opName = "custom_code";
      label = `Custom ${codeLang === "duckdb_sql" ? "DuckDB SQL" : "Polars"}`;
      codeSpec = { language: codeLang, source: codeSource };
    }

    if (editingNode) {
      await updateNodeAndExecute(editingNode.node_key, { label, params, code_spec: codeSpec });
    } else {
      await appendAndExecuteStep({
        node_key: uid,
        category,
        op_name: opName,
        label,
        params,
        code_spec: codeSpec,
      });
    }
  };

  if (!healthReport) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview first to use the Transformation Studio.
      </div>
    );
  }

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC]">
      {/* Transform Studio Controls */}
      <form
        onSubmit={handleApply}
        className="p-3 bg-[#EBE8DE] border-b border-[#C8C3B4] space-y-2.5 shrink-0"
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <Wand2 className="w-4 h-4 text-[#D63D22]" />
            <h1 className="text-[12px] font-semibold uppercase tracking-[0.06em] text-[#22211E]">
              Transformation Studio
            </h1>
            {editingNode && (
              <span className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-[4px] bg-[#EBF3FE] border border-[#BFDBFE] text-[#1652B8] text-[10.5px] font-semibold">
                <span>Editing: {editingNode.label}</span>
                <button
                  type="button"
                  onClick={() => setEditingNodeKey(null)}
                  title="Cancel editing"
                  className="hover:text-[#D63D22] cursor-pointer"
                >
                  <X className="w-3 h-3" />
                </button>
              </span>
            )}
            {availableBranches.length > 1 && (
              <div className="ml-1 inline-flex items-center gap-1 rounded-[4px] border border-[#C8C3B4] bg-[#FBFAF6] p-0.5 text-[10px] font-mono-tabular">
                <Split className="w-3 h-3 ml-1 text-[#5C5952]" />
                {availableBranches.map((br) => (
                  <button
                    key={br}
                    type="button"
                    onClick={() => setActiveBranch(br)}
                    className={`px-2 py-0.5 rounded-[3px] uppercase cursor-pointer ${
                      activeBranch === br
                        ? "bg-[#22211E] text-[#FBFAF6] font-semibold"
                        : "text-[#5C5952] hover:text-[#22211E]"
                    }`}
                  >
                    {br}
                  </button>
                ))}
              </div>
            )}
          </div>

          {isHistorical && activeNodeKey ? (
            <button
              type="button"
              onClick={() => forkBranchFromStep(activeNodeKey)}
              className="rounded-[4px] bg-[#D63D22] text-[#FBFAF6] px-3 py-1 text-[11px] font-semibold cursor-pointer"
            >
              Read-only Historical Step · Fork Branch From Here
            </button>
          ) : (
            <button
              type="submit"
              disabled={isExecutingPipeline}
              className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#D63D22] hover:bg-[#B8321A] disabled:opacity-50 text-[#FBFAF6] px-3.5 py-1.5 text-[11px] font-semibold uppercase tracking-[0.04em] cursor-pointer"
            >
              <Play className="w-3 h-3" />
              <span>
                {isExecutingPipeline
                  ? "Executing..."
                  : editingNode
                    ? "Update Step & Re-run"
                    : "Run & Cache Step"}
              </span>
            </button>
          )}
        </div>

        {/* Compiler Diagnostics & 1-Click Auto-Fix Banner */}
        {pipeline && pipeline.validation_errors.length > 0 && (
          <div className="space-y-1">
            {pipeline.validation_errors.slice(0, 2).map((issue, i) => (
              <div
                key={`${issue.code}-${i}`}
                className={`px-2.5 py-1.5 rounded-[4px] border text-[11px] flex items-center justify-between gap-2 ${
                  issue.severity === "error"
                    ? "bg-[#FDECE9] border-[#F2B5A7] text-[#991B1B]"
                    : "bg-[#FEF3C7] border-[#FCD34D] text-[#92400E]"
                }`}
              >
                <div className="flex items-center gap-1.5 min-w-0">
                  <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
                  <span className="truncate">{issue.message}</span>
                </div>
                {issue.suggested_fix && (
                  <button
                    type="button"
                    disabled={isExecutingPipeline}
                    onClick={() => void applySuggestedFix(issue)}
                    className="shrink-0 inline-flex items-center gap-1 rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] text-[#FBFAF6] px-2.5 py-0.5 text-[10px] font-semibold cursor-pointer"
                  >
                    <Wrench className="w-3 h-3" />
                    <span>
                      {issue.suggested_fix === "insert_split_before"
                        ? "Auto-Fix: Insert Split"
                        : "Auto-Fix: Swap Order"}
                    </span>
                  </button>
                )}
              </div>
            ))}
          </div>
        )}

        {/* Operator Controls */}
        <div className="grid grid-cols-1 @[540px]:grid-cols-2 @[820px]:grid-cols-4 gap-2 text-[11px]">
          <label className="flex flex-col gap-1">
            <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
              Operation
            </span>
            <select
              value={op}
              disabled={Boolean(editingNode)}
              onChange={(e) => {
                const next = e.target.value as OpPresetId;
                setOp(next);
                if (next === "fill_missing") setStrategy("median");
                if (next === "clip_outliers") setStrategy("iqr");
                if (next === "scale_numeric") setStrategy("robust");
                if (next === "encode_categorical") setStrategy("onehot");
                if (next === "filter_rows") setStrategy("is_not_null");
                if (next === "log_transform") setStrategy("log1p");
                if (next === "formula_column") {
                  setStrategy("*");
                  setParamA(formulaMode === "column" ? (numericCols[1]?.name ?? activeCol) : "1.0");
                }
                if (next === "clean_text") setStrategy("strip_lower");
                if (next === "normalize_sentinels") {
                  const activeColProfile = columns.find((c) => c.name === activeCol);
                  const detected = activeColProfile?.suspected_sentinels ?? [];
                  if (detected.length > 0) {
                    setSentinelTokens(detected.map((s) => s.token));
                  } else if (activeColProfile?.logical_type === "numeric") {
                    setSentinelTokens([]);
                  }
                  const isStrCol = activeColProfile ? activeColProfile.logical_type !== "numeric" : true;
                  setSentinelCaseInsensitive(isStrCol);
                  setSentinelTrimWhitespace(isStrCol);
                  if (activeColProfile?.polluted_target_type === "numeric") {
                    setSentinelCastTo("float64");
                    setAddIndicator(true);
                  } else if (activeColProfile?.polluted_target_type === "datetime") {
                    setSentinelCastTo("datetime");
                    setAddIndicator(true);
                  } else {
                    setSentinelCastTo("none");
                    setAddIndicator(false);
                  }
                }
                if (next === "split_dataset") setStrategy("stratified");
              }}
              className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 text-[#22211E] disabled:opacity-60"
            >
              <optgroup label="Missing & Outliers (Stateful)">
                <option value="fill_missing">Impute Missing Values</option>
                <option value="clip_outliers">Clip Outliers (IQR / Z-score)</option>
              </optgroup>
              <optgroup label="Scaling & Encoding (Leakage-Safe)">
                <option value="scale_numeric">Scale Numeric (Robust/Std/MinMax)</option>
                <option value="encode_categorical">Encode Categorical (OneHot/OOF Target)</option>
              </optgroup>
              <optgroup label="Cleaning & Features (Stateless)">
                <option value="filter_rows">Filter Rows</option>
                <option value="log_transform">Log1p / Sqrt Transform</option>
                <option value="formula_column">Formula Column</option>
                <option value="clean_text">Normalize / Clean Text</option>
                <option value="normalize_sentinels">Normalize Sentinels / Polluted Types</option>
                <option value="drop_columns">Drop Columns</option>
              </optgroup>
              <optgroup label="ML Splitting & Escape Hatch">
                <option value="split_dataset">Train / Val / Test Split (80/10/10)</option>
                <option value="custom_code">Code Escape Hatch (Polars / DuckDB SQL)</option>
              </optgroup>
            </select>
          </label>

          {op !== "custom_code" && !isMultiCol && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                {op === "formula_column"
                  ? "Left Column"
                  : op === "split_dataset"
                    ? "Stratify / Time Column"
                    : "Target Column"}
              </span>
              <select
                value={activeCol}
                onChange={(e) => setTargetCol(e.target.value)}
                className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 text-[#22211E] font-mono-tabular"
              >
                {columns.map((c) => (
                  <option key={c.name} value={c.name}>
                    {c.name} ({c.logical_type})
                  </option>
                ))}
              </select>
            </label>
          )}

          {op !== "custom_code" && op !== "drop_columns" && op !== "normalize_sentinels" && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                Method / Operator
              </span>
              <select
                value={strategy}
                onChange={(e) => setStrategy(e.target.value)}
                className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 text-[#22211E]"
              >
                {op === "fill_missing" && (
                  <>
                    <option value="median">Median (fit on train)</option>
                    <option value="mean">Mean (fit on train)</option>
                    <option value="mode">Mode (fit on train)</option>
                    <option value="constant">Constant value</option>
                    <option value="ffill">Forward fill</option>
                    <option value="bfill">Backward fill</option>
                  </>
                )}
                {op === "clip_outliers" && (
                  <>
                    <option value="iqr">IQR Bounds (k * IQR)</option>
                    <option value="zscore">Z-score Bounds (k * std)</option>
                  </>
                )}
                {op === "scale_numeric" && (
                  <>
                    <option value="robust">RobustScaler (median/IQR)</option>
                    <option value="standard">StandardScaler (z-score)</option>
                    <option value="minmax">MinMaxScaler [0, 1]</option>
                  </>
                )}
                {op === "encode_categorical" && (
                  <>
                    <option value="onehot">One-Hot (top 8)</option>
                    <option value="frequency">Frequency Encoding</option>
                    <option value="label">Label Encoding</option>
                    <option value="target_oof">Out-of-Fold Target Encoding</option>
                  </>
                )}
                {op === "filter_rows" && (
                  <>
                    <option value="is_not_null">Is Not Null</option>
                    <option value="is_null">Is Null</option>
                    <option value="gt">Greater Than (&gt;)</option>
                    <option value="lt">Less Than (&lt;)</option>
                    <option value="eq">Equals (==)</option>
                    <option value="contains">Contains text</option>
                  </>
                )}
                {op === "log_transform" && (
                  <>
                    <option value="log1p">ln(x + 1)</option>
                    <option value="sqrt">sqrt(x)</option>
                  </>
                )}
                {op === "formula_column" && (
                  <>
                    <option value="*">Multiply (*)</option>
                    <option value="+">Add (+)</option>
                    <option value="-">Subtract (-)</option>
                    <option value="/">Divide (/ zero-safe)</option>
                  </>
                )}
                {op === "clean_text" && (
                  <>
                    <option value="strip_lower">Trim + lowercase</option>
                    <option value="strip_upper">Trim + uppercase</option>
                    <option value="strip">Trim whitespace</option>
                  </>
                )}
                {op === "split_dataset" && (
                  <>
                    <option value="stratified">Stratified by Target Column</option>
                    <option value="random">Random 80 / 10 / 10</option>
                    <option value="time_based">Time-ordered Split</option>
                  </>
                )}
              </select>
            </label>
          )}

          {op === "normalize_sentinels" && (
            <>
              <div className="flex flex-col gap-1 @[820px]:col-span-2">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                    Custom Null / Sentinel Tokens
                  </span>
                  {sentinelTokens.length > 0 && (
                    <span className="text-[10.5px] font-mono-tabular font-semibold text-[#22211E]">
                      {isSentinelPreviewLoading
                        ? "Scanning..."
                        : `${sentinelPreviewStats.matchedRows.toLocaleString()} rows (${sentinelPreviewStats.matchedPct.toFixed(1)}%) matched`}
                    </span>
                  )}
                </div>
                <SentinelTokenInput
                  tokens={sentinelTokens}
                  onChangeTokens={setSentinelTokens}
                  perTokenMatches={sentinelPreviewStats.perToken}
                  totalRows={sentinelPreviewStats.totalRows}
                  disabled={isExecutingPipeline}
                  placeholder="Type value & press Enter..."
                />
              </div>

              <label className="flex flex-col gap-1">
                <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                  Cast Remaining Values To
                </span>
                <select
                  value={sentinelCastTo}
                  onChange={(e) => setSentinelCastTo(e.target.value as SentinelCastTarget)}
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 text-[#22211E]"
                >
                  <option value="none">Keep existing / string (none)</option>
                  <option value="float64">Float64 (numeric)</option>
                  <option value="int64">Int64 (integer)</option>
                  <option value="datetime">Datetime</option>
                  <option value="date">Date</option>
                </select>
              </label>

              <div className="flex flex-col justify-end gap-1 @[820px]:col-span-4">
                <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11px]">
                  <label className="inline-flex items-center gap-1.5 cursor-pointer">
                    <input
                      type="checkbox"
                      checked={addIndicator}
                      onChange={(e) => setAddIndicator(e.target.checked)}
                      className="accent-[#D63D22]"
                    />
                    <span>Extract indicator flags (&lt;col&gt;_was_&lt;token&gt;)</span>
                  </label>
                  <label className="inline-flex items-center gap-1.5 cursor-pointer">
                    <input
                      type="checkbox"
                      checked={sentinelCaseInsensitive}
                      onChange={(e) => setSentinelCaseInsensitive(e.target.checked)}
                      className="accent-[#D63D22]"
                    />
                    <span>Case-insensitive</span>
                  </label>
                  <label className="inline-flex items-center gap-1.5 cursor-pointer">
                    <input
                      type="checkbox"
                      checked={sentinelTrimWhitespace}
                      onChange={(e) => setSentinelTrimWhitespace(e.target.checked)}
                      className="accent-[#D63D22]"
                    />
                    <span>Trim whitespace</span>
                  </label>
                </div>
              </div>
            </>
          )}

          {op === "fill_missing" && (
            <div className="flex flex-col justify-end gap-1">
              {strategy === "constant" && (
                <input
                  type="text"
                  value={paramA}
                  onChange={(e) => setParamA(e.target.value)}
                  placeholder="Fill constant (e.g. 0)"
                  className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1 font-mono-tabular"
                />
              )}
              <label className="inline-flex items-center gap-1.5 py-1 cursor-pointer">
                <input
                  type="checkbox"
                  checked={addIndicator}
                  onChange={(e) => setAddIndicator(e.target.checked)}
                />
                <span>Add missingness indicator flag</span>
              </label>
            </div>
          )}

          {op === "formula_column" && (
            <>
              <div className="flex flex-col gap-1">
                <div className="flex items-center justify-between">
                  <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                    Right Operand
                  </span>
                  <div className="inline-flex rounded-[3px] border border-[#C8C3B4] bg-[#FBFAF6] p-[1px] text-[9.5px]">
                    <button
                      type="button"
                      onClick={() => {
                        setFormulaMode("scalar");
                        setParamA("1.0");
                      }}
                      className={`px-1.5 rounded-[2px] cursor-pointer ${
                        formulaMode === "scalar" ? "bg-[#22211E] text-[#FBFAF6]" : "text-[#5C5952]"
                      }`}
                    >
                      Scalar
                    </button>
                    <button
                      type="button"
                      onClick={() => {
                        setFormulaMode("column");
                        setParamA(numericCols[1]?.name ?? numericCols[0]?.name ?? activeCol);
                      }}
                      className={`px-1.5 rounded-[2px] cursor-pointer ${
                        formulaMode === "column" ? "bg-[#22211E] text-[#FBFAF6]" : "text-[#5C5952]"
                      }`}
                    >
                      Col
                    </button>
                  </div>
                </div>
                {formulaMode === "column" ? (
                  <select
                    aria-label="Right column"
                    value={columns.some((c) => c.name === paramA) ? paramA : (numericCols[1]?.name ?? activeCol)}
                    onChange={(e) => setParamA(e.target.value)}
                    className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
                  >
                    {columns.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name}
                      </option>
                    ))}
                  </select>
                ) : (
                  <input
                    type="text"
                    value={paramA}
                    onChange={(e) => setParamA(e.target.value)}
                    placeholder="Scalar (e.g. 1.0)"
                    className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
                  />
                )}
              </div>

              <label className="flex flex-col gap-1">
                <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                  Output Column
                </span>
                <input
                  type="text"
                  value={paramB}
                  onChange={(e) => setParamB(e.target.value)}
                  placeholder={`${activeCol}_calc`}
                  className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
                />
              </label>
            </>
          )}

          {(op === "clip_outliers" || op === "filter_rows") && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                {op === "clip_outliers" ? "Factor (k)" : "Threshold / Value"}
              </span>
              <input
                type="text"
                value={paramA}
                onChange={(e) => setParamA(e.target.value)}
                placeholder="Value"
                className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
              />
            </label>
          )}

          {op === "encode_categorical" && strategy === "target_oof" && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                Numeric Target Column
              </span>
              <select
                value={paramB || numericCols[0]?.name || ""}
                onChange={(e) => setParamB(e.target.value)}
                className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
              >
                {numericCols.map((c) => (
                  <option key={c.name} value={c.name}>
                    {c.name}
                  </option>
                ))}
              </select>
            </label>
          )}
        </div>

        {/* Vectorized Multi-Column Checkbox Pills + Quick Select Shortcuts */}
        {isMultiCol && op !== "custom_code" && (
          <div className="p-2 rounded-[4px] border border-[#C8C3B4] bg-[#FBFAF6] space-y-1.5">
            <div className="flex flex-wrap items-center justify-between gap-2 text-[10px]">
              <span className="font-semibold uppercase tracking-[0.05em] text-[#5C5952]">
                Target Columns ({activeCols.length} selected)
              </span>
              <div className="flex flex-wrap items-center gap-1">
                <button
                  type="button"
                  onClick={() => setSelectedCols(numericCols.map((c) => c.name))}
                  className="px-2 py-0.5 rounded-[3px] border border-[#C8C3B4] bg-[#EBE8DE] hover:border-[#22211E] text-[#22211E] font-medium cursor-pointer"
                >
                  All Numeric ({numericCols.length})
                </button>
                <button
                  type="button"
                  onClick={() => setSelectedCols(catCols.map((c) => c.name))}
                  className="px-2 py-0.5 rounded-[3px] border border-[#C8C3B4] bg-[#EBE8DE] hover:border-[#22211E] text-[#22211E] font-medium cursor-pointer"
                >
                  All Categorical ({catCols.length})
                </button>
                <button
                  type="button"
                  onClick={() => setSelectedCols(defaultCol ? [defaultCol] : [])}
                  className="px-2 py-0.5 rounded-[3px] border border-[#C8C3B4] bg-[#FBFAF6] hover:border-[#22211E] text-[#5C5952] cursor-pointer"
                >
                  Reset
                </button>
              </div>
            </div>
            <div className="flex flex-wrap gap-1 max-h-[76px] overflow-y-auto">
              {columns.map((c) => {
                const isChecked = activeCols.includes(c.name);
                return (
                  <button
                    key={c.name}
                    type="button"
                    onClick={() => toggleColSelection(c.name)}
                    className={`inline-flex items-center gap-1 px-2 py-0.5 rounded-[3px] border text-[10.5px] font-mono-tabular cursor-pointer transition-colors ${
                      isChecked
                        ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                        : "bg-[#F5F3EC] text-[#5C5952] border-[#C8C3B4] hover:border-[#22211E]"
                    }`}
                  >
                    {isChecked && <Check className="w-2.5 h-2.5 text-[#D63D22]" />}
                    <span>{c.name}</span>
                  </button>
                );
              })}
            </div>
          </div>
        )}

        {op === "custom_code" && (
          <div className="space-y-1.5">
            <div className="flex items-center justify-between">
              <div className="inline-flex items-center gap-2 text-[11px]">
                <Code2 className="w-3.5 h-3.5 text-[#1F6FEB]" />
                <button
                  type="button"
                  onClick={() => {
                    setCodeLang("polars_python");
                    setCodeSource(
                      `import polars as pl\n\ndef transform(lf: pl.LazyFrame) -> pl.LazyFrame:\n    return lf.with_columns((pl.col("${activeCol}").fill_null(0)).alias("${activeCol}_clean"))`
                    );
                  }}
                  className={`px-2 py-0.5 rounded-[4px] border cursor-pointer ${
                    codeLang === "polars_python"
                      ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                      : "bg-[#FBFAF6] border-[#C8C3B4]"
                  }`}
                >
                  Polars Python
                </button>
                <button
                  type="button"
                  onClick={() => {
                    setCodeLang("duckdb_sql");
                    setCodeSource(`SELECT *, COALESCE("${activeCol}", 0) AS "${activeCol}_clean"\nFROM input_table`);
                  }}
                  className={`px-2 py-0.5 rounded-[4px] border cursor-pointer ${
                    codeLang === "duckdb_sql"
                      ? "bg-[#22211E] text-[#FBFAF6] border-[#22211E]"
                      : "bg-[#FBFAF6] border-[#C8C3B4]"
                  }`}
                >
                  DuckDB SQL
                </button>
              </div>
              <span className="text-[10px] font-mono-tabular text-[#5C5952]">
                AST-sandboxed LazyFrame / DuckDB Arrow view
              </span>
            </div>
            <textarea
              value={codeSource}
              onChange={(e) => setCodeSource(e.target.value)}
              rows={4}
              spellCheck={false}
              className="w-full bg-[#22211E] text-[#F5F3EC] border border-[#49463E] rounded-[4px] p-2.5 text-[11.5px] font-mono-tabular"
            />
          </div>
        )}
      </form>

      {/* Live Transformed Arrow Grid Preview */}
      <VirtualArrowGrid />
    </div>
  );
}
