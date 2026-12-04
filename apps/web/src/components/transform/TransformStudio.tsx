"use client";

import React, { useMemo, useState } from "react";
import { Code2, Play, Split, Wand2 } from "lucide-react";
import type { NodeCategory, SplitBranch } from "@workbench/ts-contracts";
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
  | "drop_columns"
  | "split_dataset"
  | "custom_code";

export function TransformStudio() {
  const {
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    isExecutingPipeline,
    selectedColumn,
    setActiveBranch,
    appendAndExecuteStep,
    forkBranchFromStep,
  } = useWorkbenchStore();

  const columns = healthReport?.columns ?? [];
  const defaultCol = selectedColumn ?? columns[0]?.name ?? "";
  const numericCols = useMemo(
    () => columns.filter((c) => c.logical_type === "numeric"),
    [columns]
  );

  const [op, setOp] = useState<OpPresetId>("fill_missing");
  const [targetCol, setTargetCol] = useState<string>(defaultCol);
  const [strategy, setStrategy] = useState("median");
  const [paramA, setParamA] = useState("1.5");
  const [paramB, setParamB] = useState("");
  const [addIndicator, setAddIndicator] = useState(true);
  const [codeLang, setCodeLang] = useState<"polars_python" | "duckdb_sql">("polars_python");
  const [codeSource, setCodeSource] = useState(
    `import polars as pl\n\ndef transform(lf: pl.LazyFrame) -> pl.LazyFrame:\n    return lf.with_columns((pl.col("${defaultCol || "amount_usd"}").fill_null(0)).alias("${defaultCol || "amount_usd"}_clean"))`
  );

  const activeCol = targetCol || defaultCol;
  const lastNodeKey = pipeline?.nodes[pipeline.nodes.length - 1]?.node_key ?? null;
  const isHistorical =
    activeNodeKey !== null && lastNodeKey !== null && activeNodeKey !== lastNodeKey;

  const activeStatus = pipeline?.nodes_status.find(
    (s) => s.node_key === activeNodeKey
  );
  const availableBranches: SplitBranch[] = activeStatus?.branch_outputs ?? ["out"];

  const handleApply = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!healthReport) return;

    const uid = `${op}_${Date.now().toString(36).slice(-4)}`;
    let category: NodeCategory = "stateless_transform";
    let opName: string = op;
    let label = "";
    let params: Record<string, unknown> = {};
    let codeSpec: { language: "polars_python" | "duckdb_sql"; source: string } | null = null;

    if (op === "fill_missing") {
      category = "stateful_fit_transform";
      label = `Impute ${activeCol} (${strategy})`;
      params = {
        column: activeCol,
        strategy,
        fill_value: strategy === "constant" ? Number(paramA) || 0 : undefined,
        add_indicator: addIndicator,
      };
    } else if (op === "clip_outliers") {
      category = "stateful_fit_transform";
      label = `Clip ${activeCol} (${strategy})`;
      params = {
        column: activeCol,
        method: strategy === "zscore" ? "zscore" : "iqr",
        factor: Number(paramA) || 1.5,
      };
    } else if (op === "scale_numeric") {
      category = "stateful_fit_transform";
      label = `Scale ${activeCol} (${strategy})`;
      params = {
        columns: [activeCol],
        method: ["standard", "minmax", "robust"].includes(strategy) ? strategy : "robust",
      };
    } else if (op === "encode_categorical") {
      category = "stateful_fit_transform";
      const encMethod = ["onehot", "frequency", "label", "target_oof"].includes(strategy)
        ? strategy
        : "onehot";
      label = `Encode ${activeCol} (${encMethod})`;
      params = {
        column: activeCol,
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
      label = `Log1p ${activeCol}`;
      params = {
        column: activeCol,
        method: strategy === "sqrt" ? "sqrt" : "log1p",
        output_column: paramB || `${activeCol}_log`,
      };
    } else if (op === "formula_column") {
      category = "stateless_transform";
      const outCol = paramB || `${activeCol}_calc`;
      label = `Formula -> ${outCol}`;
      params = {
        left_column: activeCol,
        operator: ["+", "-", "*", "/"].includes(strategy) ? strategy : "*",
        scalar: Number(paramA) || 1.0,
        output_column: outCol,
      };
    } else if (op === "clean_text") {
      category = "stateless_transform";
      label = `Clean text ${activeCol}`;
      params = {
        column: activeCol,
        mode: ["strip", "strip_lower", "strip_upper"].includes(strategy)
          ? strategy
          : "strip_lower",
      };
    } else if (op === "drop_columns") {
      category = "stateless_transform";
      label = `Drop ${activeCol}`;
      params = { columns: [activeCol] };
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
    } else if (op === "custom_code") {
      category = "code_escape";
      opName = "custom_code";
      label = codeLang === "polars_python" ? "Polars Code Node" : "DuckDB SQL Node";
      codeSpec = { language: codeLang, source: codeSource };
    }

    await appendAndExecuteStep({
      node_key: uid,
      category,
      op_name: opName,
      label,
      params,
      code_spec: codeSpec,
    });
  };

  if (!healthReport) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview before applying transformations.
      </div>
    );
  }

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC]">
      {/* Top Transform Builder Strip */}
      <form
        onSubmit={handleApply}
        className="p-3 bg-[#EBE8DE] border-b border-[#C8C3B4] space-y-2.5 shrink-0"
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Wand2 className="w-4 h-4 text-[#D63D22]" />
            <h1 className="text-[12px] font-semibold uppercase tracking-[0.06em] text-[#22211E]">
              Transformation Studio
            </h1>
            {availableBranches.length > 1 && (
              <div className="ml-2 inline-flex items-center gap-1 rounded-[4px] border border-[#C8C3B4] bg-[#FBFAF6] p-0.5 text-[10px] font-mono-tabular">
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
              <span>{isExecutingPipeline ? "Executing..." : "Run & Cache Step"}</span>
            </button>
          )}
        </div>

        {/* Operator Controls */}
        <div className="grid grid-cols-1 @[540px]:grid-cols-2 @[820px]:grid-cols-4 gap-2 text-[11px]">
          <label className="flex flex-col gap-1">
            <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
              Operation
            </span>
            <select
              value={op}
              onChange={(e) => {
                const next = e.target.value as OpPresetId;
                setOp(next);
                if (next === "fill_missing") setStrategy("median");
                if (next === "clip_outliers") setStrategy("iqr");
                if (next === "scale_numeric") setStrategy("robust");
                if (next === "encode_categorical") setStrategy("onehot");
                if (next === "filter_rows") setStrategy("is_not_null");
                if (next === "split_dataset") setStrategy("stratified");
              }}
              className="bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 text-[#22211E]"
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
                <option value="drop_columns">Drop Column</option>
              </optgroup>
              <optgroup label="ML Splitting & Escape Hatch">
                <option value="split_dataset">Train / Val / Test Split (80/10/10)</option>
                <option value="custom_code">Code Escape Hatch (Polars / DuckDB SQL)</option>
              </optgroup>
            </select>
          </label>

          {op !== "custom_code" && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                Target Column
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

          {op !== "custom_code" && op !== "drop_columns" && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                Method / Mode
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
                    <option value="*">Multiply (* scalar)</option>
                    <option value="+">Add (+ scalar)</option>
                    <option value="-">Subtract (- scalar)</option>
                    <option value="/">Divide (/ scalar)</option>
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

          {(op === "clip_outliers" || op === "filter_rows" || op === "formula_column") && (
            <label className="flex flex-col gap-1">
              <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                {op === "clip_outliers" ? "Factor (k)" : op === "formula_column" ? "Scalar / Output Name" : "Threshold / Value"}
              </span>
              <div className="flex gap-1.5">
                <input
                  type="text"
                  value={paramA}
                  onChange={(e) => setParamA(e.target.value)}
                  placeholder="Value"
                  className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
                />
                {op === "formula_column" && (
                  <input
                    type="text"
                    value={paramB}
                    onChange={(e) => setParamB(e.target.value)}
                    placeholder="new_col"
                    className="w-full bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-1.5 font-mono-tabular"
                  />
                )}
              </div>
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
                AST-sandboxed LazyFrame / DuckDB view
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
