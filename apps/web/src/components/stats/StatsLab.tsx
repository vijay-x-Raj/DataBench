"use client";

import React, { useEffect, useMemo, useState } from "react";
import { FlaskConical, Play } from "lucide-react";
import type { DiagnosticsResult, HypothesisTestResult } from "@workbench/ts-contracts";
import { runStatsDiagnostics, runStatsHypothesis } from "@/lib/arrowClient";
import { useWorkbenchStore } from "@/stores/workbenchStore";

export function StatsLab() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
    setLastQueryMs,
  } = useWorkbenchStore();

  const columns = healthReport?.columns ?? [];
  const numericCols = useMemo(
    () => columns.filter((c) => c.logical_type === "numeric"),
    [columns]
  );
  const catCols = useMemo(
    () => columns.filter((c) => c.logical_type === "categorical" || c.logical_type === "text"),
    [columns]
  );

  const [tab, setTab] = useState<"hypothesis" | "diagnostics">("hypothesis");
  const [testName, setTestName] = useState("mann_whitney_u");
  const [valCol, setValCol] = useState("");
  const [grpCol, setGrpCol] = useState("");
  const [catBCol, setCatBCol] = useState("");
  const [hypResult, setHypResult] = useState<HypothesisTestResult | null>(null);

  const [diagKind, setDiagKind] = useState<"vif" | "mutual_info" | "pca">("pca");
  const [diagResult, setDiagResult] = useState<DiagnosticsResult | null>(null);

  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    if (!valCol && numericCols.length > 0) setValCol(numericCols[0].name);
    if (!grpCol && catCols.length > 0) setGrpCol(catCols[0].name);
    if (!catBCol && catCols.length > 1) setCatBCol(catCols[1].name);
  }, [numericCols, catCols, valCol, grpCol, catBCol]);

  const handleRunHypothesis = async () => {
    if (!activeDatasetId) return;
    setLoading(true);
    setErr(null);
    try {
      const params: Record<string, unknown> =
        testName === "chi_square" || testName === "fisher_exact"
          ? { column_a: grpCol, column_b: catBCol || grpCol }
          : { value_column: valCol, group_column: grpCol };
      const res = await runStatsHypothesis({
        dataset_id: activeDatasetId,
        pipeline_id: pipeline?.pipeline_id ?? null,
        node_key:
          activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
        branch: activeBranch,
        mode: computeMode,
        test: testName,
        params,
      });
      setHypResult(res);
      setLastQueryMs(res.query_ms);
    } catch (e) {
      setErr(e instanceof Error ? e.message : "Hypothesis test failed.");
    } finally {
      setLoading(false);
    }
  };

  const handleRunDiagnostics = async () => {
    if (!activeDatasetId) return;
    setLoading(true);
    setErr(null);
    try {
      const cols = numericCols.slice(0, 8).map((c) => c.name);
      const res = await runStatsDiagnostics({
        dataset_id: activeDatasetId,
        pipeline_id: pipeline?.pipeline_id ?? null,
        node_key:
          activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
        branch: activeBranch,
        mode: computeMode,
        kind: diagKind,
        columns: cols,
        target_column: numericCols[0]?.name,
        n_components: Math.min(4, cols.length),
      });
      setDiagResult(res);
      setLastQueryMs(res.query_ms);
    } catch (e) {
      setErr(e instanceof Error ? e.message : "Diagnostics run failed.");
    } finally {
      setLoading(false);
    }
  };

  if (!healthReport) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-[#5C5952]">
        Ingest a dataset in Overview to run hypothesis tests and PCA/VIF diagnostics.
      </div>
    );
  }

  return (
    <div className="flex-1 flex flex-col min-h-0 bg-[#F5F3EC] overflow-y-auto">
      <div className="px-3.5 py-2.5 bg-[#EBE8DE] border-b border-[#C8C3B4] flex flex-wrap items-center justify-between gap-3 shrink-0">
        <div className="flex items-center gap-2">
          <FlaskConical className="w-4 h-4 text-[#D63D22]" />
          <h1 className="text-[12px] font-semibold uppercase tracking-[0.06em]">
            Mathematical &amp; Statistical Lab
          </h1>
          <div className="ml-2 inline-flex rounded-[4px] border border-[#C8C3B4] bg-[#FBFAF6] p-0.5 text-[11px]">
            <button
              type="button"
              onClick={() => setTab("hypothesis")}
              className={`px-2.5 py-0.5 rounded-[3px] cursor-pointer ${
                tab === "hypothesis"
                  ? "bg-[#22211E] text-[#FBFAF6] font-semibold"
                  : "text-[#5C5952]"
              }`}
            >
              Hypothesis Tests
            </button>
            <button
              type="button"
              onClick={() => setTab("diagnostics")}
              className={`px-2.5 py-0.5 rounded-[3px] cursor-pointer ${
                tab === "diagnostics"
                  ? "bg-[#22211E] text-[#FBFAF6] font-semibold"
                  : "text-[#5C5952]"
              }`}
            >
              VIF / Mutual Info / PCA
            </button>
          </div>
        </div>
      </div>

      <div className="p-3.5 space-y-3">
        {err && (
          <div className="p-2.5 rounded-[4px] border border-[#D63D22] bg-[#FDECE9] text-[12px] text-[#D63D22]">
            {err}
          </div>
        )}

        {tab === "hypothesis" ? (
          <>
            <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3 flex flex-wrap items-end gap-3 text-[11px]">
              <label className="flex flex-col gap-1">
                <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                  Test
                </span>
                <select
                  value={testName}
                  onChange={(e) => setTestName(e.target.value)}
                  className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1.5"
                >
                  <optgroup label="Normality">
                    <option value="shapiro_wilk">Shapiro-Wilk</option>
                    <option value="ks_normal">Kolmogorov-Smirnov</option>
                    <option value="anderson_darling">Anderson-Darling</option>
                  </optgroup>
                  <optgroup label="Group Comparisons">
                    <option value="mann_whitney_u">Mann-Whitney U (2 groups)</option>
                    <option value="t_test_ind">Welch t-test (2 groups)</option>
                    <option value="anova_oneway">One-Way ANOVA</option>
                    <option value="kruskal_wallis">Kruskal-Wallis</option>
                  </optgroup>
                  <optgroup label="Categorical">
                    <option value="chi_square">Chi-Square Independence</option>
                    <option value="fisher_exact">Fisher&apos;s Exact (2x2)</option>
                  </optgroup>
                </select>
              </label>

              {testName !== "chi_square" && testName !== "fisher_exact" ? (
                <label className="flex flex-col gap-1">
                  <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                    Numeric Value Column
                  </span>
                  <select
                    value={valCol}
                    onChange={(e) => setValCol(e.target.value)}
                    className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1.5 font-mono-tabular"
                  >
                    {numericCols.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name}
                      </option>
                    ))}
                  </select>
                </label>
              ) : (
                <label className="flex flex-col gap-1">
                  <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                    Categorical B
                  </span>
                  <select
                    value={catBCol}
                    onChange={(e) => setCatBCol(e.target.value)}
                    className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1.5 font-mono-tabular"
                  >
                    {catCols.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name}
                      </option>
                    ))}
                  </select>
                </label>
              )}

              {!["shapiro_wilk", "ks_normal", "anderson_darling"].includes(testName) && (
                <label className="flex flex-col gap-1">
                  <span className="text-[10px] font-semibold uppercase text-[#5C5952]">
                    Grouping / Categorical A
                  </span>
                  <select
                    value={grpCol}
                    onChange={(e) => setGrpCol(e.target.value)}
                    className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1.5 font-mono-tabular"
                  >
                    {catCols.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name}
                      </option>
                    ))}
                  </select>
                </label>
              )}

              <button
                type="button"
                disabled={loading}
                onClick={() => void handleRunHypothesis()}
                className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#D63D22] hover:bg-[#B8321A] text-[#FBFAF6] px-3.5 py-1.5 font-semibold cursor-pointer"
              >
                <Play className="w-3 h-3" />
                <span>{loading ? "Computing..." : "Run Test"}</span>
              </button>
            </div>

            {hypResult && (
              <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#E2DFD5] pb-3">
                  <div>
                    <div className="text-[13px] font-semibold font-mono-tabular">
                      {hypResult.test}
                    </div>
                    <p className="text-[12px] text-[#5C5952] mt-0.5">
                      {hypResult.interpretation}
                    </p>
                  </div>
                  <span
                    className={`px-2.5 py-1 rounded-[4px] text-[11px] font-mono-tabular font-semibold border ${
                      hypResult.significant
                        ? "bg-[#FDECE9] border-[#F2B5A7] text-[#D63D22]"
                        : "bg-[#DCFCE7] border-[#86EFAC] text-[#15803D]"
                    }`}
                  >
                    {hypResult.significant ? "SIGNIFICANT (p < α)" : "NOT SIGNIFICANT"}
                  </span>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 text-[12px] font-mono-tabular">
                  <div className="p-2.5 rounded-[4px] bg-[#F5F3EC] border border-[#E2DFD5]">
                    <div className="text-[10px] text-[#5C5952]">STATISTIC</div>
                    <div className="font-semibold text-[15px]">{hypResult.statistic ?? "—"}</div>
                  </div>
                  <div className="p-2.5 rounded-[4px] bg-[#F5F3EC] border border-[#E2DFD5]">
                    <div className="text-[10px] text-[#5C5952]">P-VALUE</div>
                    <div className="font-semibold text-[15px]">{hypResult.p_value ?? "—"}</div>
                  </div>
                  <div className="p-2.5 rounded-[4px] bg-[#F5F3EC] border border-[#E2DFD5]">
                    <div className="text-[10px] text-[#5C5952]">
                      {hypResult.effect_size?.name ?? "RUNTIME"}
                    </div>
                    <div className="font-semibold text-[15px]">
                      {hypResult.effect_size?.value ?? `${hypResult.query_ms} ms`}
                    </div>
                  </div>
                </div>

                {hypResult.group_summaries && (
                  <div className="overflow-x-auto">
                  <table className="w-full border-collapse text-[11px] font-mono-tabular">
                    <thead>
                      <tr className="bg-[#EBE8DE] border-y border-[#C8C3B4]">
                        <th className="p-2 text-left">Group</th>
                        <th className="p-2 text-right">n</th>
                        <th className="p-2 text-right">Mean</th>
                        <th className="p-2 text-right">Median</th>
                        <th className="p-2 text-right">IQR / Std</th>
                      </tr>
                    </thead>
                    <tbody>
                      {Object.entries(hypResult.group_summaries).map(([g, st]) => (
                        <tr key={g} className="border-b border-[#E2DFD5]">
                          <td className="p-2 font-semibold">{g}</td>
                          <td className="p-2 text-right">{st.n ?? "—"}</td>
                          <td className="p-2 text-right">{st.mean ?? "—"}</td>
                          <td className="p-2 text-right">{st.median ?? "—"}</td>
                          <td className="p-2 text-right">{st.iqr ?? st.std ?? "—"}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                  </div>
                )}
              </div>
            )}
          </>
        ) : (
          <>
            <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3 flex flex-wrap items-center gap-3 text-[11px]">
              <select
                value={diagKind}
                onChange={(e) => setDiagKind(e.target.value as "vif" | "mutual_info" | "pca")}
                className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[4px] px-2.5 py-1.5 font-semibold"
              >
                <option value="pca">PCA (Scree + 2D Projection + Loadings)</option>
                <option value="vif">VIF Multicollinearity Diagnostics</option>
                <option value="mutual_info">Mutual Information Feature Ranking</option>
              </select>
              <button
                type="button"
                disabled={loading}
                onClick={() => void handleRunDiagnostics()}
                className="inline-flex items-center gap-1.5 rounded-[4px] bg-[#D63D22] text-[#FBFAF6] px-3.5 py-1.5 font-semibold cursor-pointer"
              >
                <Play className="w-3 h-3" />
                <span>{loading ? "Running..." : "Compute Diagnostics"}</span>
              </button>
            </div>

            {diagResult && diagResult.kind === "vif" && (
              <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3">
                <table className="w-full border-collapse text-[11.5px] font-mono-tabular">
                  <thead>
                    <tr className="bg-[#EBE8DE] border-b border-[#C8C3B4]">
                      <th className="p-2 text-left">Column</th>
                      <th className="p-2 text-right">VIF</th>
                      <th className="p-2 text-right">Severity</th>
                    </tr>
                  </thead>
                  <tbody>
                    {(diagResult.data.items as { column: string; vif: number | null; severity: string }[]).map((it) => (
                      <tr key={it.column} className="border-b border-[#E2DFD5]">
                        <td className="p-2 font-semibold">{it.column}</td>
                        <td className="p-2 text-right">{it.vif ?? "inf"}</td>
                        <td className="p-2 text-right uppercase">{it.severity}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {diagResult && diagResult.kind === "mutual_info" && (
              <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-3 space-y-2">
                <div className="text-[12px] font-semibold font-mono-tabular">
                  Mutual Information vs {String(diagResult.data.target)} ({String(diagResult.data.task)})
                </div>
                {(diagResult.data.scores as { column: string; mi_score: number }[]).map((s) => (
                  <div key={s.column} className="flex justify-between text-[11px] font-mono-tabular border-b border-[#E2DFD5] py-1">
                    <span>{s.column}</span>
                    <span className="font-semibold">{s.mi_score}</span>
                  </div>
                ))}
              </div>
            )}

            {diagResult && diagResult.kind === "pca" && (
              <div className="rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] p-4 space-y-3">
                <div className="text-[12px] font-semibold font-mono-tabular">
                  PCA Explained Variance Ratio ({diagResult.query_ms} ms)
                </div>
                <div className="flex gap-2 items-end h-[90px] border-b border-[#22211E] pb-1">
                  {(diagResult.data.explained_variance_ratio as number[]).map((r, i) => (
                    <div key={i} className="flex-1 flex flex-col items-center gap-1 h-full justify-end">
                      <span className="text-[10px] font-mono-tabular">{(r * 100).toFixed(1)}%</span>
                      <div
                        className="w-full max-w-[44px] bg-[#1F6FEB] rounded-t-[2px]"
                        style={{ height: `${Math.max(8, Math.round(r * 100))}%` }}
                      />
                      <span className="text-[10px] font-mono-tabular">PC{i + 1}</span>
                    </div>
                  ))}
                </div>
                <div className="text-[11px] font-mono-tabular text-[#5C5952]">
                  2D Projection Sample ({(diagResult.data.projection_2d as [number, number][]).length} pts)
                </div>
                <svg viewBox="0 0 560 180" className="w-full h-[180px] border border-[#E2DFD5] bg-[#F5F3EC] rounded-[4px]">
                  {(() => {
                    const pts = diagResult.data.projection_2d as [number, number][];
                    const xs = pts.map((p) => p[0]);
                    const ys = pts.map((p) => p[1]);
                    const x0 = Math.min(...xs, -1);
                    const x1 = Math.max(...xs, 1);
                    const y0 = Math.min(...ys, -1);
                    const y1 = Math.max(...ys, 1);
                    return pts.map(([px, py], idx) => (
                      <circle
                        key={idx}
                        cx={16 + ((px - x0) / Math.max(1e-9, x1 - x0)) * 528}
                        cy={164 - ((py - y0) / Math.max(1e-9, y1 - y0)) * 148}
                        r={1.8}
                        fill="rgba(214, 61, 34, 0.55)"
                      />
                    ));
                  })()}
                </svg>
              </div>
            )}
          </>
        )}
      </div>
    </div>
  );
}
