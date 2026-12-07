"use client";

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  flexRender,
  getCoreRowModel,
  useReactTable,
  type ColumnDef,
} from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  BarChart2,
  ClipboardCopy,
  Edit3,
  Filter,
  Pin,
  PinOff,
  Sliders,
  Trash2,
  X,
} from "lucide-react";
import type { ColumnProfile, GlobalFilterOp, TableCellPatch } from "@workbench/ts-contracts";
import { fetchArrowWindow, type GridRow } from "@/lib/arrowClient";
import { useWorkbenchStore } from "@/stores/workbenchStore";

const PAGE_SIZE = 500;
const ROW_HEIGHT = 30;
const HEADER_HEIGHT = 38;
const INDEX_GUTTER_WIDTH = 72;
const MAX_DIRECT_VIRTUAL_ROWS = 1_000_000;

const SHORT_TYPE: Record<string, string> = {
  bigint: "i64",
  integer: "i32",
  double: "f64",
  float: "f32",
  varchar: "str",
  boolean: "bool",
  timestamp: "ts",
  date: "date",
};

function getBaseColumnWidth(col: ColumnProfile): number {
  const nameLenWidth = col.name.length * 8 + 78;
  if (col.logical_type === "datetime") return Math.max(192, nameLenWidth);
  if (col.logical_type === "text") return Math.max(180, nameLenWidth);
  if (col.logical_type === "numeric" || col.logical_type === "geo") {
    return Math.max(138, Math.min(210, nameLenWidth));
  }
  return Math.max(140, Math.min(200, nameLenWidth));
}

function parseCellInput(
  raw: string,
  col: ColumnProfile
): string | number | boolean | null {
  const trimmed = raw.trim();
  if (trimmed === "" || trimmed.toLowerCase() === "null") {
    return null;
  }
  const phys = col.physical_type.toLowerCase();
  if (phys.includes("bool")) {
    if (["true", "1", "yes"].includes(trimmed.toLowerCase())) return true;
    if (["false", "0", "no"].includes(trimmed.toLowerCase())) return false;
    return trimmed;
  }
  if (
    col.logical_type === "numeric" ||
    phys.includes("int") ||
    phys.includes("double") ||
    phys.includes("float") ||
    phys.includes("decimal")
  ) {
    const n = Number(trimmed);
    if (Number.isFinite(n)) return n;
  }
  return raw;
}

export function VirtualArrowGrid() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
    selectedColumn,
    selectedColumns,
    selectedRowIndices,
    activeCell,
    pinnedColumns,
    activeFilters,
    sortBy,
    sortDir,
    isExecutingPipeline,
    toggleColumnSelection,
    toggleRowSelection,
    setActiveCell,
    clearSelection,
    togglePinColumn,
    setSort,
    setLastQueryMs,
    setGlobalFilter,
    renameColumnInline,
    patchCellInline,
    dropSelectedRows,
    reorderColumnsInline,
    appendAndExecuteStep,
    openTransformWithPreset,
    plotSelectedColumns,
  } = useWorkbenchStore();

  const baseTotalRows = useMemo(() => {
    if (!healthReport) return 0;
    if (pipeline && activeNodeKey && activeNodeKey !== "src_dataset") {
      const st = pipeline.nodes_status.find((s) => s.node_key === activeNodeKey);
      const branchCnt = st?.row_counts?.[activeBranch];
      if (typeof branchCnt === "number") return branchCnt;
    }
    return computeMode === "sample_50k"
      ? healthReport.sample_row_count
      : healthReport.row_count;
  }, [healthReport, pipeline, activeNodeKey, activeBranch, computeMode]);

  const [filteredTotalRows, setFilteredTotalRows] = useState<number | null>(null);
  const totalRows =
    activeFilters.length > 0 && filteredTotalRows !== null
      ? filteredTotalRows
      : baseTotalRows;

  const [windowStartRow, setWindowStartRow] = useState(0);
  const effectiveWindowRows = Math.min(
    MAX_DIRECT_VIRTUAL_ROWS,
    Math.max(0, totalRows - windowStartRow)
  );

  const pageCacheRef = useRef<Map<number, GridRow[]>>(new Map());
  const inFlightRef = useRef<Set<number>>(new Set());
  const epochAbortRef = useRef<AbortController | null>(null);
  const [cacheVersion, setCacheVersion] = useState(0);
  const [jumpInput, setJumpInput] = useState("");
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const [containerWidth, setContainerWidth] = useState(0);

  // Interactive Excel state
  const [colWidthOverrides, setColWidthOverrides] = useState<Record<string, number>>({});
  const [editingHeaderCol, setEditingHeaderCol] = useState<string | null>(null);
  const [headerDraft, setHeaderDraft] = useState("");
  const [editingCell, setEditingCell] = useState<{ row: number; col: string } | null>(null);
  const [cellDraft, setCellDraft] = useState("");
  const [contextMenu, setContextMenu] = useState<{
    col: string;
    x: number;
    y: number;
  } | null>(null);
  const [quickFilterCol, setQuickFilterCol] = useState<string | null>(null);
  const [quickFilterOp, setQuickFilterOp] = useState<GlobalFilterOp>("eq");
  const [quickFilterVal, setQuickFilterVal] = useState("");
  const [copyToast, setCopyToast] = useState<string | null>(null);
  const draggingColRef = useRef<string | null>(null);

  // Columns ordered with pinnedColumns sticky on the left
  const orderedCols = useMemo(() => {
    const raw = healthReport?.columns ?? [];
    if (pinnedColumns.length === 0) return raw;
    const pinnedSet = new Set(pinnedColumns);
    const left = pinnedColumns
      .map((name) => raw.find((c) => c.name === name))
      .filter((c): c is ColumnProfile => Boolean(c));
    const rest = raw.filter((c) => !pinnedSet.has(c.name));
    return [...left, ...rest];
  }, [healthReport?.columns, pinnedColumns]);

  // Patched cell markers from upstream patch_cells DAG nodes
  const patchedCellKeys = useMemo(() => {
    const set = new Set<string>();
    if (!pipeline) return set;
    for (const node of pipeline.nodes) {
      if (node.is_disabled || node.op_name !== "patch_cells") continue;
      const patches = node.params?.patches;
      if (!Array.isArray(patches)) continue;
      for (const p of patches as TableCellPatch[]) {
        set.add(`${p.row_index}:${p.column}`);
      }
    }
    return set;
  }, [pipeline]);

  // Measure viewport width
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el) return;
    const update = () => setContainerWidth(el.clientWidth);
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  // Reset cache when dataset, active DAG step, filters, or sort change
  const pipelineRevision = pipeline?.revision ?? 0;
  useEffect(() => {
    epochAbortRef.current?.abort();
    epochAbortRef.current = new AbortController();
    pageCacheRef.current.clear();
    inFlightRef.current.clear();
    setFilteredTotalRows(null);
    setWindowStartRow(0);
    setCacheVersion((v) => v + 1);
    if (scrollContainerRef.current) {
      scrollContainerRef.current.scrollTop = 0;
    }
    return () => {
      epochAbortRef.current?.abort();
    };
  }, [
    activeDatasetId,
    activeNodeKey,
    activeBranch,
    computeMode,
    sortBy,
    sortDir,
    pipelineRevision,
    activeFilters,
  ]);

  // Close context menu on outside click
  useEffect(() => {
    if (!contextMenu) return;
    const close = () => setContextMenu(null);
    window.addEventListener("click", close);
    return () => window.removeEventListener("click", close);
  }, [contextMenu]);

  const loadPage = useCallback(
    async (pageIndex: number) => {
      if (!activeDatasetId || pageIndex < 0) return;
      const offset = pageIndex * PAGE_SIZE;
      if (totalRows > 0 && offset >= totalRows) return;
      if (
        pageCacheRef.current.has(pageIndex) ||
        inFlightRef.current.has(pageIndex)
      ) {
        return;
      }

      const signal = epochAbortRef.current?.signal;
      inFlightRef.current.add(pageIndex);
      try {
        const result = await fetchArrowWindow(activeDatasetId, {
          offset,
          limit: PAGE_SIZE,
          mode: computeMode,
          pipelineId: pipeline?.pipeline_id ?? null,
          nodeId:
            activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
          branch: activeBranch,
          sortBy,
          sortDir,
          filters: activeFilters,
          signal,
        });
        if (signal?.aborted) return;
        if (activeFilters.length > 0) {
          setFilteredTotalRows(result.totalRows);
        }
        if (pageCacheRef.current.size > 40) {
          const oldestKey = pageCacheRef.current.keys().next().value;
          if (oldestKey !== undefined) {
            pageCacheRef.current.delete(oldestKey);
          }
        }
        pageCacheRef.current.set(pageIndex, result.rows);
        setLastQueryMs(result.queryMs);
        setCacheVersion((v) => v + 1);
      } catch {
        // Ignore transient aborted/failed page loads
      } finally {
        inFlightRef.current.delete(pageIndex);
      }
    },
    [
      activeDatasetId,
      totalRows,
      computeMode,
      pipeline?.pipeline_id,
      activeNodeKey,
      activeBranch,
      sortBy,
      sortDir,
      activeFilters,
      setLastQueryMs,
    ]
  );

  const rowVirtualizer = useVirtualizer({
    count: effectiveWindowRows,
    getScrollElement: () => scrollContainerRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 18,
  });

  const virtualItems = rowVirtualizer.getVirtualItems();

  useEffect(() => {
    if (!activeDatasetId || virtualItems.length === 0) return;
    const firstAbs = windowStartRow + virtualItems[0].index;
    const lastAbs =
      windowStartRow + virtualItems[virtualItems.length - 1].index;

    const startPage = Math.floor(firstAbs / PAGE_SIZE);
    const endPage = Math.floor(lastAbs / PAGE_SIZE);

    for (let p = startPage; p <= endPage + 1; p++) {
      void loadPage(p);
    }
  }, [activeDatasetId, virtualItems, windowStartRow, loadPage]);

  useEffect(() => {
    if (activeDatasetId && (totalRows > 0 || activeFilters.length > 0)) {
      void loadPage(Math.floor(windowStartRow / PAGE_SIZE));
    }
  }, [activeDatasetId, totalRows, windowStartRow, activeFilters.length, loadPage]);

  const getRowData = useCallback((absRow: number): GridRow | null => {
    const pageIdx = Math.floor(absRow / PAGE_SIZE);
    const rowInPage = absRow % PAGE_SIZE;
    return pageCacheRef.current.get(pageIdx)?.[rowInPage] ?? null;
  }, []);

  const visibleRows = useMemo(() => {
    void cacheVersion;
    return virtualItems.map((vi) => {
      const absRow = windowStartRow + vi.index;
      return {
        absRow,
        virtualItem: vi,
        data: getRowData(absRow),
      };
    });
  }, [virtualItems, windowStartRow, cacheVersion, getRowData]);

  // Exact pixel widths shared 1:1 between header cells and body cells
  const resolvedWidths = useMemo(() => {
    const map = new Map<string, number>();
    if (orderedCols.length === 0) return map;
    const baseWidths = orderedCols.map(
      (c) => colWidthOverrides[c.name] ?? getBaseColumnWidth(c)
    );
    const totalBase =
      INDEX_GUTTER_WIDTH + baseWidths.reduce((acc, w) => acc + w, 0);

    const extra =
      containerWidth > totalBase && orderedCols.length > 0
        ? Math.floor((containerWidth - totalBase) / orderedCols.length)
        : 0;
    const remainder =
      containerWidth > totalBase && orderedCols.length > 0
        ? (containerWidth - totalBase) % orderedCols.length
        : 0;

    orderedCols.forEach((col, i) => {
      const hasOverride = col.name in colWidthOverrides;
      map.set(
        col.name,
        hasOverride
          ? baseWidths[i]
          : baseWidths[i] + extra + (i === orderedCols.length - 1 ? remainder : 0)
      );
    });
    return map;
  }, [orderedCols, colWidthOverrides, containerWidth]);

  // Cumulative sticky left offsets for pinned columns
  const pinnedLeftMap = useMemo(() => {
    const offsets = new Map<string, number>();
    let acc = INDEX_GUTTER_WIDTH;
    for (const c of orderedCols) {
      if (!pinnedColumns.includes(c.name)) break;
      offsets.set(c.name, acc);
      acc += resolvedWidths.get(c.name) ?? 140;
    }
    return offsets;
  }, [orderedCols, pinnedColumns, resolvedWidths]);

  const totalTableWidth = useMemo(() => {
    let sum = INDEX_GUTTER_WIDTH;
    for (const c of orderedCols) {
      sum += resolvedWidths.get(c.name) ?? 140;
    }
    return sum;
  }, [orderedCols, resolvedWidths]);

  const startResizeColumn = (colName: string, e: React.MouseEvent) => {
    e.preventDefault();
    e.stopPropagation();
    const startX = e.clientX;
    const initialW = resolvedWidths.get(colName) ?? 150;
    const onMove = (ev: MouseEvent) => {
      const nextW = Math.max(90, Math.min(600, initialW + (ev.clientX - startX)));
      setColWidthOverrides((prev) => ({ ...prev, [colName]: nextW }));
    };
    const onUp = () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  };

  const beginHeaderRename = (colName: string) => {
    setEditingHeaderCol(colName);
    setHeaderDraft(colName);
    setContextMenu(null);
  };

  const commitHeaderRename = async () => {
    if (!editingHeaderCol) return;
    const oldName = editingHeaderCol;
    const nextName = headerDraft.trim();
    setEditingHeaderCol(null);
    if (nextName && nextName !== oldName) {
      await renameColumnInline(oldName, nextName);
    }
  };

  const beginCellEdit = useCallback(
    (absRow: number, colName: string) => {
      const row = getRowData(absRow);
      if (!row) return;
      const v = row[colName];
      setEditingCell({ row: absRow, col: colName });
      setCellDraft(v === null || v === undefined ? "" : String(v));
    },
    [getRowData]
  );

  const commitCellEdit = async () => {
    if (!editingCell || !healthReport) return;
    const { row, col } = editingCell;
    const colProf = healthReport.columns.find((c) => c.name === col);
    const existingRow = getRowData(row);
    const oldVal = existingRow?.[col] ?? null;
    const nextVal = colProf ? parseCellInput(cellDraft, colProf) : cellDraft;
    setEditingCell(null);
    if (nextVal !== oldVal) {
      await patchCellInline(row, col, nextVal);
    }
  };

  const handleCopyTsv = useCallback(async () => {
    if (!healthReport) return;
    const targetCols =
      selectedColumns.length > 0
        ? selectedColumns
        : activeCell
          ? [activeCell.col]
          : selectedColumn
            ? [selectedColumn]
            : orderedCols.map((c) => c.name);
    const targetRows =
      selectedRowIndices.length > 0
        ? selectedRowIndices
        : activeCell
          ? [activeCell.row]
          : visibleRows.slice(0, 50).map((r) => r.absRow);

    if (targetCols.length === 0 || targetRows.length === 0) return;

    const header = targetCols.join("\t");
    const lines = targetRows.map((rIdx) => {
      const rowData = getRowData(rIdx);
      return targetCols
        .map((c) => {
          const v = rowData?.[c];
          return v === null || v === undefined ? "" : String(v);
        })
        .join("\t");
    });
    const tsv = [header, ...lines].join("\n");
    try {
      await navigator.clipboard.writeText(tsv);
      setCopyToast(`Copied ${targetRows.length}×${targetCols.length} TSV`);
      window.setTimeout(() => setCopyToast(null), 1800);
    } catch {
      // ignore clipboard permission blocks
    }
  }, [
    healthReport,
    selectedColumns,
    activeCell,
    selectedColumn,
    orderedCols,
    selectedRowIndices,
    visibleRows,
    getRowData,
  ]);

  // Grid-scoped keyboard shortcuts (Arrow nav, Tab, F2/Enter edit, Delete->null, Ctrl+C)
  const handleGridKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    const tag = (e.target as HTMLElement | null)?.tagName ?? "";
    if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
      return;
    }
    if (editingCell || editingHeaderCol) return;

    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "c") {
      e.preventDefault();
      void handleCopyTsv();
      return;
    }

    if (e.key === "Escape") {
      clearSelection();
      setContextMenu(null);
      return;
    }

    if (orderedCols.length === 0 || totalRows === 0) return;

    const curRow = activeCell?.row ?? 0;
    const curCol = activeCell?.col ?? selectedColumn ?? orderedCols[0].name;
    const colIdx = Math.max(
      0,
      orderedCols.findIndex((c) => c.name === curCol)
    );

    if (e.key === "ArrowDown") {
      e.preventDefault();
      const nextR = Math.min(totalRows - 1, curRow + 1);
      setActiveCell({ row: nextR, col: curCol });
      if (nextR - windowStartRow >= 0 && nextR - windowStartRow < effectiveWindowRows) {
        rowVirtualizer.scrollToIndex(nextR - windowStartRow, { align: "auto" });
      }
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      const nextR = Math.max(0, curRow - 1);
      setActiveCell({ row: nextR, col: curCol });
      if (nextR - windowStartRow >= 0 && nextR - windowStartRow < effectiveWindowRows) {
        rowVirtualizer.scrollToIndex(nextR - windowStartRow, { align: "auto" });
      }
    } else if (e.key === "ArrowRight" || (e.key === "Tab" && !e.shiftKey)) {
      e.preventDefault();
      const nextC = orderedCols[Math.min(orderedCols.length - 1, colIdx + 1)].name;
      setActiveCell({ row: curRow, col: nextC });
      toggleColumnSelection(nextC, "single");
    } else if (e.key === "ArrowLeft" || (e.key === "Tab" && e.shiftKey)) {
      e.preventDefault();
      const prevC = orderedCols[Math.max(0, colIdx - 1)].name;
      setActiveCell({ row: curRow, col: prevC });
      toggleColumnSelection(prevC, "single");
    } else if ((e.key === "Enter" || e.key === "F2") && activeCell) {
      e.preventDefault();
      beginCellEdit(activeCell.row, activeCell.col);
    } else if ((e.key === "Delete" || e.key === "Backspace") && activeCell) {
      e.preventDefault();
      void patchCellInline(activeCell.row, activeCell.col, null);
    }
  };

  // Excel-style footer aggregate stats for selected cells / rows / columns
  const selectionStats = useMemo(() => {
    void cacheVersion;
    const colsToCheck =
      selectedColumns.length > 0
        ? selectedColumns
        : activeCell
          ? [activeCell.col]
          : [];
    if (colsToCheck.length === 0 && selectedRowIndices.length === 0) return null;

    const sampleRows =
      selectedRowIndices.length > 0
        ? selectedRowIndices
        : Array.from(
            { length: Math.min(200, visibleRows.length) },
            (_, idx) => visibleRows[idx]?.absRow
          ).filter((n): n is number => typeof n === "number");

    let count = 0;
    let nulls = 0;
    let numCount = 0;
    let sum = 0;
    let min = Infinity;
    let max = -Infinity;

    for (const rIdx of sampleRows) {
      const row = getRowData(rIdx);
      if (!row) continue;
      for (const c of colsToCheck) {
        count += 1;
        const val = row[c];
        if (val === null || val === undefined) {
          nulls += 1;
        } else if (typeof val === "number" && Number.isFinite(val)) {
          numCount += 1;
          sum += val;
          if (val < min) min = val;
          if (val > max) max = val;
        }
      }
    }
    if (count === 0) return null;
    return {
      count,
      nulls,
      numCount,
      sum,
      avg: numCount > 0 ? sum / numCount : null,
      min: numCount > 0 ? min : null,
      max: numCount > 0 ? max : null,
    };
  }, [
    cacheVersion,
    selectedColumns,
    selectedRowIndices,
    activeCell,
    visibleRows,
    getRowData,
  ]);

  const columns = useMemo<ColumnDef<(typeof visibleRows)[number]>[]>(() => {
    if (!healthReport) return [];
    const indexCol: ColumnDef<(typeof visibleRows)[number]> = {
      id: "__row_index",
      header: () => (
        <button
          type="button"
          onClick={() => clearSelection()}
          title="Row index (click to clear selection)"
          className="text-[#5C5952] hover:text-[#22211E] font-mono-tabular text-[10px] tracking-[0.06em] uppercase w-full text-right cursor-pointer"
        >
          Row
        </button>
      ),
      size: INDEX_GUTTER_WIDTH,
      cell: ({ row }) => {
        const isRowSel = selectedRowIndices.includes(row.original.absRow);
        return (
          <button
            type="button"
            onClick={(e) => {
              e.stopPropagation();
              const mode = e.shiftKey
                ? "range"
                : e.ctrlKey || e.metaKey
                  ? "toggle"
                  : "single";
              toggleRowSelection(row.original.absRow, mode);
            }}
            className={`font-mono-tabular text-[11px] block w-full text-right cursor-pointer ${
              isRowSel ? "font-bold text-[#D63D22]" : "text-[#5C5952]"
            }`}
          >
            {(row.original.absRow + 1).toLocaleString()}
          </button>
        );
      },
    };

    const dataCols: ColumnDef<(typeof visibleRows)[number]>[] =
      orderedCols.map((col) => {
        const isNumeric = col.logical_type === "numeric";
        const physShort =
          SHORT_TYPE[col.physical_type.split("(")[0]] ??
          col.physical_type.slice(0, 5);
        const colWidth = resolvedWidths.get(col.name) ?? 144;
        const isPinned = pinnedColumns.includes(col.name);

        return {
          id: col.name,
          accessorFn: (r) => (r.data ? r.data[col.name] : undefined),
          size: colWidth,
          header: () => {
            const isSorted = sortBy === col.name;
            const isEditingH = editingHeaderCol === col.name;

            if (isEditingH) {
              return (
                <input
                  autoFocus
                  type="text"
                  value={headerDraft}
                  onChange={(e) => setHeaderDraft(e.target.value)}
                  onBlur={() => void commitHeaderRename()}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") {
                      e.preventDefault();
                      void commitHeaderRename();
                    } else if (e.key === "Escape") {
                      e.preventDefault();
                      setEditingHeaderCol(null);
                    }
                  }}
                  className="w-full bg-[#FBFAF6] border border-[#D63D22] rounded-[3px] px-1.5 py-0.5 text-[11px] font-semibold text-[#22211E] focus:outline-none"
                />
              );
            }

            return (
              <div
                draggable
                onDragStart={() => {
                  draggingColRef.current = col.name;
                }}
                onDragOver={(e) => e.preventDefault()}
                onDrop={(e) => {
                  e.preventDefault();
                  const srcCol = draggingColRef.current;
                  draggingColRef.current = null;
                  if (!srcCol || srcCol === col.name) return;
                  const names = orderedCols.map((c) => c.name);
                  const fromIdx = names.indexOf(srcCol);
                  const toIdx = names.indexOf(col.name);
                  if (fromIdx === -1 || toIdx === -1) return;
                  names.splice(fromIdx, 1);
                  names.splice(toIdx, 0, srcCol);
                  void reorderColumnsInline(names);
                }}
                onContextMenu={(e) => {
                  e.preventDefault();
                  e.stopPropagation();
                  setContextMenu({ col: col.name, x: e.clientX, y: e.clientY });
                }}
                onDoubleClick={(e) => {
                  e.stopPropagation();
                  beginHeaderRename(col.name);
                }}
                className="relative flex items-center justify-between gap-1 w-full h-full min-w-0 pr-1.5"
              >
                <button
                  type="button"
                  onClick={(e) => {
                    const mode = e.shiftKey
                      ? "range"
                      : e.ctrlKey || e.metaKey
                        ? "toggle"
                        : "single";
                    toggleColumnSelection(col.name, mode);
                  }}
                  className="flex items-center gap-1 min-w-0 flex-1 text-left cursor-pointer"
                  title={`${col.name} (${col.physical_type}) · Double-click to rename`}
                >
                  {isPinned && (
                    <Pin className="w-2.5 h-2.5 shrink-0 text-[#D63D22]" />
                  )}
                  <span className="truncate font-semibold text-[#22211E]">
                    {col.name}
                  </span>
                  <span className="shrink-0 text-[9px] font-mono-tabular px-1 py-[1px] rounded-[3px] bg-[#DFDCD0] text-[#5C5952]">
                    {physShort}
                  </span>
                </button>
                <button
                  type="button"
                  aria-label={`Sort by ${col.name}`}
                  onClick={(e) => {
                    e.stopPropagation();
                    setSort(col.name);
                  }}
                  className="shrink-0 p-1 rounded-[3px] hover:bg-[#DFDCD0] cursor-pointer"
                >
                  {isSorted ? (
                    sortDir === "asc" ? (
                      <ArrowUp className="w-3 h-3 text-[#D63D22]" />
                    ) : (
                      <ArrowDown className="w-3 h-3 text-[#D63D22]" />
                    )
                  ) : (
                    <ArrowUpDown className="w-3 h-3 text-[#78746A]" />
                  )}
                </button>
                {/* Drag Resize Handle */}
                <div
                  role="separator"
                  aria-orientation="vertical"
                  onMouseDown={(e) => startResizeColumn(col.name, e)}
                  className="absolute right-[-6px] top-0 bottom-0 w-[6px] cursor-col-resize hover:bg-[#D63D22]/40 z-10"
                />
              </div>
            );
          },
          cell: ({ row }) => {
            const absRow = row.original.absRow;
            const isEditingC =
              editingCell?.row === absRow && editingCell.col === col.name;

            if (isEditingC) {
              return (
                <input
                  autoFocus
                  type="text"
                  value={cellDraft}
                  onChange={(e) => setCellDraft(e.target.value)}
                  onBlur={() => void commitCellEdit()}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") {
                      e.preventDefault();
                      void commitCellEdit();
                    } else if (e.key === "Escape") {
                      e.preventDefault();
                      setEditingCell(null);
                    }
                  }}
                  className="w-full bg-[#FBFAF6] border border-[#D63D22] rounded-[2px] px-1 py-0.5 text-[11.5px] font-mono-tabular text-[#22211E] focus:outline-none"
                />
              );
            }

            if (!row.original.data) {
              return (
                <span
                  className={`inline-block h-3 w-20 rounded-[2px] bg-[#EBE8DE] animate-pulse ${
                    isNumeric ? "ml-auto" : ""
                  }`}
                />
              );
            }
            const val = row.original.data[col.name];
            if (val === null || val === undefined) {
              return (
                <span
                  className={`inline-block px-1.5 py-[1px] rounded-[3px] bg-[#EBE8DE] text-[#78746A] font-mono-tabular text-[10px] ${
                    isNumeric ? "ml-auto" : ""
                  }`}
                >
                  null
                </span>
              );
            }
            return (
              <span
                className={`font-mono-tabular text-[11.5px] text-[#22211E] truncate block w-full ${
                  isNumeric ? "text-right" : "text-left"
                }`}
              >
                {String(val)}
              </span>
            );
          },
        };
      });

    return [indexCol, ...dataCols];
  }, [
    healthReport,
    orderedCols,
    resolvedWidths,
    pinnedColumns,
    sortBy,
    sortDir,
    selectedRowIndices,
    editingHeaderCol,
    headerDraft,
    editingCell,
    cellDraft,
    clearSelection,
    toggleRowSelection,
    toggleColumnSelection,
    setSort,
    reorderColumnsInline,
  ]);

  const table = useReactTable({
    data: visibleRows,
    columns,
    getCoreRowModel: getCoreRowModel(),
  });

  const handleJumpToRow = (e: React.FormEvent) => {
    e.preventDefault();
    const targetOneBased = Number.parseInt(jumpInput.replace(/,/g, ""), 10);
    if (!Number.isFinite(targetOneBased) || targetOneBased < 1) return;
    const targetZero = Math.min(totalRows - 1, targetOneBased - 1);

    if (
      targetZero < windowStartRow ||
      targetZero >= windowStartRow + MAX_DIRECT_VIRTUAL_ROWS
    ) {
      const alignedWindow =
        Math.floor(targetZero / MAX_DIRECT_VIRTUAL_ROWS) *
        MAX_DIRECT_VIRTUAL_ROWS;
      setWindowStartRow(alignedWindow);
      requestAnimationFrame(() => {
        rowVirtualizer.scrollToIndex(targetZero - alignedWindow, {
          align: "start",
        });
      });
    } else {
      rowVirtualizer.scrollToIndex(targetZero - windowStartRow, {
        align: "start",
      });
    }
  };

  if (!healthReport) return null;

  const firstVisibleAbs =
    virtualItems.length > 0 ? windowStartRow + virtualItems[0].index + 1 : 0;
  const lastVisibleAbs =
    virtualItems.length > 0
      ? windowStartRow + virtualItems[virtualItems.length - 1].index + 1
      : 0;

  return (
    <div
      tabIndex={0}
      onKeyDown={handleGridKeyDown}
      className="relative flex-1 flex flex-col min-h-0 min-w-0 overflow-hidden p-2.5 bg-[#F5F3EC] outline-none"
    >
      {/* Multi-Column / Multi-Row Floating Action Bar */}
      {(selectedColumns.length > 1 || selectedRowIndices.length > 0) && (
        <div className="mb-1.5 px-2.5 py-1.5 rounded-[5px] border border-[#22211E] bg-[#22211E] text-[#FBFAF6] flex flex-wrap items-center justify-between gap-2 text-[11px] shrink-0">
          <div className="flex items-center gap-2 font-mono-tabular">
            <span className="font-semibold">
              {selectedRowIndices.length > 0
                ? `${selectedRowIndices.length} row(s) selected`
                : `${selectedColumns.length} columns selected`}
            </span>
          </div>
          <div className="flex flex-wrap items-center gap-1.5">
            {selectedRowIndices.length > 0 && (
              <button
                type="button"
                disabled={isExecutingPipeline}
                onClick={() => void dropSelectedRows(selectedRowIndices)}
                className="inline-flex items-center gap-1 rounded-[3px] bg-[#D63D22] hover:bg-[#B8321A] px-2 py-0.5 text-[10.5px] font-semibold cursor-pointer"
              >
                <Trash2 className="w-3 h-3" />
                <span>Drop Rows</span>
              </button>
            )}
            {selectedColumns.length > 1 && (
              <>
                <button
                  type="button"
                  onClick={() => openTransformWithPreset("scale_numeric", selectedColumns)}
                  className="inline-flex items-center gap-1 rounded-[3px] bg-[#35332D] hover:bg-[#49463E] border border-[#524E45] px-2 py-0.5 text-[10.5px] cursor-pointer"
                >
                  <Sliders className="w-3 h-3" />
                  <span>Scale</span>
                </button>
                <button
                  type="button"
                  onClick={() =>
                    openTransformWithPreset("normalize_sentinels", selectedColumns)
                  }
                  className="inline-flex items-center gap-1 rounded-[3px] bg-[#35332D] hover:bg-[#49463E] border border-[#524E45] px-2 py-0.5 text-[10.5px] cursor-pointer"
                >
                  <span>Normalize Sentinels</span>
                </button>
                <button
                  type="button"
                  onClick={() => plotSelectedColumns(selectedColumns)}
                  className="inline-flex items-center gap-1 rounded-[3px] bg-[#35332D] hover:bg-[#49463E] border border-[#524E45] px-2 py-0.5 text-[10.5px] cursor-pointer"
                >
                  <BarChart2 className="w-3 h-3" />
                  <span>Plot Selected</span>
                </button>
                <button
                  type="button"
                  disabled={isExecutingPipeline}
                  onClick={() =>
                    void appendAndExecuteStep({
                      node_key: `drop_${Date.now().toString(36).slice(-4)}`,
                      category: "stateless_transform",
                      op_name: "drop_columns",
                      label: `Drop ${selectedColumns.length} cols`,
                      params: { columns: selectedColumns },
                    })
                  }
                  className="inline-flex items-center gap-1 rounded-[3px] bg-[#D63D22] hover:bg-[#B8321A] px-2 py-0.5 text-[10.5px] font-semibold cursor-pointer"
                >
                  <Trash2 className="w-3 h-3" />
                  <span>Drop Cols</span>
                </button>
              </>
            )}
            <button
              type="button"
              onClick={() => void handleCopyTsv()}
              className="inline-flex items-center gap-1 rounded-[3px] bg-[#35332D] hover:bg-[#49463E] border border-[#524E45] px-2 py-0.5 text-[10.5px] cursor-pointer"
            >
              <ClipboardCopy className="w-3 h-3" />
              <span>Copy TSV</span>
            </button>
            <button
              type="button"
              onClick={() => clearSelection()}
              aria-label="Clear selection"
              className="p-0.5 text-[#A8A396] hover:text-[#FBFAF6] cursor-pointer"
            >
              <X className="w-3.5 h-3.5" />
            </button>
          </div>
        </div>
      )}

      {/* Quick Filter Popover when launched from Header Context Menu */}
      {quickFilterCol && (
        <div className="mb-1.5 px-2.5 py-1.5 rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] flex flex-wrap items-center gap-2 text-[11px] shrink-0">
          <Filter className="w-3.5 h-3.5 text-[#D63D22]" />
          <span className="font-mono-tabular font-semibold">{quickFilterCol}</span>
          <select
            value={quickFilterOp}
            onChange={(e) => setQuickFilterOp(e.target.value as GlobalFilterOp)}
            className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[3px] px-1.5 py-0.5"
          >
            <option value="eq">equals (=)</option>
            <option value="gt">greater (&gt;)</option>
            <option value="lt">less (&lt;)</option>
          </select>
          <input
            autoFocus
            type="text"
            value={quickFilterVal}
            onChange={(e) => setQuickFilterVal(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && quickFilterVal.trim() !== "") {
                setGlobalFilter({
                  column: quickFilterCol,
                  op: quickFilterOp,
                  value: quickFilterVal.trim(),
                });
                setQuickFilterCol(null);
              } else if (e.key === "Escape") {
                setQuickFilterCol(null);
              }
            }}
            placeholder="Filter value..."
            className="bg-[#F5F3EC] border border-[#C8C3B4] rounded-[3px] px-2 py-0.5 font-mono-tabular w-40"
          />
          <button
            type="button"
            onClick={() => {
              if (quickFilterVal.trim() !== "") {
                setGlobalFilter({
                  column: quickFilterCol,
                  op: quickFilterOp,
                  value: quickFilterVal.trim(),
                });
              }
              setQuickFilterCol(null);
            }}
            className="rounded-[3px] bg-[#22211E] text-[#FBFAF6] px-2 py-0.5 font-semibold cursor-pointer"
          >
            Apply Filter
          </button>
          <button
            type="button"
            onClick={() => setQuickFilterCol(null)}
            className="text-[#5C5952] hover:text-[#22211E] cursor-pointer"
          >
            Cancel
          </button>
        </div>
      )}

      <div className="flex-1 flex flex-col min-h-0 min-w-0 rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] overflow-hidden">
        {/* Virtualised Scroll Container */}
        <div
          ref={scrollContainerRef}
          className="flex-1 overflow-auto relative min-h-0 min-w-0 isolate"
        >
          <div
            style={{
              height: `${rowVirtualizer.getTotalSize() + HEADER_HEIGHT}px`,
              width: `${totalTableWidth}px`,
              position: "relative",
            }}
          >
            {/* Sticky Table Header */}
            <div
              style={{ height: `${HEADER_HEIGHT}px`, width: `${totalTableWidth}px` }}
              className="sticky top-0 z-20 flex bg-[#EBE8DE] border-b border-[#B8B3A4]"
            >
              {table.getHeaderGroups().map((hg) =>
                hg.headers.map((header) => {
                  const colId = header.column.id;
                  const isIndex = colId === "__row_index";
                  const isSel =
                    selectedColumns.includes(colId) || selectedColumn === colId;
                  const width = header.getSize();
                  const pinOffset = pinnedLeftMap.get(colId);
                  const style: React.CSSProperties = {
                    width,
                    minWidth: width,
                    maxWidth: width,
                    ...(pinOffset !== undefined
                      ? { position: "sticky", left: pinOffset, zIndex: 25 }
                      : {}),
                  };
                  return (
                    <div
                      key={header.id}
                      style={style}
                      className={`shrink-0 px-3 flex items-center text-[11px] border-r last:border-r-0 border-[#D2CEC0] ${
                        isIndex
                          ? "sticky left-0 z-30 bg-[#E4E0D4] justify-end border-r-[#B8B3A4]"
                          : isSel
                            ? "bg-[#FDECE9]"
                            : pinOffset !== undefined
                              ? "bg-[#E6E2D6]"
                              : "bg-[#EBE8DE]"
                      }`}
                    >
                      {flexRender(
                        header.column.columnDef.header,
                        header.getContext()
                      )}
                    </div>
                  );
                })
              )}
            </div>

            {/* Virtualised Rows */}
            {table.getRowModel().rows.map((row) => {
              const vi = row.original.virtualItem;
              const absRow = row.original.absRow;
              const isRowSel = selectedRowIndices.includes(absRow);
              const isOdd = absRow % 2 === 1;
              const baseRowBg = isRowSel
                ? "bg-[#FDECE9]/70"
                : isOdd
                  ? "bg-[#F7F5EE]"
                  : "bg-[#FBFAF6]";

              return (
                <div
                  key={absRow}
                  style={{
                    position: "absolute",
                    top: 0,
                    left: 0,
                    width: `${totalTableWidth}px`,
                    height: `${vi.size}px`,
                    transform: `translateY(${vi.start + HEADER_HEIGHT}px)`,
                  }}
                  className={`flex border-b border-[#E7E4DA] hover:bg-[#EFECE2] ${baseRowBg}`}
                >
                  {row.getVisibleCells().map((cell) => {
                    const colId = cell.column.id;
                    const isIndex = colId === "__row_index";
                    const isColSel =
                      selectedColumns.includes(colId) || selectedColumn === colId;
                    const isActive =
                      activeCell?.row === absRow && activeCell.col === colId;
                    const isPatched = patchedCellKeys.has(`${absRow}:${colId}`);
                    const width = cell.column.getSize();
                    const pinOffset = pinnedLeftMap.get(colId);

                    const style: React.CSSProperties = {
                      width,
                      minWidth: width,
                      maxWidth: width,
                      ...(pinOffset !== undefined
                        ? { position: "sticky", left: pinOffset, zIndex: 8 }
                        : {}),
                    };

                    return (
                      <div
                        key={cell.id}
                        style={style}
                        onClick={() => {
                          if (!isIndex) {
                            setActiveCell({ row: absRow, col: colId });
                            toggleColumnSelection(colId, "single");
                          }
                        }}
                        onDoubleClick={(e) => {
                          if (!isIndex) {
                            e.stopPropagation();
                            beginCellEdit(absRow, colId);
                          }
                        }}
                        className={`relative shrink-0 px-3 flex items-center border-r last:border-r-0 border-[#E7E4DA] overflow-hidden ${
                          isIndex
                            ? "sticky left-0 z-10 bg-[#F0EDE3] border-r-[#C8C3B4]"
                            : isActive
                              ? "ring-2 ring-inset ring-[#D63D22] bg-[#FBFAF6] cursor-cell"
                              : isColSel
                                ? "bg-[#FDECE9]/55 cursor-pointer"
                                : pinOffset !== undefined
                                  ? "bg-[#F4F1E8] cursor-pointer"
                                  : "cursor-pointer"
                        }`}
                      >
                        {isPatched && (
                          <span
                            title="Edited cell patch"
                            className="absolute top-0 right-0 w-0 h-0 border-t-[6px] border-t-[#D63D22] border-l-[6px] border-l-transparent pointer-events-none"
                          />
                        )}
                        {flexRender(
                          cell.column.columnDef.cell,
                          cell.getContext()
                        )}
                      </div>
                    );
                  })}
                </div>
              );
            })}
          </div>
        </div>

        {/* Excel-Style Grid Status & Selection Aggregates Footer */}
        <div className="h-[34px] shrink-0 bg-[#EBE8DE] border-t border-[#C8C3B4] px-3 flex items-center justify-between gap-2 text-[11px] font-mono-tabular text-[#5C5952]">
          <div className="flex items-center gap-2.5 min-w-0 overflow-hidden">
            <span className="text-[#22211E] font-semibold whitespace-nowrap shrink-0">
              Rows {firstVisibleAbs.toLocaleString()}–
              {lastVisibleAbs.toLocaleString()} of {totalRows.toLocaleString()}
            </span>
            {selectionStats && (
              <span className="hidden md:inline-flex items-center gap-2 text-[10.5px] text-[#22211E] bg-[#FBFAF6] border border-[#C8C3B4] rounded-[3px] px-2 py-0.5 truncate">
                <span>Sel: {selectionStats.count}</span>
                <span className="text-[#5C5952]">Nulls: {selectionStats.nulls}</span>
                {selectionStats.avg !== null && (
                  <>
                    <span>Sum: {selectionStats.sum.toFixed(2)}</span>
                    <span>Avg: {selectionStats.avg.toFixed(2)}</span>
                    <span>Min: {selectionStats.min?.toFixed(2)}</span>
                    <span>Max: {selectionStats.max?.toFixed(2)}</span>
                  </>
                )}
              </span>
            )}
            {copyToast && (
              <span className="text-[10.5px] font-semibold text-[#15803D] bg-[#ECFDF5] border border-[#A7F3D0] rounded-[3px] px-2 py-0.5 shrink-0">
                {copyToast}
              </span>
            )}
          </div>

          <form onSubmit={handleJumpToRow} className="flex items-center gap-1.5 shrink-0">
            <label htmlFor="jump-row-input" className="hidden @[480px]:inline text-[10px] uppercase whitespace-nowrap">
              Jump row
            </label>
            <input
              id="jump-row-input"
              type="text"
              value={jumpInput}
              onChange={(e) => setJumpInput(e.target.value)}
              placeholder={totalRows.toLocaleString()}
              className="w-20 @[480px]:w-24 bg-[#FBFAF6] border border-[#C8C3B4] rounded-[4px] px-2 py-0.5 text-[11px] text-[#22211E] placeholder:text-[#69655C]"
            />
            <button
              type="submit"
              className="rounded-[4px] bg-[#22211E] hover:bg-[#3A3832] text-[#FBFAF6] px-2.5 py-0.5 text-[10px] font-semibold uppercase cursor-pointer transition-colors"
            >
              Go
            </button>
          </form>
        </div>
      </div>

      {/* Right-Click Column Header Context Menu */}
      {contextMenu && (
        <div
          onClick={(e) => e.stopPropagation()}
          style={{
            position: "fixed",
            left: Math.min(contextMenu.x, (typeof window !== "undefined" ? window.innerWidth : 1200) - 205),
            top: Math.min(contextMenu.y, (typeof window !== "undefined" ? window.innerHeight : 800) - 270),
          }}
          className="z-50 w-[195px] rounded-[5px] border border-[#22211E] bg-[#FBFAF6] shadow-xl py-1 text-[11.5px] text-[#22211E]"
        >
          <div className="px-2.5 py-1 border-b border-[#E2DFD5] font-mono-tabular font-semibold text-[10.5px] text-[#5C5952] truncate">
            {contextMenu.col}
          </div>
          <button
            type="button"
            onClick={() => beginHeaderRename(contextMenu.col)}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <Edit3 className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Rename Column</span>
          </button>
          <button
            type="button"
            onClick={() => {
              togglePinColumn(contextMenu.col);
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            {pinnedColumns.includes(contextMenu.col) ? (
              <>
                <PinOff className="w-3.5 h-3.5 text-[#5C5952]" />
                <span>Unpin Column</span>
              </>
            ) : (
              <>
                <Pin className="w-3.5 h-3.5 text-[#5C5952]" />
                <span>Pin Left</span>
              </>
            )}
          </button>
          <button
            type="button"
            onClick={() => {
              setSort(contextMenu.col, "asc");
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <ArrowUp className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Sort Ascending</span>
          </button>
          <button
            type="button"
            onClick={() => {
              setSort(contextMenu.col, "desc");
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <ArrowDown className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Sort Descending</span>
          </button>
          <button
            type="button"
            onClick={() => {
              setQuickFilterCol(contextMenu.col);
              setQuickFilterVal("");
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <Filter className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Quick Filter...</span>
          </button>
          <button
            type="button"
            onClick={() => {
              openTransformWithPreset("normalize_sentinels", [contextMenu.col]);
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <Sliders className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Normalize Sentinels</span>
          </button>
          <button
            type="button"
            onClick={() => {
              plotSelectedColumns([contextMenu.col]);
              setContextMenu(null);
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#EBE8DE] flex items-center gap-2 cursor-pointer"
          >
            <BarChart2 className="w-3.5 h-3.5 text-[#5C5952]" />
            <span>Plot Column</span>
          </button>
          <div className="my-1 border-t border-[#E2DFD5]" />
          <button
            type="button"
            disabled={isExecutingPipeline}
            onClick={() => {
              const target = contextMenu.col;
              setContextMenu(null);
              void appendAndExecuteStep({
                node_key: `drop_${Date.now().toString(36).slice(-4)}`,
                category: "stateless_transform",
                op_name: "drop_columns",
                label: `Drop ${target}`,
                params: { columns: [target] },
              });
            }}
            className="w-full px-2.5 py-1.5 text-left hover:bg-[#FDECE9] text-[#991B1B] flex items-center gap-2 cursor-pointer"
          >
            <Trash2 className="w-3.5 h-3.5" />
            <span>Drop Column</span>
          </button>
        </div>
      )}
    </div>
  );
}
