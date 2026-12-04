"use client";

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  flexRender,
  getCoreRowModel,
  useReactTable,
  type ColumnDef,
} from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import type { ColumnProfile } from "@workbench/ts-contracts";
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

export function VirtualArrowGrid() {
  const {
    activeDatasetId,
    healthReport,
    pipeline,
    activeNodeKey,
    activeBranch,
    computeMode,
    selectedColumn,
    sortBy,
    sortDir,
    setSelectedColumn,
    setSort,
    setLastQueryMs,
  } = useWorkbenchStore();

  const totalRows = useMemo(() => {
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

  const [windowStartRow, setWindowStartRow] = useState(0);
  const effectiveWindowRows = Math.min(
    MAX_DIRECT_VIRTUAL_ROWS,
    Math.max(0, totalRows - windowStartRow)
  );

  const pageCacheRef = useRef<Map<number, GridRow[]>>(new Map());
  const inFlightRef = useRef<Set<number>>(new Set());
  const [cacheVersion, setCacheVersion] = useState(0);
  const [jumpInput, setJumpInput] = useState("");
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const [containerWidth, setContainerWidth] = useState(0);

  // Measure scroll viewport width so columns always stretch cleanly to fill 100% without header/body drift
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el) return;
    const update = () => setContainerWidth(el.clientWidth);
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  useEffect(() => {
    pageCacheRef.current.clear();
    inFlightRef.current.clear();
    setWindowStartRow(0);
    setCacheVersion((v) => v + 1);
    if (scrollContainerRef.current) {
      scrollContainerRef.current.scrollTop = 0;
    }
  }, [activeDatasetId, activeNodeKey, activeBranch, computeMode, sortBy, sortDir]);

  const loadPage = useCallback(
    async (pageIndex: number) => {
      if (!activeDatasetId || pageIndex < 0) return;
      const offset = pageIndex * PAGE_SIZE;
      if (offset >= totalRows) return;
      if (
        pageCacheRef.current.has(pageIndex) ||
        inFlightRef.current.has(pageIndex)
      ) {
        return;
      }

      inFlightRef.current.add(pageIndex);
      try {
        const result = await fetchArrowWindow(activeDatasetId, {
          offset,
          limit: PAGE_SIZE,
          mode: computeMode,
          pipelineId: pipeline?.pipeline_id ?? null,
          nodeId: activeNodeKey && activeNodeKey !== "src_dataset" ? activeNodeKey : null,
          branch: activeBranch,
          sortBy,
          sortDir,
        });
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
        // Ignore transient aborted or failed scroll page fetches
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
    if (activeDatasetId && totalRows > 0) {
      void loadPage(Math.floor(windowStartRow / PAGE_SIZE));
    }
  }, [activeDatasetId, totalRows, windowStartRow, loadPage]);

  const visibleRows = useMemo(() => {
    void cacheVersion;
    return virtualItems.map((vi) => {
      const absRow = windowStartRow + vi.index;
      const pageIdx = Math.floor(absRow / PAGE_SIZE);
      const rowInPage = absRow % PAGE_SIZE;
      const page = pageCacheRef.current.get(pageIdx);
      return {
        absRow,
        virtualItem: vi,
        data: page?.[rowInPage] ?? null,
      };
    });
  }, [virtualItems, windowStartRow, cacheVersion]);

  // Exact pixel widths shared 1:1 between header cells and body cells
  const resolvedWidths = useMemo(() => {
    if (!healthReport) return new Map<string, number>();
    const map = new Map<string, number>();
    const cols = healthReport.columns;
    const baseWidths = cols.map((c) => getBaseColumnWidth(c));
    const totalBase =
      INDEX_GUTTER_WIDTH + baseWidths.reduce((acc, w) => acc + w, 0);

    const extra =
      containerWidth > totalBase && cols.length > 0
        ? Math.floor((containerWidth - totalBase) / cols.length)
        : 0;
    const remainder =
      containerWidth > totalBase && cols.length > 0
        ? (containerWidth - totalBase) % cols.length
        : 0;

    cols.forEach((col, i) => {
      map.set(col.name, baseWidths[i] + extra + (i === cols.length - 1 ? remainder : 0));
    });
    return map;
  }, [healthReport, containerWidth]);

  const totalTableWidth = useMemo(() => {
    if (!healthReport) return 0;
    let sum = INDEX_GUTTER_WIDTH;
    for (const c of healthReport.columns) {
      sum += resolvedWidths.get(c.name) ?? 140;
    }
    return sum;
  }, [healthReport, resolvedWidths]);

  const columns = useMemo<ColumnDef<(typeof visibleRows)[number]>[]>(() => {
    if (!healthReport) return [];
    const indexCol: ColumnDef<(typeof visibleRows)[number]> = {
      id: "__row_index",
      header: () => (
        <span className="text-[#5C5952] font-mono-tabular text-[10px] tracking-[0.06em] uppercase">
          Row
        </span>
      ),
      size: INDEX_GUTTER_WIDTH,
      cell: ({ row }) => (
        <span className="text-[#5C5952] font-mono-tabular text-[11px] block w-full text-right">
          {(row.original.absRow + 1).toLocaleString()}
        </span>
      ),
    };

    const dataCols: ColumnDef<(typeof visibleRows)[number]>[] =
      healthReport.columns.map((col) => {
        const isNumeric = col.logical_type === "numeric";
        const physShort =
          SHORT_TYPE[col.physical_type.split("(")[0]] ??
          col.physical_type.slice(0, 5);
        const colWidth = resolvedWidths.get(col.name) ?? 144;

        return {
          id: col.name,
          accessorFn: (r) => (r.data ? r.data[col.name] : undefined),
          size: colWidth,
          header: () => {
            const isSorted = sortBy === col.name;
            return (
              <div className="flex items-center justify-between gap-1.5 w-full min-w-0">
                <button
                  type="button"
                  onClick={() => setSelectedColumn(col.name)}
                  className="flex items-center gap-1.5 min-w-0 flex-1 text-left cursor-pointer"
                  title={`${col.name} (${col.physical_type})`}
                >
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
              </div>
            );
          },
          cell: ({ row }) => {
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
    resolvedWidths,
    sortBy,
    sortDir,
    setSelectedColumn,
    setSort,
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
    <div className="flex-1 flex flex-col min-h-0 p-2.5 bg-[#F5F3EC]">
      <div className="flex-1 flex flex-col min-h-0 rounded-[5px] border border-[#C8C3B4] bg-[#FBFAF6] overflow-hidden">
        {/* Virtualised Scroll Container */}
        <div
          ref={scrollContainerRef}
          className="flex-1 overflow-auto relative min-h-0"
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
                  const isIndex = header.column.id === "__row_index";
                  const isSel = selectedColumn === header.column.id;
                  const width = header.getSize();
                  return (
                    <div
                      key={header.id}
                      style={{ width, minWidth: width, maxWidth: width }}
                      className={`shrink-0 px-3 flex items-center text-[11px] border-r last:border-r-0 border-[#D2CEC0] ${
                        isIndex
                          ? "sticky left-0 z-30 bg-[#E4E0D4] justify-end border-r-[#B8B3A4]"
                          : isSel
                            ? "bg-[#FDECE9]"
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
              const isOdd = row.original.absRow % 2 === 1;
              const baseRowBg = isOdd ? "bg-[#F7F5EE]" : "bg-[#FBFAF6]";

              return (
                <div
                  key={row.original.absRow}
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
                    const isIndex = cell.column.id === "__row_index";
                    const isSel = selectedColumn === cell.column.id;
                    const width = cell.column.getSize();
                    return (
                      <div
                        key={cell.id}
                        style={{ width, minWidth: width, maxWidth: width }}
                        onClick={() => {
                          if (!isIndex) {
                            setSelectedColumn(cell.column.id);
                          }
                        }}
                        className={`shrink-0 px-3 flex items-center border-r last:border-r-0 border-[#E7E4DA] overflow-hidden ${
                          isIndex
                            ? "sticky left-0 z-10 bg-[#F0EDE3] border-r-[#C8C3B4]"
                            : isSel
                              ? "bg-[#FDECE9]/55 cursor-pointer"
                              : "cursor-pointer"
                        }`}
                      >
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

        {/* Grid Status & Row-Jump Footer */}
        <div className="h-[34px] shrink-0 bg-[#EBE8DE] border-t border-[#C8C3B4] px-3 flex items-center justify-between gap-2 text-[11px] font-mono-tabular text-[#5C5952]">
          <div className="flex items-center gap-2.5 min-w-0">
            <span className="text-[#22211E] font-semibold whitespace-nowrap shrink-0">
              Rows {firstVisibleAbs.toLocaleString()}–
              {lastVisibleAbs.toLocaleString()} of{" "}
              {totalRows.toLocaleString()}
            </span>
            <span className="hidden @[620px]:inline shrink-0">·</span>
            <span className="hidden @[620px]:inline whitespace-nowrap truncate">
              Arrow IPC · 500/page (
              {computeMode === "sample_50k" ? "50k sample" : "full Parquet"})
            </span>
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
    </div>
  );
}
