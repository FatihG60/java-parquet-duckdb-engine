import { useMemo, useRef, useState } from 'react';
import {
  flexRender,
  getCoreRowModel,
  useReactTable,
  type ColumnDef,
} from '@tanstack/react-table';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  AlertCircle,
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  Check,
  Copy,
  Loader2,
  RefreshCw,
  X,
} from 'lucide-react';
import type {
  ColumnInfo,
  FilterGroup,
  FilterNode,
  RowRecord,
  SearchSpec,
  SortSpec,
} from '../../api/types.ts';
import { FacetPopover } from '../FilterBuilder/FacetPopover.tsx';

export interface VirtualizedDataGridProps {
  snapshotId: string | null;
  columns: ColumnInfo[];
  visibleColumns: string[];
  rows: RowRecord[];
  sort: SortSpec[];
  onToggleSort: (column: string, multiSort?: boolean) => void;
  onToggleNullsOrder: (column: string) => void;
  search?: SearchSpec;
  filter: FilterGroup;
  onApplyColumnFacet: (column: string, node: FilterNode) => void;
  isLoading: boolean;
  isFetching: boolean;
  error: Error | null;
  onRetry: () => void;
}

function isNumericDuckDbType(duckDbType: string | undefined): boolean {
  const upper = (duckDbType ?? '').toUpperCase();
  return (
    upper.includes('BIGINT') ||
    upper.includes('INTEGER') ||
    upper.includes('INT') ||
    upper.includes('DECIMAL') ||
    upper.includes('NUMERIC') ||
    upper.includes('DOUBLE') ||
    upper.includes('FLOAT') ||
    upper.includes('SMALLINT') ||
    upper.includes('TINYINT')
  );
}

function isBooleanDuckDbType(duckDbType: string | undefined): boolean {
  return (duckDbType ?? '').toUpperCase().includes('BOOL');
}

function formatCellValue(
  raw: string | number | boolean | null | undefined,
  duckDbType: string | undefined
): string {
  if (raw === null || raw === undefined) return 'NULL';
  if (typeof raw === 'boolean') return raw ? 'true' : 'false';
  if (typeof raw === 'number') {
    const upper = (duckDbType ?? '').toUpperCase();
    if (upper.includes('DECIMAL') || upper.includes('NUMERIC')) {
      return raw.toLocaleString('tr-TR', {
        minimumFractionDigits: 2,
        maximumFractionDigits: 4,
      });
    }
    if (upper.includes('DOUBLE') || upper.includes('FLOAT')) {
      return raw.toLocaleString('tr-TR', { maximumFractionDigits: 4 });
    }
    return raw.toLocaleString('tr-TR');
  }
  return String(raw);
}

function getColumnWidth(colName: string, duckDbType: string | undefined): number {
  const upper = (duckDbType ?? '').toUpperCase();
  if (upper.includes('UUID')) return 270;
  if (upper.includes('TIMESTAMP')) return 185;
  if (upper === 'DATE') return 118;
  if (upper.includes('BOOL')) return 95;
  if (colName === 'id') return 95;
  if (colName.includes('metadata') || colName.includes('json')) return 240;
  if (colName.includes('customer')) return 180;
  if (isNumericDuckDbType(duckDbType)) return 135;
  return 150;
}

export function VirtualizedDataGrid({
  snapshotId,
  columns,
  visibleColumns,
  rows,
  sort,
  onToggleSort,
  onToggleNullsOrder,
  search,
  filter,
  onApplyColumnFacet,
  isLoading,
  isFetching,
  error,
  onRetry,
}: VirtualizedDataGridProps) {
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const [selectedRowIndex, setSelectedRowIndex] = useState<number | null>(null);
  const [copiedRow, setCopiedRow] = useState(false);

  const colMetaMap = useMemo(() => {
    const map = new Map<string, ColumnInfo>();
    for (const c of columns) {
      map.set(c.name, c);
    }
    return map;
  }, [columns]);

  const sortMap = useMemo(() => {
    const map = new Map<string, { spec: SortSpec; index: number }>();
    sort.forEach((spec, idx) => {
      map.set(spec.column, { spec, index: idx });
    });
    return map;
  }, [sort]);

  const activeColNames = useMemo(() => {
    if (visibleColumns.length > 0) return visibleColumns;
    return columns.map((c) => c.name);
  }, [visibleColumns, columns]);

  const tableColumns = useMemo<Array<ColumnDef<RowRecord>>>(() => {
    return activeColNames.map((colName) => {
      const meta = colMetaMap.get(colName);
      const isNumeric = isNumericDuckDbType(meta?.duckDbType);
      const isBool = isBooleanDuckDbType(meta?.duckDbType);
      const width = getColumnWidth(colName, meta?.duckDbType);

      return {
        id: colName,
        accessorFn: (row) => row[colName],
        size: width,
        header: () => {
          const sortInfo = sortMap.get(colName);
          const isSorted = Boolean(sortInfo);
          const nullsMode = sortInfo?.spec.nulls ?? 'NULLS_LAST';

          return (
            <div className="flex items-center justify-between gap-1 w-full select-none">
              <button
                type="button"
                onClick={(e) => onToggleSort(colName, e.shiftKey)}
                title="Sıralamak için tıklayın (Çoklu sıralama için Shift+Tıklama)"
                className="flex items-center gap-1 min-w-0 text-left group cursor-pointer"
              >
                <span
                  className={`text-[11px] font-medium truncate font-mono-code ${
                    isSorted ? 'text-[#ECEEF2]' : 'text-[#9499A6] group-hover:text-[#ECEEF2]'
                  }`}
                >
                  {colName}
                </span>
                {sortInfo ? (
                  <span className="inline-flex items-center gap-0.5 text-[#3B82F6] shrink-0">
                    {sortInfo.spec.dir === 'ASC' ? (
                      <ArrowUp className="w-3 h-3" strokeWidth={1.75} />
                    ) : (
                      <ArrowDown className="w-3 h-3" strokeWidth={1.75} />
                    )}
                    {sort.length > 1 && (
                      <span className="text-[9px] font-mono-code tabular-nums">
                        {sortInfo.index + 1}
                      </span>
                    )}
                  </span>
                ) : (
                  <ArrowUpDown
                    className="w-3 h-3 text-[#636875] opacity-0 group-hover:opacity-100 shrink-0 transition-opacity"
                    strokeWidth={1.5}
                  />
                )}
              </button>

              <div className="flex items-center gap-0.5 shrink-0">
                {isSorted && meta?.nullable !== false && (
                  <button
                    type="button"
                    onClick={(e) => {
                      e.stopPropagation();
                      onToggleNullsOrder(colName);
                    }}
                    title="NULL sıralamasını değiştir (NULLS LAST / NULLS FIRST)"
                    className="px-1 py-0.5 rounded bg-[#161922] border border-[#2A2F40] hover:border-[#3B82F6]/60 text-[9px] font-mono-code text-[#9499A6] hover:text-[#ECEEF2] cursor-pointer"
                  >
                    {nullsMode === 'NULLS_FIRST' ? 'NF' : 'NL'}
                  </button>
                )}

                <FacetPopover
                  snapshotId={snapshotId}
                  column={colName}
                  search={search}
                  filter={filter}
                  onApplyFacet={onApplyColumnFacet}
                  compact
                />
              </div>
            </div>
          );
        },
        cell: (info) => {
          const val = info.getValue() as string | number | boolean | null | undefined;
          if (val === null || val === undefined) {
            return (
              <div className={isNumeric ? 'text-right' : 'text-left'}>
                <span className="text-[#636875] italic text-[11px] font-mono-code">
                  NULL
                </span>
              </div>
            );
          }

          if (isBool) {
            const truthy = Boolean(val);
            return (
              <span
                className={`inline-flex items-center px-1.5 py-0.5 rounded border text-[10px] font-mono-code ${
                  truthy
                    ? 'bg-[#192338] border-[#3B82F6]/40 text-[#ECEEF2]'
                    : 'bg-[#161922] border-[#2A2F40] text-[#9499A6]'
                }`}
              >
                {truthy ? 'true' : 'false'}
              </span>
            );
          }

          const formatted = formatCellValue(val, meta?.duckDbType);
          const isMono =
            isNumeric ||
            (meta?.duckDbType ?? '').toUpperCase().includes('UUID') ||
            (meta?.duckDbType ?? '').toUpperCase().includes('DATE') ||
            (meta?.duckDbType ?? '').toUpperCase().includes('TIMESTAMP') ||
            colName.includes('json');

          return (
            <div
              className={`truncate ${isNumeric ? 'text-right tabular-nums' : 'text-left'} ${
                isMono ? 'font-mono-code text-[12px]' : 'text-[12px]'
              } text-[#ECEEF2]`}
              title={String(val)}
            >
              {formatted}
            </div>
          );
        },
      };
    });
  }, [
    activeColNames,
    colMetaMap,
    sortMap,
    sort.length,
    snapshotId,
    search,
    filter,
    onToggleSort,
    onToggleNullsOrder,
    onApplyColumnFacet,
  ]);

  const table = useReactTable({
    data: rows,
    columns: tableColumns,
    getCoreRowModel: getCoreRowModel(),
    manualSorting: true,
    manualPagination: true,
  });

  const tableRows = table.getRowModel().rows;

  const rowVirtualizer = useVirtualizer({
    count: tableRows.length,
    getScrollElement: () => scrollContainerRef.current,
    estimateSize: () => 32,
    overscan: 12,
  });

  const virtualRows = rowVirtualizer.getVirtualItems();
  const totalSize = rowVirtualizer.getTotalSize();
  const paddingTop = virtualRows.length > 0 ? virtualRows[0].start : 0;
  const paddingBottom =
    virtualRows.length > 0
      ? totalSize - virtualRows[virtualRows.length - 1].end
      : 0;

  const inspectedRow =
    selectedRowIndex !== null && selectedRowIndex < rows.length
      ? rows[selectedRowIndex]
      : null;

  const handleCopyRowJson = async () => {
    if (!inspectedRow) return;
    try {
      await navigator.clipboard.writeText(JSON.stringify(inspectedRow, null, 2));
      setCopiedRow(true);
      window.setTimeout(() => setCopiedRow(false), 1500);
    } catch {
      // Clipboard fallback ignored
    }
  };

  return (
    <div className="relative flex-1 min-h-0 flex bg-[#0A0B0E] overflow-hidden">
      {/* Fetching hairline progress */}
      {isFetching && !isLoading && (
        <div className="absolute top-0 left-0 right-0 h-[2px] z-30 bg-[#1E2230] overflow-hidden">
          <div className="h-full w-1/3 bg-[#3B82F6] animate-pulse" />
        </div>
      )}

      {/* Main virtualized table container */}
      <div ref={scrollContainerRef} className="flex-1 min-w-0 overflow-auto relative">
        {error ? (
          <div className="h-full flex items-center justify-center p-6">
            <div className="max-w-md w-full bg-[#0F1117] border border-red-500/40 rounded p-4 space-y-3">
              <div className="flex items-center gap-2 text-red-400 text-[13px] font-medium">
                <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.5} />
                <span>Sorgu çalıştırılamadı</span>
              </div>
              <p className="text-[12px] text-[#9499A6] font-mono-code break-words">
                {error.message}
              </p>
              <button
                type="button"
                onClick={onRetry}
                className="h-7 px-3 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[12px] text-[#ECEEF2] inline-flex items-center gap-1.5 cursor-pointer"
              >
                <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Tekrar Dene</span>
              </button>
            </div>
          </div>
        ) : isLoading && rows.length === 0 ? (
          <div className="h-full flex items-center justify-center gap-2 text-[12px] text-[#9499A6]">
            <Loader2 className="w-4 h-4 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
            <span>Parquet verileri sorgulanıyor...</span>
          </div>
        ) : rows.length === 0 ? (
          <div className="h-full flex flex-col items-center justify-center gap-2 text-[#636875] p-6">
            <p className="text-[13px] text-[#9499A6]">Eşleşen kayıt bulunamadı.</p>
            <p className="text-[11px]">
              Arama terimini veya aktif filtre kurallarını değiştirerek tekrar deneyin.
            </p>
          </div>
        ) : (
          <table className="w-full border-collapse table-fixed">
            <thead className="sticky top-0 z-20 bg-[#0F1117] border-b border-[#1E2230]">
              {table.getHeaderGroups().map((headerGroup) => (
                <tr key={headerGroup.id}>
                  {headerGroup.headers.map((header) => (
                    <th
                      key={header.id}
                      style={{ width: `${header.getSize()}px` }}
                      className="h-8 px-2.5 text-left font-medium border-r border-[#1E2230]/60 last:border-r-0"
                    >
                      {header.isPlaceholder
                        ? null
                        : flexRender(header.column.columnDef.header, header.getContext())}
                    </th>
                  ))}
                </tr>
              ))}
            </thead>
            <tbody>
              {paddingTop > 0 && (
                <tr>
                  <td style={{ height: `${paddingTop}px` }} colSpan={tableColumns.length} />
                </tr>
              )}
              {virtualRows.map((virtualRow) => {
                const row = tableRows[virtualRow.index];
                const isSelected = selectedRowIndex === virtualRow.index;
                return (
                  <tr
                    key={row.id}
                    onClick={() =>
                      setSelectedRowIndex((prev) =>
                        prev === virtualRow.index ? null : virtualRow.index
                      )
                    }
                    className={`h-8 border-b border-[#161821] cursor-pointer transition-colors ${
                      isSelected ? 'bg-[#192338]' : 'hover:bg-[#1C202B]/70'
                    }`}
                  >
                    {row.getVisibleCells().map((cell) => (
                      <td
                        key={cell.id}
                        className="h-8 px-2.5 align-middle border-r border-[#161821]/70 last:border-r-0 overflow-hidden"
                      >
                        {flexRender(cell.column.columnDef.cell, cell.getContext())}
                      </td>
                    ))}
                  </tr>
                );
              })}
              {paddingBottom > 0 && (
                <tr>
                  <td style={{ height: `${paddingBottom}px` }} colSpan={tableColumns.length} />
                </tr>
              )}
            </tbody>
          </table>
        )}
      </div>

      {/* Row Inspector Side Drawer */}
      {inspectedRow && (
        <aside
          aria-label="Satır İnceleyici"
          className="w-80 shrink-0 bg-[#0F1117] border-l border-[#1E2230] flex flex-col h-full z-20"
        >
          <div className="h-9 px-3 border-b border-[#1E2230] flex items-center justify-between shrink-0">
            <div className="flex items-center gap-2 min-w-0">
              <span className="text-[12px] font-semibold text-[#ECEEF2]">
                Satır Detayı
              </span>
              {inspectedRow.id !== undefined && inspectedRow.id !== null && (
                <span className="text-[11px] text-[#9499A6] font-mono-code tabular-nums">
                  #{String(inspectedRow.id)}
                </span>
              )}
            </div>
            <div className="flex items-center gap-1">
              <button
                type="button"
                onClick={handleCopyRowJson}
                title="Satırı JSON olarak kopyala"
                className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
              >
                {copiedRow ? (
                  <>
                    <Check className="w-3 h-3 text-emerald-400" strokeWidth={1.5} />
                    <span>Kopyalandı</span>
                  </>
                ) : (
                  <>
                    <Copy className="w-3 h-3" strokeWidth={1.5} />
                    <span>JSON</span>
                  </>
                )}
              </button>
              <button
                type="button"
                onClick={() => setSelectedRowIndex(null)}
                aria-label="Satır detayını kapat"
                className="p-1 rounded text-[#636875] hover:text-[#ECEEF2] hover:bg-[#1C202B] cursor-pointer"
              >
                <X className="w-3.5 h-3.5" strokeWidth={1.5} />
              </button>
            </div>
          </div>

          <div className="flex-1 overflow-y-auto divide-y divide-[#1E2230]">
            {columns.map((col) => {
              const raw = inspectedRow[col.name];
              const isMissingInProjection = !(col.name in inspectedRow);
              return (
                <div key={col.name} className="px-3 py-2 space-y-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-[11px] font-mono-code text-[#9499A6]">
                      {col.name}
                    </span>
                    <span className="text-[10px] font-mono-code text-[#636875]">
                      {col.duckDbType}
                    </span>
                  </div>
                  <div className="text-[12px] font-mono-code break-all">
                    {isMissingInProjection ? (
                      <span className="text-[#636875] italic">
                        Projeksiyon dışı (seçilmedi)
                      </span>
                    ) : raw === null || raw === undefined ? (
                      <span className="text-[#636875] italic">NULL</span>
                    ) : (
                      <span className="text-[#ECEEF2]">{String(raw)}</span>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </aside>
      )}
    </div>
  );
}
