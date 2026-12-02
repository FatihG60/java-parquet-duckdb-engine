import { ChevronLeft, ChevronRight, Terminal } from 'lucide-react';
import type { PaginationMode } from '../../api/types.ts';

export interface PaginationBarProps {
  mode: PaginationMode;
  onModeChange: (mode: PaginationMode) => void;
  pageSize: number;
  onPageSizeChange: (size: number) => void;
  pageNumber: number;
  canGoPrev: boolean;
  canGoNext: boolean;
  onPrevPage: () => void;
  onNextPage: () => void;
  rowCountOnPage: number;
  totalUnfilteredRows?: number;
  totalFilteredRows?: number | null;
  elapsedMs?: number;
  isFetching: boolean;
  includeExplain: boolean;
  isExplainOpen: boolean;
  onToggleExplain: () => void;
}

const PAGE_SIZES = [25, 50, 100, 250];

export function PaginationBar({
  mode,
  onModeChange,
  pageSize,
  onPageSizeChange,
  pageNumber,
  canGoPrev,
  canGoNext,
  onPrevPage,
  onNextPage,
  rowCountOnPage,
  totalUnfilteredRows,
  totalFilteredRows,
  elapsedMs,
  isFetching,
  includeExplain,
  isExplainOpen,
  onToggleExplain,
}: PaginationBarProps) {
  return (
    <footer className="h-10 shrink-0 bg-[#0F1117] border-t border-[#1E2230] px-3 flex items-center justify-between gap-3 select-none">
      {/* Left: Mode toggle, page size, metrics */}
      <div className="flex items-center gap-3 min-w-0">
        {/* Keyset / Offset Toggle */}
        <div
          className="inline-flex rounded border border-[#2A2F40] bg-[#161922] p-0.5"
          role="group"
          aria-label="Sayfalama Modu"
        >
          <button
            type="button"
            onClick={() => onModeChange('KEYSET')}
            className={`h-5 px-2 rounded-sm text-[11px] font-medium transition-colors cursor-pointer ${
              mode === 'KEYSET'
                ? 'bg-[#192338] text-[#ECEEF2] border border-[#3B82F6]/50'
                : 'text-[#9499A6] hover:text-[#ECEEF2] border border-transparent'
            }`}
          >
            Keyset
          </button>
          <button
            type="button"
            onClick={() => onModeChange('OFFSET')}
            className={`h-5 px-2 rounded-sm text-[11px] font-medium transition-colors cursor-pointer ${
              mode === 'OFFSET'
                ? 'bg-[#192338] text-[#ECEEF2] border border-[#3B82F6]/50'
                : 'text-[#9499A6] hover:text-[#ECEEF2] border border-transparent'
            }`}
          >
            Offset
          </button>
        </div>

        {/* Page size */}
        <div className="flex items-center gap-1.5">
          <label htmlFor="page-size-select" className="text-[11px] text-[#636875]">
            Satır:
          </label>
          <select
            id="page-size-select"
            value={pageSize}
            onChange={(e) => onPageSizeChange(Number(e.target.value))}
            className="h-6 px-1.5 bg-[#161922] border border-[#2A2F40] rounded text-[11px] text-[#ECEEF2] tabular-nums font-mono-code focus:outline-none focus:border-[#3B82F6]"
          >
            {PAGE_SIZES.map((sz) => (
              <option key={sz} value={sz}>
                {sz}
              </option>
            ))}
          </select>
        </div>

        <span className="h-4 w-px bg-[#1E2230]" aria-hidden="true" />

        {/* Filtered / Total counts */}
        <div className="flex items-center gap-2 text-[11px] text-[#9499A6] tabular-nums truncate">
          <span>
            Gösterilen:{' '}
            <strong className="font-medium text-[#ECEEF2]">{rowCountOnPage}</strong>
          </span>

          {totalUnfilteredRows !== undefined && (
            <>
              <span className="text-[#636875]">•</span>
              <span>
                Filtreli:{' '}
                <strong className="font-medium text-[#ECEEF2]">
                  {totalFilteredRows !== null && totalFilteredRows !== undefined
                    ? totalFilteredRows.toLocaleString('tr-TR')
                    : '—'}
                </strong>
                {' / '}
                {totalUnfilteredRows.toLocaleString('tr-TR')}
              </span>
            </>
          )}

          {elapsedMs !== undefined && (
            <>
              <span className="text-[#636875]">•</span>
              <span className="font-mono-code text-[#ECEEF2]">{elapsedMs} ms</span>
            </>
          )}
        </div>
      </div>

      {/* Right: EXPLAIN toggle & Prev/Next */}
      <div className="flex items-center gap-2 shrink-0">
        <button
          type="button"
          onClick={onToggleExplain}
          aria-pressed={isExplainOpen}
          className={`h-6 px-2.5 rounded border text-[11px] flex items-center gap-1.5 transition-colors cursor-pointer ${
            isExplainOpen || includeExplain
              ? 'bg-[#192338] border-[#3B82F6]/60 text-[#ECEEF2]'
              : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
          }`}
        >
          <Terminal className="w-3 h-3" strokeWidth={1.5} />
          <span>EXPLAIN Planı</span>
        </button>

        <span className="h-4 w-px bg-[#1E2230]" aria-hidden="true" />

        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={onPrevPage}
            disabled={!canGoPrev || isFetching}
            aria-label="Önceki sayfa"
            className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] disabled:opacity-40 disabled:pointer-events-none text-[11px] text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
          >
            <ChevronLeft className="w-3.5 h-3.5" strokeWidth={1.5} />
            <span>Önceki</span>
          </button>

          <span className="px-2 text-[11px] text-[#9499A6] tabular-nums font-mono-code">
            Sayfa {pageNumber}
          </span>

          <button
            type="button"
            onClick={onNextPage}
            disabled={!canGoNext || isFetching}
            aria-label="Sonraki sayfa"
            className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] disabled:opacity-40 disabled:pointer-events-none text-[11px] text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
          >
            <span>Sonraki</span>
            <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
          </button>
        </div>
      </div>
    </footer>
  );
}
