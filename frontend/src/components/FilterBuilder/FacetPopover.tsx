import { useEffect, useMemo, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Check, Filter, Loader2, Search, X } from 'lucide-react';
import { apiClient } from '../../api/client.ts';
import type {
  FacetValueCount,
  FacetsResponse,
  FilterCondition,
  FilterGroup,
  FilterNode,
  SearchSpec,
} from '../../api/types.ts';

export interface FacetPopoverProps {
  snapshotId: string | null;
  column: string;
  search?: SearchSpec;
  filter?: FilterGroup;
  onApplyFacet: (column: string, node: FilterNode) => void;
  buttonLabel?: string;
  compact?: boolean;
}

type SelectionKey = string;

const NULL_KEY = '__NULL_VALUE__';

function toSelectionKey(val: string | number | boolean | null): SelectionKey {
  if (val === null) return NULL_KEY;
  return `${typeof val}:${String(val)}`;
}

function formatFacetLabel(val: string | number | boolean | null): string {
  if (val === null) return 'NULL';
  if (typeof val === 'boolean') return val ? 'true' : 'false';
  return String(val);
}

export function FacetPopover({
  snapshotId,
  column,
  search,
  filter,
  onApplyFacet,
  buttonLabel,
  compact = false,
}: FacetPopoverProps) {
  const [open, setOpen] = useState(false);
  const [localSearch, setLocalSearch] = useState('');
  const [selectedKeys, setSelectedKeys] = useState<Set<SelectionKey>>(new Set());
  const containerRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!open) return;

    const handlePointerDown = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setOpen(false);
      }
    };

    document.addEventListener('mousedown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('mousedown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [open]);

  const facetsQuery = useQuery<FacetsResponse, Error>({
    queryKey: ['snapshot-facets', snapshotId, column, search ?? null, filter ?? null],
    queryFn: ({ signal }) =>
      apiClient.getFacets(
        snapshotId!,
        {
          column,
          search,
          filter: filter && filter.children.length > 0 ? filter : undefined,
          limit: 100,
        },
        signal
      ),
    enabled: open && Boolean(snapshotId) && Boolean(column),
    staleTime: 15_000,
  });

  const facetItems = useMemo(() => facetsQuery.data?.facets ?? [], [facetsQuery.data]);

  const filteredItems = useMemo(() => {
    const q = localSearch.trim().toLowerCase();
    if (!q) return facetItems;
    return facetItems.filter((item) =>
      formatFacetLabel(item.value).toLowerCase().includes(q)
    );
  }, [facetItems, localSearch]);

  const toggleItem = (item: FacetValueCount) => {
    const key = toSelectionKey(item.value);
    setSelectedKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) {
        next.delete(key);
      } else {
        next.add(key);
      }
      return next;
    });
  };

  const handleSelectAllVisible = () => {
    setSelectedKeys((prev) => {
      const next = new Set(prev);
      for (const item of filteredItems) {
        next.add(toSelectionKey(item.value));
      }
      return next;
    });
  };

  const handleClearSelection = () => {
    setSelectedKeys(new Set());
  };

  const handleApply = () => {
    if (selectedKeys.size === 0) return;

    const selectedItems = facetItems.filter((item) =>
      selectedKeys.has(toSelectionKey(item.value))
    );
    const hasNull = selectedItems.some((item) => item.value === null);
    const nonNullValues = selectedItems
      .map((item) => item.value)
      .filter((v): v is string | number | boolean => v !== null);

    let node: FilterNode;
    if (hasNull && nonNullValues.length > 0) {
      const inCond: FilterCondition = {
        column,
        op: nonNullValues.length === 1 ? 'EQ' : 'IN',
        values: nonNullValues,
      };
      const nullCond: FilterCondition = {
        column,
        op: 'IS_NULL',
        values: [],
      };
      node = {
        operator: 'OR',
        children: [inCond, nullCond],
      };
    } else if (hasNull) {
      node = {
        column,
        op: 'IS_NULL',
        values: [],
      };
    } else {
      node = {
        column,
        op: nonNullValues.length === 1 ? 'EQ' : 'IN',
        values: nonNullValues,
      };
    }

    onApplyFacet(column, node);
    setOpen(false);
  };

  return (
    <div ref={containerRef} className="relative inline-flex">
      <button
        type="button"
        disabled={!snapshotId || !column}
        onClick={(e) => {
          e.stopPropagation();
          setOpen((prev) => !prev);
        }}
        title={`${column} sütunu için değer dağılımı (Facets)`}
        aria-expanded={open}
        className={
          compact
            ? `p-1 rounded transition-colors cursor-pointer disabled:opacity-40 ${
                open
                  ? 'bg-[#192338] text-[#3B82F6]'
                  : 'text-[#636875] hover:text-[#ECEEF2] hover:bg-[#1C202B]'
              }`
            : `h-7 px-2 rounded border text-[11px] flex items-center gap-1 transition-colors cursor-pointer disabled:opacity-40 ${
                open
                  ? 'bg-[#192338] border-[#3B82F6]/60 text-[#ECEEF2]'
                  : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
              }`
        }
      >
        <Filter className="w-3 h-3" strokeWidth={1.5} />
        {buttonLabel && <span>{buttonLabel}</span>}
      </button>

      {open && (
        <div
          onClick={(e) => e.stopPropagation()}
          className="absolute left-0 top-full mt-1.5 w-72 bg-[#0F1117] border border-[#2A2F40] rounded-md shadow-2xl z-50 overflow-hidden"
        >
          {/* Header */}
          <div className="h-8 px-3 border-b border-[#1E2230] flex items-center justify-between">
            <div className="flex items-center gap-1.5 min-w-0">
              <span className="text-[11px] font-mono-code text-[#ECEEF2] truncate">
                {column}
              </span>
              {facetsQuery.data && (
                <span className="text-[10px] text-[#636875] tabular-nums shrink-0">
                  {facetsQuery.data.elapsedMs} ms
                </span>
              )}
            </div>
            <button
              type="button"
              onClick={() => setOpen(false)}
              aria-label="Kapat"
              className="p-0.5 text-[#636875] hover:text-[#ECEEF2] cursor-pointer"
            >
              <X className="w-3.5 h-3.5" strokeWidth={1.5} />
            </button>
          </div>

          {/* Search box */}
          <div className="p-2 border-b border-[#1E2230]">
            <div className="relative flex items-center">
              <Search
                className="w-3 h-3 text-[#636875] absolute left-2 pointer-events-none"
                strokeWidth={1.5}
              />
              <input
                type="text"
                value={localSearch}
                onChange={(e) => setLocalSearch(e.target.value)}
                placeholder="Değerlerde ara..."
                className="w-full h-7 pl-7 pr-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6]"
              />
            </div>
          </div>

          {/* Distinct value list */}
          <div className="max-h-60 overflow-y-auto divide-y divide-[#1E2230]/60">
            {facetsQuery.isLoading ? (
              <div className="px-3 py-6 flex items-center justify-center gap-2 text-[12px] text-[#9499A6]">
                <Loader2 className="w-3.5 h-3.5 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
                <span>Değerler yükleniyor...</span>
              </div>
            ) : facetsQuery.error ? (
              <div className="px-3 py-4 text-[11px] text-red-400">
                {facetsQuery.error.message}
              </div>
            ) : filteredItems.length === 0 ? (
              <div className="px-3 py-5 text-center text-[11px] text-[#636875]">
                Eşleşen faset değeri bulunamadı.
              </div>
            ) : (
              filteredItems.map((item) => {
                const key = toSelectionKey(item.value);
                const checked = selectedKeys.has(key);
                const isNull = item.value === null;
                return (
                  <button
                    key={key}
                    type="button"
                    onClick={() => toggleItem(item)}
                    className="w-full px-3 py-1.5 flex items-center justify-between gap-2 text-left hover:bg-[#1C202B] transition-colors cursor-pointer"
                  >
                    <div className="flex items-center gap-2 min-w-0">
                      <span
                        className={`w-3.5 h-3.5 rounded border flex items-center justify-center shrink-0 ${
                          checked
                            ? 'bg-[#3B82F6] border-[#3B82F6] text-white'
                            : 'bg-[#161922] border-[#2A2F40]'
                        }`}
                      >
                        {checked && <Check className="w-2.5 h-2.5" strokeWidth={2.5} />}
                      </span>
                      <span
                        className={`text-[12px] truncate ${
                          isNull
                            ? 'text-[#636875] italic font-mono-code'
                            : 'text-[#ECEEF2]'
                        }`}
                        title={formatFacetLabel(item.value)}
                      >
                        {formatFacetLabel(item.value)}
                      </span>
                    </div>
                    <span className="text-[11px] text-[#9499A6] tabular-nums shrink-0 font-mono-code">
                      {item.count.toLocaleString('tr-TR')}
                    </span>
                  </button>
                );
              })
            )}
          </div>

          {/* Footer actions */}
          <div className="px-2.5 py-2 border-t border-[#1E2230] bg-[#0A0B0E]/60 flex items-center justify-between gap-2">
            <div className="flex items-center gap-2 text-[11px]">
              <button
                type="button"
                onClick={handleSelectAllVisible}
                disabled={filteredItems.length === 0}
                className="text-[#9499A6] hover:text-[#ECEEF2] disabled:opacity-40 cursor-pointer"
              >
                Tümünü Seç
              </button>
              <button
                type="button"
                onClick={handleClearSelection}
                disabled={selectedKeys.size === 0}
                className="text-[#636875] hover:text-[#ECEEF2] disabled:opacity-40 cursor-pointer"
              >
                Temizle
              </button>
            </div>
            <button
              type="button"
              onClick={handleApply}
              disabled={selectedKeys.size === 0}
              className="h-6 px-2.5 rounded bg-[#3B82F6] hover:bg-[#2563EB] disabled:opacity-40 disabled:pointer-events-none text-white text-[11px] font-medium cursor-pointer"
            >
              Uygula ({selectedKeys.size})
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
