import { useCallback, useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { apiClient } from '../api/client.ts';
import type {
  FilterGroup,
  KeysetCursor,
  PaginationMode,
  QuerySnapshotRequest,
  QuerySnapshotResponse,
  SnapshotSummary,
  SortSpec,
} from '../api/types.ts';
import { useDebounce } from './useDebounce.ts';

export const EMPTY_FILTER_GROUP: FilterGroup = {
  operator: 'AND',
  children: [],
};

export interface UseSnapshotGridOptions {
  snapshot: SnapshotSummary | null;
  defaultPageSize?: number;
}

export interface UseSnapshotGridReturn {
  snapshotId: string | null;
  allColumns: string[];
  visibleColumns: string[];
  setVisibleColumns: (cols: string[]) => void;
  toggleColumnVisibility: (column: string) => void;
  showAllColumns: () => void;

  searchTerm: string;
  debouncedSearchTerm: string;
  setSearchTerm: (term: string) => void;
  searchColumns: string[];
  setSearchColumns: (cols: string[]) => void;

  filter: FilterGroup;
  setFilter: (next: FilterGroup) => void;
  clearFilter: () => void;

  sort: SortSpec[];
  setSort: (next: SortSpec[]) => void;
  toggleSortColumn: (column: string, multiSort?: boolean) => void;
  toggleNullsOrder: (column: string) => void;

  paginationMode: PaginationMode;
  setPaginationMode: (mode: PaginationMode) => void;
  pageSize: number;
  setPageSize: (size: number) => void;
  cursorStack: KeysetCursor[];
  offset: number;
  pageNumber: number;
  canGoPrev: boolean;
  canGoNext: boolean;
  goNextPage: () => void;
  goPrevPage: () => void;
  resetPagination: () => void;

  includeFilteredCount: boolean;
  setIncludeFilteredCount: (include: boolean) => void;
  includeExplain: boolean;
  setIncludeExplain: (include: boolean) => void;

  queryRequest: QuerySnapshotRequest;
  data: QuerySnapshotResponse | undefined;
  isLoading: boolean;
  isFetching: boolean;
  isPlaceholderData: boolean;
  error: Error | null;
  refetch: () => void;
}

export function useSnapshotGrid({
  snapshot,
  defaultPageSize = 50,
}: UseSnapshotGridOptions): UseSnapshotGridReturn {
  const snapshotId = snapshot?.id ?? null;

  const allColumns = useMemo(
    () => (snapshot ? snapshot.columns.map((c) => c.name) : []),
    [snapshot]
  );

  const [visibleColumnsState, setVisibleColumnsState] = useState<string[] | null>(null);
  const [searchTerm, setSearchTermState] = useState<string>('');
  const debouncedSearchTerm = useDebounce(searchTerm, 260);
  const [searchColumns, setSearchColumnsState] = useState<string[]>([]);
  const [filter, setFilterState] = useState<FilterGroup>(EMPTY_FILTER_GROUP);
  const [sort, setSortState] = useState<SortSpec[]>([]);
  const [paginationMode, setPaginationModeState] = useState<PaginationMode>('KEYSET');
  const [pageSize, setPageSizeState] = useState<number>(defaultPageSize);
  const [cursorStack, setCursorStack] = useState<KeysetCursor[]>([]);
  const [offset, setOffset] = useState<number>(0);
  const [includeFilteredCount, setIncludeFilteredCount] = useState<boolean>(true);
  const [includeExplain, setIncludeExplain] = useState<boolean>(false);

  // Reset cursor/offset whenever snapshot changes
  useEffect(() => {
    setVisibleColumnsState(null);
    setCursorStack([]);
    setOffset(0);
  }, [snapshotId]);

  // Auto-reset cursor/offset when debounced search term settles
  useEffect(() => {
    setCursorStack([]);
    setOffset(0);
  }, [debouncedSearchTerm]);

  const visibleColumns = useMemo(() => {
    if (!visibleColumnsState) {
      return allColumns;
    }
    const validSet = new Set(allColumns);
    const filtered = visibleColumnsState.filter((col) => validSet.has(col));
    return filtered.length > 0 ? filtered : allColumns;
  }, [visibleColumnsState, allColumns]);

  const setVisibleColumns = useCallback((cols: string[]) => {
    setVisibleColumnsState(cols);
  }, []);

  const toggleColumnVisibility = useCallback(
    (column: string) => {
      setVisibleColumnsState((prev) => {
        const current = prev ?? allColumns;
        if (current.includes(column)) {
          if (current.length <= 1) {
            return current;
          }
          return current.filter((c) => c !== column);
        }
        const nextSet = new Set([...current, column]);
        return allColumns.filter((c) => nextSet.has(c));
      });
    },
    [allColumns]
  );

  const showAllColumns = useCallback(() => {
    setVisibleColumnsState(allColumns);
  }, [allColumns]);

  const resetPagination = useCallback(() => {
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setSearchTerm = useCallback((term: string) => {
    setSearchTermState(term);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setSearchColumns = useCallback((cols: string[]) => {
    setSearchColumnsState(cols);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setFilter = useCallback((next: FilterGroup) => {
    setFilterState(next);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const clearFilter = useCallback(() => {
    setFilterState(EMPTY_FILTER_GROUP);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setSort = useCallback((next: SortSpec[]) => {
    setSortState(next);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const toggleSortColumn = useCallback((column: string, multiSort = false) => {
    setSortState((prev) => {
      const existingIdx = prev.findIndex((s) => s.column === column);
      if (!multiSort) {
        if (existingIdx === -1) {
          return [{ column, dir: 'ASC', nulls: 'NULLS_LAST' }];
        }
        const current = prev[existingIdx];
        if (current.dir === 'ASC') {
          return [{ column, dir: 'DESC', nulls: current.nulls ?? 'NULLS_LAST' }];
        }
        return [];
      }
      if (existingIdx === -1) {
        return [...prev, { column, dir: 'ASC', nulls: 'NULLS_LAST' }];
      }
      const current = prev[existingIdx];
      if (current.dir === 'ASC') {
        return prev.map((s, idx) =>
          idx === existingIdx ? { ...s, dir: 'DESC' } : s
        );
      }
      return prev.filter((_, idx) => idx !== existingIdx);
    });
    setCursorStack([]);
    setOffset(0);
  }, []);

  const toggleNullsOrder = useCallback((column: string) => {
    setSortState((prev) =>
      prev.map((s) =>
        s.column === column
          ? {
              ...s,
              nulls: s.nulls === 'NULLS_FIRST' ? 'NULLS_LAST' : 'NULLS_FIRST',
            }
          : s
      )
    );
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setPaginationMode = useCallback((mode: PaginationMode) => {
    setPaginationModeState(mode);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const setPageSize = useCallback((size: number) => {
    setPageSizeState(size);
    setCursorStack([]);
    setOffset(0);
  }, []);

  const currentCursor =
    cursorStack.length > 0 ? cursorStack[cursorStack.length - 1] : null;

  const queryRequest = useMemo<QuerySnapshotRequest>(() => {
    const trimmedSearch = debouncedSearchTerm.trim();
    const hasFilter = filter.children.length > 0;
    const isAllSelected =
      allColumns.length > 0 && visibleColumns.length === allColumns.length;

    return {
      columns: isAllSelected || visibleColumns.length === 0 ? undefined : visibleColumns,
      search:
        trimmedSearch.length > 0
          ? {
              term: trimmedSearch,
              columns: searchColumns.length > 0 ? searchColumns : undefined,
            }
          : undefined,
      filter: hasFilter ? filter : undefined,
      sort: sort.length > 0 ? sort : undefined,
      pagination: {
        mode: paginationMode,
        limit: pageSize,
        offset: paginationMode === 'OFFSET' ? offset : undefined,
        cursor: paginationMode === 'KEYSET' ? currentCursor : undefined,
        tieBreakerColumn: 'id',
      },
      includeFilteredCount,
      includeExplain,
    };
  }, [
    allColumns.length,
    visibleColumns,
    debouncedSearchTerm,
    searchColumns,
    filter,
    sort,
    paginationMode,
    pageSize,
    offset,
    currentCursor,
    includeFilteredCount,
    includeExplain,
  ]);

  const query = useQuery<QuerySnapshotResponse, Error>({
    queryKey: ['snapshot-query', snapshotId, queryRequest],
    queryFn: ({ signal }) => apiClient.querySnapshot(snapshotId!, queryRequest, signal),
    enabled: Boolean(snapshotId),
    placeholderData: keepPreviousData,
    staleTime: 10_000,
  });

  const canGoPrev =
    paginationMode === 'KEYSET' ? cursorStack.length > 0 : offset > 0;

  const canGoNext = Boolean(
    query.data?.hasMore &&
      (paginationMode === 'OFFSET' || query.data?.nextCursor != null)
  );

  const goNextPage = useCallback(() => {
    if (!query.data?.hasMore) return;
    if (paginationMode === 'KEYSET') {
      const next = query.data.nextCursor;
      if (next) {
        setCursorStack((prev) => [...prev, next]);
      }
    } else {
      setOffset((prev) => prev + pageSize);
    }
  }, [paginationMode, pageSize, query.data]);

  const goPrevPage = useCallback(() => {
    if (paginationMode === 'KEYSET') {
      setCursorStack((prev) => (prev.length > 0 ? prev.slice(0, -1) : prev));
    } else {
      setOffset((prev) => Math.max(0, prev - pageSize));
    }
  }, [paginationMode, pageSize]);

  const pageNumber =
    paginationMode === 'KEYSET'
      ? cursorStack.length + 1
      : Math.floor(offset / pageSize) + 1;

  return {
    snapshotId,
    allColumns,
    visibleColumns,
    setVisibleColumns,
    toggleColumnVisibility,
    showAllColumns,

    searchTerm,
    debouncedSearchTerm,
    setSearchTerm,
    searchColumns,
    setSearchColumns,

    filter,
    setFilter,
    clearFilter,

    sort,
    setSort,
    toggleSortColumn,
    toggleNullsOrder,

    paginationMode,
    setPaginationMode,
    pageSize,
    setPageSize,
    cursorStack,
    offset,
    pageNumber,
    canGoPrev,
    canGoNext,
    goNextPage,
    goPrevPage,
    resetPagination,

    includeFilteredCount,
    setIncludeFilteredCount,
    includeExplain,
    setIncludeExplain,

    queryRequest,
    data: query.data,
    isLoading: query.isLoading,
    isFetching: query.isFetching,
    isPlaceholderData: query.isPlaceholderData,
    error: query.error ?? null,
    refetch: () => {
      void query.refetch();
    },
  };
}
