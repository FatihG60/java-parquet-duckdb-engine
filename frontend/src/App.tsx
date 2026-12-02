import { useEffect, useMemo, useState } from 'react';
import {
  QueryClient,
  QueryClientProvider,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { apiClient } from './api/client.ts';
import { useTelemetry } from './api/telemetry.ts';
import type {
  ActiveWorkspaceTab,
  CreateSnapshotRequest,
  CreateSnapshotResponse,
  FilterCondition,
  FilterGroup,
  FilterNode,
  HealthResponse,
  ListSnapshotsResponse,
  SearchSpec,
} from './api/types.ts';
import { ApiInspectorDrawer } from './components/ApiInspector/ApiInspectorDrawer.tsx';
import { ExplainDrawer } from './components/DataGrid/ExplainDrawer.tsx';
import { PaginationBar } from './components/DataGrid/PaginationBar.tsx';
import { VirtualizedDataGrid } from './components/DataGrid/VirtualizedDataGrid.tsx';
import { ExportJobsBar } from './components/Export/ExportJobsBar.tsx';
import { ExportModal } from './components/Export/ExportModal.tsx';
import { FilterBuilder, isFilterGroup } from './components/FilterBuilder/FilterBuilder.tsx';
import { GroupAggregateView } from './components/GroupView/GroupAggregateView.tsx';
import { ParquetInternalsView } from './components/MetadataView/ParquetInternalsView.tsx';
import { ColumnVisibilityPopover } from './components/Shell/ColumnVisibilityPopover.tsx';
import { NewSnapshotModal } from './components/Shell/NewSnapshotModal.tsx';
import { SnapshotSidebar } from './components/Shell/SnapshotSidebar.tsx';
import { TopCommandBar } from './components/Shell/TopCommandBar.tsx';
import { useExportJobs } from './hooks/useExportJobs.ts';
import { useSnapshotGrid } from './hooks/useSnapshotGrid.ts';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      refetchOnWindowFocus: false,
    },
  },
});

function mergeColumnFilterNode(
  prev: FilterGroup,
  targetColumns: Set<string>,
  newNodes: FilterNode[]
): FilterGroup {
  const remaining = prev.children.filter((child) => {
    if (isFilterGroup(child)) return true;
    return !targetColumns.has(child.column);
  });
  if (prev.operator === 'AND') {
    return {
      operator: 'AND',
      children: [...remaining, ...newNodes],
    };
  }
  return {
    operator: 'AND',
    children: [prev, ...newNodes],
  };
}

function WorkbenchShell() {
  const qc = useQueryClient();
  const [activeTab, setActiveTab] = useState<ActiveWorkspaceTab>('grid');
  const [selectedSnapshotId, setSelectedSnapshotId] = useState<string | null>(null);
  const [isNewSnapshotOpen, setIsNewSnapshotOpen] = useState(false);
  const [isExportOpen, setIsExportOpen] = useState(false);
  const [isInspectorOpen, setIsInspectorOpen] = useState(false);
  const [isExplainOpen, setIsExplainOpen] = useState(false);
  const [deletingId, setDeletingId] = useState<string | null>(null);

  const telemetry = useTelemetry();
  const exportJobs = useExportJobs();

  const healthQuery = useQuery<HealthResponse, Error>({
    queryKey: ['health'],
    queryFn: ({ signal }) => apiClient.getHealth(signal),
    refetchInterval: 15_000,
  });

  const snapshotsQuery = useQuery<ListSnapshotsResponse, Error>({
    queryKey: ['snapshots'],
    queryFn: ({ signal }) => apiClient.listSnapshots(signal),
  });

  const snapshots = useMemo(
    () => snapshotsQuery.data?.snapshots ?? [],
    [snapshotsQuery.data]
  );

  useEffect(() => {
    if (snapshots.length === 0) {
      setSelectedSnapshotId(null);
      return;
    }
    if (!selectedSnapshotId || !snapshots.some((s) => s.id === selectedSnapshotId)) {
      setSelectedSnapshotId(snapshots[0].id);
    }
  }, [snapshots, selectedSnapshotId]);

  const activeSnapshot = useMemo(
    () => snapshots.find((s) => s.id === selectedSnapshotId) ?? null,
    [snapshots, selectedSnapshotId]
  );

  const grid = useSnapshotGrid({
    snapshot: activeSnapshot,
    defaultPageSize: 50,
  });

  const createSnapshotMutation = useMutation<
    CreateSnapshotResponse,
    Error,
    CreateSnapshotRequest
  >({
    mutationFn: async (req) => {
      const targetRows = req.rowCount ?? 250_000;
      if (targetRows >= 1_000_000) {
        let job = await apiClient.createSnapshotJob(req);
        while (job.status === 'PENDING' || job.status === 'RUNNING') {
          await new Promise((r) => window.setTimeout(r, 400));
          job = await apiClient.getSnapshotJob(job.jobId);
        }
        if (job.status === 'FAILED' || !job.snapshot) {
          throw new Error(job.error ?? 'Asenkron snapshot üretimi başarısız');
        }
        return job.snapshot;
      }
      return apiClient.createSnapshot(req);
    },
    onSuccess: (created) => {
      setSelectedSnapshotId(created.id);
      void qc.invalidateQueries({ queryKey: ['snapshots'] });
      void qc.invalidateQueries({ queryKey: ['health'] });
    },
  });

  const uploadSnapshotMutation = useMutation<
    CreateSnapshotResponse,
    Error,
    { file: File; options?: { name?: string; sheetName?: string } }
  >({
    mutationFn: ({ file, options }) => apiClient.uploadSnapshotFile(file, options),
    onSuccess: (created) => {
      setSelectedSnapshotId(created.id);
      void qc.invalidateQueries({ queryKey: ['snapshots'] });
      void qc.invalidateQueries({ queryKey: ['health'] });
    },
  });

  const deleteSnapshotMutation = useMutation<void, Error, string>({
    mutationFn: (id) => {
      setDeletingId(id);
      return apiClient.deleteSnapshot(id);
    },
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['snapshots'] });
      void qc.invalidateQueries({ queryKey: ['health'] });
    },
    onSettled: () => {
      setDeletingId(null);
    },
  });

  const activeSearchSpec = useMemo<SearchSpec | undefined>(() => {
    const trimmed = grid.debouncedSearchTerm.trim();
    if (!trimmed) return undefined;
    return {
      term: trimmed,
      columns: grid.searchColumns.length > 0 ? grid.searchColumns : undefined,
    };
  }, [grid.debouncedSearchTerm, grid.searchColumns]);

  const handleToggleExplain = () => {
    setIsExplainOpen((prev) => {
      const next = !prev;
      grid.setIncludeExplain(next);
      return next;
    });
  };

  const handleApplyColumnFacet = (column: string, node: FilterNode) => {
    const nextFilter = mergeColumnFilterNode(grid.filter, new Set([column]), [node]);
    grid.setFilter(nextFilter);
  };

  const handleDrillDown = (conditions: FilterCondition[]) => {
    if (conditions.length === 0) return;
    const cols = new Set(conditions.map((c) => c.column));
    const nextFilter = mergeColumnFilterNode(grid.filter, cols, conditions);
    grid.setFilter(nextFilter);
    setActiveTab('grid');
  };

  return (
    <div className="h-screen w-screen flex flex-col bg-[#0A0B0E] text-[#ECEEF2] overflow-hidden">
      <TopCommandBar
        activeTab={activeTab}
        onTabChange={setActiveTab}
        searchTerm={grid.searchTerm}
        onSearchChange={grid.setSearchTerm}
        onOpenExport={() => setIsExportOpen(true)}
        isInspectorOpen={isInspectorOpen}
        onToggleInspector={() => setIsInspectorOpen((prev) => !prev)}
        telemetryCount={telemetry.entries.length}
        health={healthQuery.data}
        healthError={healthQuery.isError}
        activeSnapshot={activeSnapshot}
        columnVisibilitySlot={
          <ColumnVisibilityPopover
            columns={activeSnapshot?.columns ?? []}
            visibleColumns={grid.visibleColumns}
            onToggleColumn={grid.toggleColumnVisibility}
            onShowAll={grid.showAllColumns}
            disabled={!activeSnapshot || activeTab !== 'grid'}
          />
        }
      />

      <div className="flex-1 min-h-0 flex overflow-hidden">
        <SnapshotSidebar
          snapshots={snapshots}
          activeSnapshotId={selectedSnapshotId}
          onSelectSnapshot={(id) => setSelectedSnapshotId(id)}
          onOpenNewSnapshot={() => setIsNewSnapshotOpen(true)}
          onDeleteSnapshot={async (id) => {
            await deleteSnapshotMutation.mutateAsync(id);
          }}
          onRefresh={() => {
            void snapshotsQuery.refetch();
            void healthQuery.refetch();
          }}
          isLoading={snapshotsQuery.isLoading || snapshotsQuery.isFetching}
          deletingId={deletingId}
          health={healthQuery.data}
        />

        <main className="flex-1 min-w-0 min-h-0 flex flex-col overflow-hidden bg-[#0A0B0E]">
          {activeTab === 'grid' && (
            <>
              <FilterBuilder
                snapshotId={grid.snapshotId}
                columns={activeSnapshot?.columns ?? []}
                filter={grid.filter}
                search={activeSearchSpec}
                onChange={grid.setFilter}
                onClear={grid.clearFilter}
              />

              <VirtualizedDataGrid
                snapshotId={grid.snapshotId}
                columns={activeSnapshot?.columns ?? []}
                visibleColumns={grid.visibleColumns}
                rows={grid.data?.rows ?? []}
                sort={grid.sort}
                onToggleSort={grid.toggleSortColumn}
                onToggleNullsOrder={grid.toggleNullsOrder}
                search={activeSearchSpec}
                filter={grid.filter}
                onApplyColumnFacet={handleApplyColumnFacet}
                isLoading={grid.isLoading}
                isFetching={grid.isFetching}
                error={grid.error}
                onRetry={grid.refetch}
              />

              <ExplainDrawer
                isOpen={isExplainOpen}
                onClose={() => {
                  setIsExplainOpen(false);
                  grid.setIncludeExplain(false);
                }}
                explainPlan={grid.data?.explainPlan}
                elapsedMs={grid.data?.elapsedMs}
                isFetching={grid.isFetching}
              />

              <PaginationBar
                mode={grid.paginationMode}
                onModeChange={grid.setPaginationMode}
                pageSize={grid.pageSize}
                onPageSizeChange={grid.setPageSize}
                pageNumber={grid.pageNumber}
                canGoPrev={grid.canGoPrev}
                canGoNext={grid.canGoNext}
                onPrevPage={grid.goPrevPage}
                onNextPage={grid.goNextPage}
                rowCountOnPage={grid.data?.rows.length ?? 0}
                totalUnfilteredRows={grid.data?.totalUnfilteredRows}
                totalFilteredRows={grid.data?.totalFilteredRows}
                elapsedMs={grid.data?.elapsedMs}
                isFetching={grid.isFetching}
                includeExplain={grid.includeExplain}
                isExplainOpen={isExplainOpen}
                onToggleExplain={handleToggleExplain}
              />
            </>
          )}

          {activeTab === 'group' && (
            <GroupAggregateView
              snapshot={activeSnapshot}
              search={activeSearchSpec}
              filter={grid.filter}
              onDrillDown={handleDrillDown}
            />
          )}

          {activeTab === 'metadata' && (
            <ParquetInternalsView snapshotId={grid.snapshotId} />
          )}

          <ExportJobsBar
            jobs={exportJobs.jobs}
            hasActiveJobs={exportJobs.hasActiveJobs}
          />
        </main>

        <ApiInspectorDrawer
          isOpen={isInspectorOpen}
          onClose={() => setIsInspectorOpen(false)}
        />
      </div>

      <NewSnapshotModal
        isOpen={isNewSnapshotOpen}
        onClose={() => setIsNewSnapshotOpen(false)}
        onCreate={(req) => createSnapshotMutation.mutateAsync(req)}
        onUploadFile={(file, options) => uploadSnapshotMutation.mutateAsync({ file, options })}
      />

      <ExportModal
        isOpen={isExportOpen}
        onClose={() => setIsExportOpen(false)}
        snapshot={activeSnapshot}
        visibleColumns={grid.visibleColumns}
        allColumns={grid.allColumns}
        search={activeSearchSpec}
        filter={grid.filter}
        sort={grid.sort}
        onCreateExportJob={exportJobs.createExportJob}
        isCreatingJob={exportJobs.isCreatingJob}
      />
    </div>
  );
}

export default function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <WorkbenchShell />
    </QueryClientProvider>
  );
}
