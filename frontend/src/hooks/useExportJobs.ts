import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { apiClient } from '../api/client.ts';
import type { ExportJobStatus, ExportRequest, ListExportJobsResponse } from '../api/types.ts';

export const EXPORT_JOBS_QUERY_KEY = ['export-jobs'] as const;

export function useExportJobs() {
  const queryClient = useQueryClient();

  const jobsQuery = useQuery<ListExportJobsResponse, Error>({
    queryKey: EXPORT_JOBS_QUERY_KEY,
    queryFn: ({ signal }) => apiClient.listExportJobs(signal),
    refetchInterval: (query) => {
      const jobs = query.state.data?.jobs ?? [];
      const hasActive = jobs.some(
        (job) => job.status === 'PENDING' || job.status === 'RUNNING'
      );
      return hasActive ? 1000 : false;
    },
  });

  const createJobMutation = useMutation<
    ExportJobStatus,
    Error,
    { snapshotId: string; request: ExportRequest }
  >({
    mutationFn: ({ snapshotId, request }) =>
      apiClient.createExportJob(snapshotId, request),
    onSuccess: (created) => {
      queryClient.setQueryData<ListExportJobsResponse>(
        EXPORT_JOBS_QUERY_KEY,
        (prev) => {
          const existing = prev?.jobs ?? [];
          return {
            jobs: [created, ...existing.filter((j) => j.jobId !== created.jobId)],
          };
        }
      );
      void queryClient.invalidateQueries({ queryKey: EXPORT_JOBS_QUERY_KEY });
    },
  });

  const jobs = jobsQuery.data?.jobs ?? [];
  const hasActiveJobs = jobs.some(
    (job) => job.status === 'PENDING' || job.status === 'RUNNING'
  );

  return {
    jobs,
    hasActiveJobs,
    isLoading: jobsQuery.isLoading,
    error: jobsQuery.error ?? null,
    refetch: () => {
      void jobsQuery.refetch();
    },
    createExportJob: createJobMutation.mutateAsync,
    isCreatingJob: createJobMutation.isPending,
  };
}
