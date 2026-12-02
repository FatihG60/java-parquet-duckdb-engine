import { useState } from 'react';
import {
  AlertCircle,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Download,
  Loader2,
  Server,
} from 'lucide-react';
import type { ExportJobStatus } from '../../api/types.ts';

export interface ExportJobsBarProps {
  jobs: ExportJobStatus[];
  hasActiveJobs: boolean;
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const kb = bytes / 1024;
  if (kb < 1024) return `${kb.toFixed(1)} KB`;
  const mb = kb / 1024;
  if (mb < 1024) return `${mb.toFixed(2)} MB`;
  return `${(mb / 1024).toFixed(2)} GB`;
}

export function ExportJobsBar({ jobs, hasActiveJobs }: ExportJobsBarProps) {
  const [collapsed, setCollapsed] = useState(false);

  if (jobs.length === 0) return null;

  return (
    <section
      aria-label="Asenkron Dışa Aktarım İşleri"
      className="shrink-0 bg-[#0F1117] border-t border-[#1E2230]"
    >
      {/* Header strip */}
      <div className="h-8 px-3 flex items-center justify-between border-b border-[#1E2230]/70">
        <button
          type="button"
          onClick={() => setCollapsed((c) => !c)}
          className="flex items-center gap-2 text-[11px] font-medium text-[#ECEEF2] cursor-pointer"
        >
          {collapsed ? (
            <ChevronUp className="w-3.5 h-3.5 text-[#636875]" strokeWidth={1.5} />
          ) : (
            <ChevronDown className="w-3.5 h-3.5 text-[#636875]" strokeWidth={1.5} />
          )}
          <Server
            className={`w-3.5 h-3.5 ${hasActiveJobs ? 'text-[#3B82F6]' : 'text-[#636875]'}`}
            strokeWidth={1.5}
          />
          <span>Dışa Aktarım İşleri</span>
          <span className="px-1.5 py-0.5 rounded bg-[#161922] border border-[#2A2F40] text-[10px] text-[#9499A6] tabular-nums">
            {jobs.length}
          </span>
          {hasActiveJobs && (
            <span className="inline-flex items-center gap-1 text-[10px] text-[#3B82F6]">
              <Loader2 className="w-3 h-3 animate-spin" strokeWidth={1.5} />
              <span>İşleniyor</span>
            </span>
          )}
        </button>
      </div>

      {/* Job list */}
      {!collapsed && (
        <div className="max-h-36 overflow-y-auto divide-y divide-[#1E2230]">
          {jobs.map((job) => {
            const isRunning = job.status === 'PENDING' || job.status === 'RUNNING';
            const isReady = job.status === 'READY';
            const isFailed = job.status === 'FAILED';

            return (
              <div
                key={job.jobId}
                className="px-3 py-2 flex items-center justify-between gap-4 text-[11px]"
              >
                <div className="flex items-center gap-2.5 min-w-0 flex-1">
                  {isRunning ? (
                    <Loader2
                      className="w-3.5 h-3.5 animate-spin text-[#3B82F6] shrink-0"
                      strokeWidth={1.5}
                    />
                  ) : isReady ? (
                    <CheckCircle2
                      className="w-3.5 h-3.5 text-emerald-400 shrink-0"
                      strokeWidth={1.5}
                    />
                  ) : (
                    <AlertCircle
                      className="w-3.5 h-3.5 text-red-400 shrink-0"
                      strokeWidth={1.5}
                    />
                  )}

                  <span className="font-mono-code text-[#ECEEF2] truncate">
                    {job.filename}
                  </span>

                  <span className="px-1.5 py-0.5 rounded bg-[#161922] border border-[#2A2F40] text-[10px] font-mono-code text-[#9499A6] shrink-0">
                    {job.format}
                  </span>

                  {/* Live progress bar */}
                  <div className="w-28 h-1.5 rounded-full bg-[#161922] border border-[#1E2230] overflow-hidden shrink-0">
                    <div
                      className={`h-full transition-all ${
                        isReady
                          ? 'w-full bg-emerald-500'
                          : isFailed
                            ? 'w-full bg-red-500'
                            : 'w-2/3 bg-[#3B82F6] animate-pulse'
                      }`}
                    />
                  </div>
                </div>

                <div className="flex items-center gap-3 shrink-0 tabular-nums">
                  {isReady && (
                    <span className="text-[#9499A6] font-mono-code">
                      {job.rowCount.toLocaleString('tr-TR')} satır •{' '}
                      {formatBytes(job.bytesWritten)} • {job.elapsedMs} ms
                    </span>
                  )}

                  {isRunning && (
                    <span className="text-[#9499A6]">
                      {job.status === 'PENDING' ? 'Sırada...' : 'Yazılıyor...'}
                    </span>
                  )}

                  {isFailed && (
                    <span className="text-red-400 truncate max-w-xs" title={job.error ?? undefined}>
                      {job.error ?? 'Hata oluştu'}
                    </span>
                  )}

                  {isReady && job.downloadUrl && (
                    <a
                      href={job.downloadUrl}
                      download={job.filename}
                      className="h-6 px-2.5 rounded bg-[#3B82F6] hover:bg-[#2563EB] text-white font-medium inline-flex items-center gap-1 transition-colors"
                    >
                      <Download className="w-3 h-3" strokeWidth={1.5} />
                      <span>İndir</span>
                    </a>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      )}
    </section>
  );
}
