import { useState } from 'react';
import {
  FileSpreadsheet,
  HardDrive,
  Loader2,
  Plus,
  RefreshCw,
  Trash2,
} from 'lucide-react';
import type { HealthResponse, SnapshotSummary } from '../../api/types.ts';

export interface SnapshotSidebarProps {
  snapshots: SnapshotSummary[];
  activeSnapshotId: string | null;
  onSelectSnapshot: (id: string) => void;
  onOpenNewSnapshot: () => void;
  onDeleteSnapshot: (id: string) => Promise<void> | void;
  onRefresh: () => void;
  isLoading: boolean;
  deletingId?: string | null;
  health?: HealthResponse;
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const kb = bytes / 1024;
  if (kb < 1024) return `${kb.toFixed(1)} KB`;
  const mb = kb / 1024;
  if (mb < 1024) return `${mb.toFixed(2)} MB`;
  return `${(mb / 1024).toFixed(2)} GB`;
}

function formatRowCount(count: number): string {
  return count.toLocaleString('tr-TR');
}

export function SnapshotSidebar({
  snapshots,
  activeSnapshotId,
  onSelectSnapshot,
  onOpenNewSnapshot,
  onDeleteSnapshot,
  onRefresh,
  isLoading,
  deletingId,
  health,
}: SnapshotSidebarProps) {
  const [confirmDeleteId, setConfirmDeleteId] = useState<string | null>(null);

  const handleDeleteClick = async (id: string) => {
    if (confirmDeleteId !== id) {
      setConfirmDeleteId(id);
      return;
    }
    setConfirmDeleteId(null);
    await onDeleteSnapshot(id);
  };

  return (
    <aside className="w-[260px] shrink-0 bg-[#0F1117] border-r border-[#1E2230] flex flex-col h-full select-none">
      {/* Header */}
      <div className="h-9 px-3 border-b border-[#1E2230] flex items-center justify-between shrink-0">
        <span className="text-[11px] font-semibold uppercase tracking-wider text-[#636875]">
          Snapshotlar
        </span>
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={onRefresh}
            title="Listeyi yenile"
            aria-label="Snapshot listesini yenile"
            className="p-1 rounded text-[#9499A6] hover:text-[#ECEEF2] hover:bg-[#1C202B] transition-colors cursor-pointer"
          >
            <RefreshCw
              className={`w-3.5 h-3.5 ${isLoading ? 'animate-spin' : ''}`}
              strokeWidth={1.5}
            />
          </button>
          <button
            type="button"
            onClick={onOpenNewSnapshot}
            className="h-6 px-2 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[#ECEEF2] text-[11px] font-medium flex items-center gap-1 transition-colors cursor-pointer"
          >
            <Plus className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
            <span>Yeni</span>
          </button>
        </div>
      </div>

      {/* Snapshot List */}
      <div className="flex-1 overflow-y-auto">
        {isLoading && snapshots.length === 0 ? (
          <div className="px-3 py-6 flex items-center gap-2 text-[12px] text-[#9499A6]">
            <Loader2 className="w-3.5 h-3.5 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
            <span>Snapshotlar yükleniyor...</span>
          </div>
        ) : snapshots.length === 0 ? (
          <div className="px-3 py-6 text-[12px] text-[#636875] space-y-2">
            <p>Henüz Parquet snapshot yok.</p>
            <button
              type="button"
              onClick={onOpenNewSnapshot}
              className="text-[#3B82F6] hover:underline text-[12px] cursor-pointer"
            >
              İlk snapshotı oluştur
            </button>
          </div>
        ) : (
          <ul className="divide-y divide-[#1E2230]">
            {snapshots.map((snap) => {
              const isActive = snap.id === activeSnapshotId;
              const isDeleting = deletingId === snap.id;
              const isConfirming = confirmDeleteId === snap.id;

              return (
                <li
                  key={snap.id}
                  className={`group relative transition-colors ${
                    isActive
                      ? 'bg-[#192338] border-l-2 border-l-[#3B82F6]'
                      : 'hover:bg-[#1C202B] border-l-2 border-l-transparent'
                  }`}
                >
                  <div
                    role="button"
                    tabIndex={0}
                    onClick={() => {
                      setConfirmDeleteId(null);
                      onSelectSnapshot(snap.id);
                    }}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        setConfirmDeleteId(null);
                        onSelectSnapshot(snap.id);
                      }
                    }}
                    className="px-3 py-2.5 cursor-pointer outline-none focus-visible:ring-1 focus-visible:ring-[#3B82F6]"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <div className="flex items-center gap-1.5 min-w-0">
                        <FileSpreadsheet
                          className={`w-3.5 h-3.5 shrink-0 ${
                            isActive ? 'text-[#3B82F6]' : 'text-[#636875]'
                          }`}
                          strokeWidth={1.5}
                        />
                        <span
                          className={`text-[12px] font-medium truncate ${
                            isActive ? 'text-[#ECEEF2]' : 'text-[#ECEEF2]/90'
                          }`}
                        >
                          {snap.name}
                        </span>
                      </div>

                      <div className="flex items-center gap-1 shrink-0">
                        <span className="px-1.5 py-0.5 text-[10px] font-mono-code bg-[#161922] border border-[#2A2F40] rounded text-[#9499A6]">
                          {snap.compression}
                        </span>
                        <button
                          type="button"
                          disabled={isDeleting || snapshots.length <= 1}
                          onClick={(e) => {
                            e.stopPropagation();
                            void handleDeleteClick(snap.id);
                          }}
                          onBlur={() => {
                            if (isConfirming) setConfirmDeleteId(null);
                          }}
                          title={
                            snapshots.length <= 1
                              ? 'Son kalan snapshot silinemez'
                              : isConfirming
                                ? 'Silmeyi onaylamak için tekrar tıklayın'
                                : 'Snapshotı sil'
                          }
                          aria-label={`${snap.name} snapshotını sil`}
                          className={`p-1 rounded transition-colors cursor-pointer disabled:opacity-30 disabled:pointer-events-none ${
                            isConfirming
                              ? 'text-red-400 bg-red-500/15'
                              : 'text-[#636875] opacity-0 group-hover:opacity-100 hover:text-red-400 hover:bg-[#161922]'
                          }`}
                        >
                          {isDeleting ? (
                            <Loader2 className="w-3 h-3 animate-spin" strokeWidth={1.5} />
                          ) : (
                            <Trash2 className="w-3 h-3" strokeWidth={1.5} />
                          )}
                        </button>
                      </div>
                    </div>

                    <div className="mt-1.5 flex items-center justify-between text-[11px] text-[#9499A6] tabular-nums">
                      <span>{formatRowCount(snap.rowCount)} satır</span>
                      <span>{formatBytes(snap.fileSizeBytes)}</span>
                    </div>

                    <div className="mt-0.5 flex items-center justify-between text-[11px] text-[#636875] tabular-nums">
                      <span>{snap.numRowGroups} row-group</span>
                      <span>{snap.compressionRatio.toFixed(2)}x oran</span>
                    </div>
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </div>

      {/* Footer */}
      <div className="px-3 py-2 border-t border-[#1E2230] text-[11px] text-[#636875] flex items-center justify-between shrink-0">
        <span className="flex items-center gap-1.5">
          <HardDrive className="w-3 h-3" strokeWidth={1.5} />
          <span className="tabular-nums">{snapshots.length} aktif dosya</span>
        </span>
        {health && (
          <span className="tabular-nums font-mono-code">
            {health.availableProcessors} CPU
          </span>
        )}
      </div>
    </aside>
  );
}
