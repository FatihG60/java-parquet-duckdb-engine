import { useMemo, useRef, useState } from 'react';
import {
  AlertCircle,
  CheckCircle2,
  Download,
  FileSpreadsheet,
  Loader2,
  Server,
  X,
} from 'lucide-react';
import { apiClient, type DirectExportResult } from '../../api/client.ts';
import type {
  ExportFormat,
  ExportJobStatus,
  ExportRequest,
  FilterGroup,
  SearchSpec,
  SnapshotSummary,
  SortSpec,
} from '../../api/types.ts';
import { countFilterConditions } from '../FilterBuilder/FilterBuilder.tsx';

export interface ExportModalProps {
  isOpen: boolean;
  onClose: () => void;
  snapshot: SnapshotSummary | null;
  visibleColumns: string[];
  allColumns: string[];
  search?: SearchSpec;
  filter: FilterGroup;
  sort: SortSpec[];
  onCreateExportJob: (args: {
    snapshotId: string;
    request: ExportRequest;
  }) => Promise<ExportJobStatus>;
  isCreatingJob: boolean;
}

const FORMAT_OPTIONS: Array<{
  format: ExportFormat;
  label: string;
  description: string;
}> = [
  {
    format: 'XLSX',
    label: 'Excel (.xlsx - fastexcel)',
    description: 'Düşük bellekli akışlı XLSX, çoklu sayfa bölme destekli',
  },
  {
    format: 'XLSX_DUCKDB',
    label: 'Excel (.xlsx - DuckDB Yerel)',
    description: 'DuckDB COPY (FORMAT XLSX) ile yerel üretim',
  },
  {
    format: 'CSV_TURKISH_EXCEL',
    label: 'CSV (Türkçe Excel)',
    description: 'Noktalı virgül (;) ayraç ve UTF-8 BOM',
  },
  {
    format: 'CSV',
    label: 'CSV (Standart UTF-8)',
    description: 'Virgül ayraçlı standart RFC 4180 CSV',
  },
  {
    format: 'CSV_GZIP',
    label: 'CSV Sıkıştırılmış (.csv.gz)',
    description: 'GZIP sıkıştırmalı akışlı CSV arşivi',
  },
  {
    format: 'PARQUET_ZSTD',
    label: 'Parquet (ZSTD)',
    description: 'Filtreli/sıralı alt küme için ZSTD Parquet dosyası',
  },
  {
    format: 'NDJSON',
    label: 'NDJSON (Satır JSON)',
    description: 'Her satır bir JSON nesnesi olacak şekilde akış',
  },
];

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const kb = bytes / 1024;
  if (kb < 1024) return `${kb.toFixed(1)} KB`;
  const mb = kb / 1024;
  if (mb < 1024) return `${mb.toFixed(2)} MB`;
  return `${(mb / 1024).toFixed(2)} GB`;
}

export function ExportModal({
  isOpen,
  onClose,
  snapshot,
  visibleColumns,
  allColumns,
  search,
  filter,
  sort,
  onCreateExportJob,
  isCreatingJob,
}: ExportModalProps) {
  const [format, setFormat] = useState<ExportFormat>('XLSX');
  const [deliveryMode, setDeliveryMode] = useState<'DIRECT' | 'ASYNC'>('DIRECT');
  const [sheetName, setSheetName] = useState<string>('Orders');
  const [autoSplitSheets, setAutoSplitSheets] = useState<boolean>(true);
  const [filename, setFilename] = useState<string>('');
  const [onlyVisibleColumns, setOnlyVisibleColumns] = useState<boolean>(true);

  const [isStreaming, setIsStreaming] = useState<boolean>(false);
  const [directResult, setDirectResult] = useState<DirectExportResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  const activeFilterCount = useMemo(() => countFilterConditions(filter), [filter]);

  if (!isOpen || !snapshot) return null;

  const isXlsx = format === 'XLSX' || format === 'XLSX_DUCKDB';
  const isAllColsSelected =
    allColumns.length > 0 && visibleColumns.length === allColumns.length;
  const projectedCols =
    onlyVisibleColumns && !isAllColsSelected ? visibleColumns : undefined;

  const buildPayload = (): ExportRequest => ({
    columns: projectedCols,
    search: search && search.term.trim().length > 0 ? search : undefined,
    filter: filter.children.length > 0 ? filter : undefined,
    sort: sort.length > 0 ? sort : undefined,
    format,
    sheetName: isXlsx && sheetName.trim() ? sheetName.trim() : undefined,
    autoSplitSheets: format === 'XLSX' ? autoSplitSheets : undefined,
    filename: filename.trim() ? filename.trim() : undefined,
  });

  const handleCancelDirect = () => {
    abortRef.current?.abort();
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setDirectResult(null);

    const payload = buildPayload();

    if (deliveryMode === 'DIRECT') {
      const controller = new AbortController();
      abortRef.current = controller;
      setIsStreaming(true);
      try {
        const res = await apiClient.downloadDirectExport(
          snapshot.id,
          payload,
          controller.signal
        );
        setDirectResult(res);
      } catch (err) {
        if (err instanceof Error && err.name === 'AbortError') {
          setError('Doğrudan dışa aktarım kullanıcı tarafından iptal edildi.');
        } else {
          setError(err instanceof Error ? err.message : 'Dışa aktarım başarısız');
        }
      } finally {
        setIsStreaming(false);
        abortRef.current = null;
      }
      return;
    }

    try {
      await onCreateExportJob({ snapshotId: snapshot.id, request: payload });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Arka plan işi başlatılamadı');
    }
  };

  const busy = isStreaming || isCreatingJob;

  return (
    <div
      className="fixed inset-0 z-50 bg-black/75 flex items-center justify-center p-4"
      role="dialog"
      aria-modal="true"
      aria-labelledby="export-modal-title"
    >
      <div className="w-full max-w-xl bg-[#0F1117] border border-[#2A2F40] rounded-md shadow-2xl overflow-hidden flex flex-col max-h-[90vh]">
        {/* Header */}
        <div className="h-10 px-4 border-b border-[#1E2230] flex items-center justify-between shrink-0">
          <div className="flex items-center gap-2">
            <FileSpreadsheet className="w-4 h-4 text-[#3B82F6]" strokeWidth={1.5} />
            <h2 id="export-modal-title" className="text-[13px] font-semibold text-[#ECEEF2]">
              Görünümü Dışa Aktar
            </h2>
          </div>
          <button
            type="button"
            onClick={() => {
              if (isStreaming) handleCancelDirect();
              onClose();
            }}
            aria-label="Kapat"
            className="p-1 text-[#636875] hover:text-[#ECEEF2] rounded hover:bg-[#1C202B] cursor-pointer"
          >
            <X className="w-4 h-4" strokeWidth={1.5} />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="p-4 space-y-4 overflow-y-auto">
          {/* Active Query Context Summary */}
          <div className="p-2.5 rounded border border-[#1E2230] bg-[#0A0B0E] space-y-1.5">
            <div className="flex items-center justify-between text-[11px]">
              <span className="text-[#9499A6]">Kaynak Snapshot</span>
              <span className="font-mono-code text-[#ECEEF2]">{snapshot.name}</span>
            </div>
            <div className="flex flex-wrap items-center gap-2 text-[11px] text-[#636875] tabular-nums">
              <span>
                Filtre:{' '}
                <strong className="text-[#ECEEF2] font-medium">
                  {activeFilterCount} kural
                </strong>
              </span>
              <span>•</span>
              <span>
                Arama:{' '}
                <strong className="text-[#ECEEF2] font-medium">
                  {search && search.term.trim() ? `"${search.term.trim()}"` : 'Yok'}
                </strong>
              </span>
              <span>•</span>
              <span>
                Sıralama:{' '}
                <strong className="text-[#ECEEF2] font-medium">
                  {sort.length > 0 ? `${sort.length} sütun` : 'Varsayılan'}
                </strong>
              </span>
            </div>
          </div>

          {/* Delivery Mode */}
          <div>
            <span className="block text-[11px] font-medium text-[#9499A6] mb-1.5">
              Aktarım Yöntemi
            </span>
            <div className="grid grid-cols-2 gap-2">
              <button
                type="button"
                disabled={busy}
                onClick={() => setDeliveryMode('DIRECT')}
                className={`p-2.5 rounded border text-left transition-colors cursor-pointer ${
                  deliveryMode === 'DIRECT'
                    ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                    : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B]'
                }`}
              >
                <div className="flex items-center gap-1.5 text-[12px] font-medium">
                  <Download className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
                  <span>Doğrudan Akış (Stream)</span>
                </div>
                <div className="mt-0.5 text-[11px] text-[#636875]">
                  POST /export üzerinden anında dosya indirme
                </div>
              </button>

              <button
                type="button"
                disabled={busy}
                onClick={() => setDeliveryMode('ASYNC')}
                className={`p-2.5 rounded border text-left transition-colors cursor-pointer ${
                  deliveryMode === 'ASYNC'
                    ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                    : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B]'
                }`}
              >
                <div className="flex items-center gap-1.5 text-[12px] font-medium">
                  <Server className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
                  <span>Arka Plan İşi (Async Job)</span>
                </div>
                <div className="mt-0.5 text-[11px] text-[#636875]">
                  POST /export/jobs ile kuyruğa al ve canlı takip et
                </div>
              </button>
            </div>
          </div>

          {/* Format Selection */}
          <div>
            <span className="block text-[11px] font-medium text-[#9499A6] mb-1.5">
              Dosya Formatı
            </span>
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-1.5">
              {FORMAT_OPTIONS.map((opt) => {
                const selected = format === opt.format;
                return (
                  <button
                    key={opt.format}
                    type="button"
                    disabled={busy}
                    onClick={() => setFormat(opt.format)}
                    className={`px-2.5 py-2 rounded border text-left transition-colors cursor-pointer ${
                      selected
                        ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                        : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B]'
                    }`}
                  >
                    <div className="text-[12px] font-medium text-[#ECEEF2]">
                      {opt.label}
                    </div>
                    <div className="text-[10px] text-[#636875] mt-0.5">
                      {opt.description}
                    </div>
                  </button>
                );
              })}
            </div>
          </div>

          {/* Format-specific options & Filename */}
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div>
              <label
                htmlFor="export-filename"
                className="block text-[11px] font-medium text-[#9499A6] mb-1"
              >
                Dosya Adı (İsteğe Bağlı)
              </label>
              <input
                id="export-filename"
                type="text"
                value={filename}
                onChange={(e) => setFilename(e.target.value)}
                placeholder={`${snapshot.id}-export`}
                className="w-full h-7 px-2.5 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] font-mono-code focus:outline-none focus:border-[#3B82F6]"
              />
            </div>

            {isXlsx && (
              <div>
                <label
                  htmlFor="export-sheet-name"
                  className="block text-[11px] font-medium text-[#9499A6] mb-1"
                >
                  Excel Sayfa Adı (sheetName)
                </label>
                <input
                  id="export-sheet-name"
                  type="text"
                  value={sheetName}
                  onChange={(e) => setSheetName(e.target.value)}
                  placeholder="Orders"
                  className="w-full h-7 px-2.5 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] font-mono-code focus:outline-none focus:border-[#3B82F6]"
                />
              </div>
            )}
          </div>

          {/* Checkboxes */}
          <div className="space-y-2">
            <label className="flex items-center gap-2 text-[12px] text-[#ECEEF2] cursor-pointer select-none">
              <input
                type="checkbox"
                checked={onlyVisibleColumns}
                onChange={(e) => setOnlyVisibleColumns(e.target.checked)}
                className="accent-[#3B82F6]"
              />
              <span>
                Yalnızca görünür sütunları aktar ({visibleColumns.length}/
                {allColumns.length})
              </span>
            </label>

            {format === 'XLSX' && (
              <label className="flex items-center gap-2 text-[12px] text-[#ECEEF2] cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={autoSplitSheets}
                  onChange={(e) => setAutoSplitSheets(e.target.checked)}
                  className="accent-[#3B82F6]"
                />
                <span>
                  Excel satır sınırında (1.048.575) otomatik yeni sayfaya böl (autoSplitSheets)
                </span>
              </label>
            )}
          </div>

          {error && (
            <div className="px-3 py-2 rounded border border-red-500/40 bg-red-500/10 text-[12px] text-red-300 flex items-center gap-2">
              <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.5} />
              <span>{error}</span>
            </div>
          )}

          {directResult && (
            <div className="px-3 py-2 rounded border border-emerald-500/40 bg-emerald-500/10 text-[12px] text-emerald-300 flex items-center gap-2">
              <CheckCircle2 className="w-4 h-4 shrink-0" strokeWidth={1.5} />
              <span className="tabular-nums">
                İndirildi: <strong className="font-mono-code">{directResult.filename}</strong> (
                {directResult.exportedRows !== null
                  ? `${directResult.exportedRows.toLocaleString('tr-TR')} satır, `
                  : ''}
                {formatBytes(directResult.byteLength)}
                {directResult.exportMs !== null ? `, ${directResult.exportMs} ms` : ''})
              </span>
            </div>
          )}

          {/* Footer */}
          <div className="pt-2 border-t border-[#1E2230] flex items-center justify-end gap-2">
            {isStreaming ? (
              <button
                type="button"
                onClick={handleCancelDirect}
                className="h-7 px-3 rounded border border-red-500/50 bg-red-500/10 hover:bg-red-500/20 text-[12px] text-red-300 cursor-pointer"
              >
                Aktarımı İptal Et
              </button>
            ) : (
              <button
                type="button"
                onClick={onClose}
                disabled={busy}
                className="h-7 px-3 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[12px] text-[#9499A6] cursor-pointer"
              >
                Kapat
              </button>
            )}

            <button
              type="submit"
              disabled={busy}
              className="h-7 px-3.5 rounded bg-[#3B82F6] hover:bg-[#2563EB] disabled:opacity-50 text-white text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer"
            >
              {busy ? (
                <>
                  <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.5} />
                  <span>
                    {deliveryMode === 'DIRECT' ? 'Aktarılıyor...' : 'Başlatılıyor...'}
                  </span>
                </>
              ) : (
                <>
                  <Download className="w-3.5 h-3.5" strokeWidth={1.5} />
                  <span>
                    {deliveryMode === 'DIRECT' ? 'İndirmeyi Başlat' : 'Arka Plan İşi Oluştur'}
                  </span>
                </>
              )}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
