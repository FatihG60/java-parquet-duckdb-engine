import { useState } from 'react';
import { Loader2, Plus, X } from 'lucide-react';
import type { CreateSnapshotRequest, CreateSnapshotResponse } from '../../api/types.ts';

export interface NewSnapshotModalProps {
  isOpen: boolean;
  onClose: () => void;
  onCreate: (request: CreateSnapshotRequest) => Promise<CreateSnapshotResponse>;
}

const ROW_COUNT_PRESETS: Array<{ label: string; value: number }> = [
  { label: '100K', value: 100_000 },
  { label: '250K', value: 250_000 },
  { label: '500K', value: 500_000 },
  { label: '1M', value: 1_000_000 },
  { label: '2M', value: 2_000_000 },
];

const SORT_CANDIDATES = [
  'created_at',
  'tenant_id',
  'order_date',
  'status',
  'region',
  'amount',
  'id',
];

const COMPRESSION_OPTIONS: Array<'ZSTD' | 'SNAPPY' | 'LZ4'> = ['ZSTD', 'SNAPPY', 'LZ4'];
const ROW_GROUP_PRESETS = [65_536, 125_000, 250_000, 500_000];

export function NewSnapshotModal({
  isOpen,
  onClose,
  onCreate,
}: NewSnapshotModalProps) {
  const [name, setName] = useState<string>('');
  const [rowCount, setRowCount] = useState<number>(250_000);
  const [sortBy, setSortBy] = useState<string[]>(['created_at', 'tenant_id']);
  const [rowGroupSize, setRowGroupSize] = useState<number>(250_000);
  const [compression, setCompression] = useState<'ZSTD' | 'SNAPPY' | 'LZ4'>('ZSTD');
  const [submitting, setSubmitting] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  if (!isOpen) return null;

  const toggleSortCol = (col: string) => {
    setSortBy((prev) =>
      prev.includes(col) ? prev.filter((c) => c !== col) : [...prev, col]
    );
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      const trimmedName = name.trim();
      await onCreate({
        name: trimmedName.length > 0 ? trimmedName : undefined,
        rowCount,
        sortBy: sortBy.length > 0 ? sortBy : undefined,
        rowGroupSize,
        compression,
      });
      setName('');
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Snapshot oluşturulamadı');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 bg-black/70 flex items-center justify-center p-4"
      role="dialog"
      aria-modal="true"
      aria-labelledby="new-snapshot-title"
    >
      <div className="w-full max-w-md bg-[#0F1117] border border-[#2A2F40] rounded-md shadow-2xl overflow-hidden">
        {/* Modal Header */}
        <div className="h-10 px-4 border-b border-[#1E2230] flex items-center justify-between">
          <h2 id="new-snapshot-title" className="text-[13px] font-semibold text-[#ECEEF2]">
            Yeni Parquet Snapshot Oluştur
          </h2>
          <button
            type="button"
            onClick={onClose}
            disabled={submitting}
            aria-label="Kapat"
            className="p-1 text-[#636875] hover:text-[#ECEEF2] rounded hover:bg-[#1C202B] cursor-pointer"
          >
            <X className="w-4 h-4" strokeWidth={1.5} />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="p-4 space-y-4">
          {/* Name */}
          <div>
            <label
              htmlFor="snap-name"
              className="block text-[11px] font-medium text-[#9499A6] mb-1.5"
            >
              Snapshot Adı (İsteğe Bağlı)
            </label>
            <input
              id="snap-name"
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder={`orders-${Math.round(rowCount / 1000)}k`}
              className="w-full h-8 px-2.5 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6] font-mono-code"
            />
          </div>

          {/* Row count presets */}
          <div>
            <span className="block text-[11px] font-medium text-[#9499A6] mb-1.5">
              Sentetik Satır Sayısı
            </span>
            <div className="grid grid-cols-5 gap-1.5">
              {ROW_COUNT_PRESETS.map((preset) => {
                const selected = rowCount === preset.value;
                return (
                  <button
                    key={preset.value}
                    type="button"
                    onClick={() => setRowCount(preset.value)}
                    className={`h-7 rounded border text-[12px] tabular-nums font-medium transition-colors cursor-pointer ${
                      selected
                        ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                        : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
                    }`}
                  >
                    {preset.label}
                  </button>
                );
              })}
            </div>
          </div>

          {/* Compression & RowGroupSize */}
          <div className="grid grid-cols-2 gap-3">
            <div>
              <span className="block text-[11px] font-medium text-[#9499A6] mb-1.5">
                Sıkıştırma Codec
              </span>
              <div className="grid grid-cols-3 gap-1">
                {COMPRESSION_OPTIONS.map((codec) => {
                  const selected = compression === codec;
                  return (
                    <button
                      key={codec}
                      type="button"
                      onClick={() => setCompression(codec)}
                      className={`h-7 rounded border text-[11px] font-mono-code transition-colors cursor-pointer ${
                        selected
                          ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                          : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B]'
                      }`}
                    >
                      {codec}
                    </button>
                  );
                })}
              </div>
            </div>

            <div>
              <label
                htmlFor="rg-size"
                className="block text-[11px] font-medium text-[#9499A6] mb-1.5"
              >
                Row-Group Boyutu
              </label>
              <select
                id="rg-size"
                value={rowGroupSize}
                onChange={(e) => setRowGroupSize(Number(e.target.value))}
                className="w-full h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] tabular-nums focus:outline-none focus:border-[#3B82F6]"
              >
                {ROW_GROUP_PRESETS.map((size) => (
                  <option key={size} value={size}>
                    {size.toLocaleString('tr-TR')} satır
                  </option>
                ))}
              </select>
            </div>
          </div>

          {/* Sort By Columns */}
          <div>
            <div className="flex items-center justify-between mb-1.5">
              <span className="text-[11px] font-medium text-[#9499A6]">
                Fiziksel Sıralama (Zone-Map Min/Max İçin)
              </span>
              {sortBy.length > 0 && (
                <button
                  type="button"
                  onClick={() => setSortBy([])}
                  className="text-[11px] text-[#636875] hover:text-[#ECEEF2] cursor-pointer"
                >
                  Sıfırla
                </button>
              )}
            </div>
            <div className="flex flex-wrap gap-1.5">
              {SORT_CANDIDATES.map((col) => {
                const idx = sortBy.indexOf(col);
                const selected = idx !== -1;
                return (
                  <button
                    key={col}
                    type="button"
                    onClick={() => toggleSortCol(col)}
                    className={`h-6 px-2 rounded border text-[11px] font-mono-code flex items-center gap-1 transition-colors cursor-pointer ${
                      selected
                        ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                        : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B]'
                    }`}
                  >
                    {selected && (
                      <span className="text-[10px] text-[#3B82F6] tabular-nums">
                        {idx + 1}.
                      </span>
                    )}
                    <span>{col}</span>
                  </button>
                );
              })}
            </div>
          </div>

          {error && (
            <div className="px-3 py-2 rounded border border-red-500/40 bg-red-500/10 text-[12px] text-red-300">
              {error}
            </div>
          )}

          {/* Footer */}
          <div className="pt-2 border-t border-[#1E2230] flex items-center justify-end gap-2">
            <button
              type="button"
              onClick={onClose}
              disabled={submitting}
              className="h-7 px-3 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[12px] text-[#9499A6] cursor-pointer"
            >
              Vazgeç
            </button>
            <button
              type="submit"
              disabled={submitting}
              className="h-7 px-3 rounded bg-[#3B82F6] hover:bg-[#2563EB] disabled:opacity-50 text-white text-[12px] font-medium flex items-center gap-1.5 cursor-pointer"
            >
              {submitting ? (
                <>
                  <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.5} />
                  <span>Üretiliyor...</span>
                </>
              ) : (
                <>
                  <Plus className="w-3.5 h-3.5" strokeWidth={1.5} />
                  <span>Oluştur</span>
                </>
              )}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
