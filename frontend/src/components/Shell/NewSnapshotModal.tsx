import { useRef, useState } from 'react';
import { FileSpreadsheet, Loader2, Plus, Upload, X } from 'lucide-react';
import type { CreateSnapshotRequest, CreateSnapshotResponse } from '../../api/types.ts';

export interface NewSnapshotModalProps {
  isOpen: boolean;
  onClose: () => void;
  onCreate: (request: CreateSnapshotRequest) => Promise<CreateSnapshotResponse>;
  onUploadFile?: (
    file: File,
    options?: { name?: string; sheetName?: string }
  ) => Promise<CreateSnapshotResponse>;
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
  onUploadFile,
}: NewSnapshotModalProps) {
  const [mode, setMode] = useState<'synthetic' | 'upload'>('synthetic');
  const [name, setName] = useState<string>('');
  const [rowCount, setRowCount] = useState<number>(250_000);
  const [sortBy, setSortBy] = useState<string[]>(['created_at', 'tenant_id']);
  const [rowGroupSize, setRowGroupSize] = useState<number>(250_000);
  const [compression, setCompression] = useState<'ZSTD' | 'SNAPPY' | 'LZ4'>('ZSTD');

  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [sheetName, setSheetName] = useState<string>('');
  const [isDragging, setIsDragging] = useState<boolean>(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);

  const [submitting, setSubmitting] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  if (!isOpen) return null;

  const toggleSortCol = (col: string) => {
    setSortBy((prev) =>
      prev.includes(col) ? prev.filter((c) => c !== col) : [...prev, col]
    );
  };

  const isXlsxFile =
    selectedFile !== null && selectedFile.name.toLowerCase().endsWith('.xlsx');

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      const trimmedName = name.trim();
      if (mode === 'upload') {
        if (!selectedFile) {
          setError('Lütfen bir .parquet, .xlsx veya .csv dosyası seçin.');
          setSubmitting(false);
          return;
        }
        if (!onUploadFile) {
          setError('Dosya yükleme işleyicisi tanımlı değil.');
          setSubmitting(false);
          return;
        }
        await onUploadFile(selectedFile, {
          name: trimmedName.length > 0 ? trimmedName : undefined,
          sheetName: isXlsxFile && sheetName.trim().length > 0 ? sheetName.trim() : undefined,
        });
        setSelectedFile(null);
        setSheetName('');
      } else {
        await onCreate({
          name: trimmedName.length > 0 ? trimmedName : undefined,
          rowCount,
          sortBy: sortBy.length > 0 ? sortBy : undefined,
          rowGroupSize,
          compression,
        });
      }
      setName('');
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Snapshot oluşturulamadı');
    } finally {
      setSubmitting(false);
    }
  };

  const handleFilePick = (file: File | undefined) => {
    if (!file) return;
    setError(null);
    setSelectedFile(file);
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
            Yeni Parquet Snapshot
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

        {/* Mode Underline Tabs */}
        {onUploadFile && (
          <div className="h-9 px-4 border-b border-[#1E2230] flex items-center gap-4 bg-[#0A0B0E]/40">
            <button
              type="button"
              disabled={submitting}
              onClick={() => {
                setError(null);
                setMode('synthetic');
              }}
              className={`relative h-full text-[12px] font-medium whitespace-nowrap flex items-center gap-1.5 cursor-pointer ${
                mode === 'synthetic' ? 'text-[#ECEEF2]' : 'text-[#9499A6] hover:text-[#ECEEF2]'
              }`}
            >
              <Plus className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
              <span>Sentetik Veri Üret</span>
              {mode === 'synthetic' && (
                <span className="absolute bottom-0 left-0 right-0 h-[2px] bg-[#3B82F6]" />
              )}
            </button>
            <button
              type="button"
              disabled={submitting}
              onClick={() => {
                setError(null);
                setMode('upload');
              }}
              className={`relative h-full text-[12px] font-medium whitespace-nowrap flex items-center gap-1.5 cursor-pointer ${
                mode === 'upload' ? 'text-[#ECEEF2]' : 'text-[#9499A6] hover:text-[#ECEEF2]'
              }`}
            >
              <Upload className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
              <span>Dosya Yükle (.parquet / .xlsx / .csv)</span>
              {mode === 'upload' && (
                <span className="absolute bottom-0 left-0 right-0 h-[2px] bg-[#3B82F6]" />
              )}
            </button>
          </div>
        )}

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
              placeholder={
                mode === 'upload' && selectedFile
                  ? selectedFile.name.replace(/\.(parquet|xlsx|csv)$/i, '')
                  : `orders-${Math.round(rowCount / 1000)}k`
              }
              className="w-full h-8 px-2.5 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6] font-mono-code"
            />
          </div>

          {mode === 'synthetic' ? (
            <>
              {/* Row count presets */}
              <div>
                <div className="flex items-center justify-between mb-1.5">
                  <span className="text-[11px] font-medium text-[#9499A6]">
                    Sentetik Satır Sayısı
                  </span>
                  {rowCount >= 1_000_000 && (
                    <span className="text-[10px] text-[#3B82F6] font-mono-code">
                      Asenkron arka plan işi (202)
                    </span>
                  )}
                </div>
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
            </>
          ) : (
            <div className="space-y-3">
              <input
                ref={fileInputRef}
                type="file"
                accept=".parquet,.xlsx,.csv"
                className="hidden"
                onChange={(e) => handleFilePick(e.target.files?.[0])}
              />
              <div
                onClick={() => fileInputRef.current?.click()}
                onDragOver={(e) => {
                  e.preventDefault();
                  setIsDragging(true);
                }}
                onDragLeave={() => setIsDragging(false)}
                onDrop={(e) => {
                  e.preventDefault();
                  setIsDragging(false);
                  handleFilePick(e.dataTransfer.files?.[0]);
                }}
                className={`border border-dashed rounded-md p-5 text-center cursor-pointer transition-colors ${
                  isDragging
                    ? 'border-[#3B82F6] bg-[#192338]/60'
                    : 'border-[#2A2F40] bg-[#161922]/60 hover:border-[#3B82F6]/60'
                }`}
              >
                <FileSpreadsheet
                  className="w-6 h-6 text-[#3B82F6] mx-auto mb-2"
                  strokeWidth={1.5}
                />
                {selectedFile ? (
                  <div className="space-y-0.5">
                    <div className="text-[12px] font-mono-code text-[#ECEEF2]">
                      {selectedFile.name}
                    </div>
                    <div className="text-[11px] text-[#9499A6] tabular-nums">
                      {(selectedFile.size / 1024).toFixed(1)} KB • Değiştirmek için tıklayın
                    </div>
                  </div>
                ) : (
                  <div className="space-y-1">
                    <div className="text-[12px] text-[#ECEEF2]">
                      Dosyayı buraya sürükleyin veya seçmek için tıklayın
                    </div>
                    <div className="text-[11px] text-[#636875]">
                      Desteklenenler: .parquet, .xlsx (çevrimdışı ZSTD dönüşümü), .csv (en fazla 100 MB)
                    </div>
                  </div>
                )}
              </div>

              {isXlsxFile && (
                <div>
                  <label
                    htmlFor="upload-sheet-name"
                    className="block text-[11px] font-medium text-[#9499A6] mb-1"
                  >
                    Excel Sayfa Adı (İsteğe Bağlı, varsayılan ilk sayfa)
                  </label>
                  <input
                    id="upload-sheet-name"
                    type="text"
                    value={sheetName}
                    onChange={(e) => setSheetName(e.target.value)}
                    placeholder="Siparişler"
                    className="w-full h-8 px-2.5 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6]"
                  />
                </div>
              )}
            </div>
          )}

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
              disabled={submitting || (mode === 'upload' && !selectedFile)}
              className="h-7 px-3 rounded bg-[#3B82F6] hover:bg-[#2563EB] disabled:opacity-50 text-white text-[12px] font-medium flex items-center gap-1.5 cursor-pointer"
            >
              {submitting ? (
                <>
                  <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.5} />
                  <span>{mode === 'upload' ? 'Yükleniyor...' : 'Üretiliyor...'}</span>
                </>
              ) : (
                <>
                  {mode === 'upload' ? (
                    <Upload className="w-3.5 h-3.5" strokeWidth={1.5} />
                  ) : (
                    <Plus className="w-3.5 h-3.5" strokeWidth={1.5} />
                  )}
                  <span>{mode === 'upload' ? 'Yükle ve Aç' : 'Oluştur'}</span>
                </>
              )}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
