import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { AlertCircle, Layers, Loader2, RefreshCw } from 'lucide-react';
import { apiClient } from '../../api/client.ts';
import type { SnapshotMetadataResponse } from '../../api/types.ts';

export interface ParquetInternalsViewProps {
  snapshotId: string | null;
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const kb = bytes / 1024;
  if (kb < 1024) return `${kb.toFixed(1)} KB`;
  const mb = kb / 1024;
  if (mb < 1024) return `${mb.toFixed(2)} MB`;
  return `${(mb / 1024).toFixed(2)} GB`;
}

export function ParquetInternalsView({ snapshotId }: ParquetInternalsViewProps) {
  const [selectedRowGroup, setSelectedRowGroup] = useState<string>('ALL');
  const [selectedColumn, setSelectedColumn] = useState<string>('ALL');

  const metaQuery = useQuery<SnapshotMetadataResponse, Error>({
    queryKey: ['snapshot-metadata', snapshotId],
    queryFn: ({ signal }) => apiClient.getMetadata(snapshotId!, signal),
    enabled: Boolean(snapshotId),
    staleTime: 30_000,
  });

  const data = metaQuery.data;

  const rowGroupIds = useMemo(() => {
    if (!data) return [];
    const set = new Set<number>();
    for (const rg of data.rowGroups) {
      set.add(rg.rowGroupId);
    }
    return Array.from(set).sort((a, b) => a - b);
  }, [data]);

  const zoneMapColumns = useMemo(() => {
    if (!data) return [];
    const set = new Set<string>();
    for (const rg of data.rowGroups) {
      set.add(rg.pathInSchema);
    }
    return Array.from(set);
  }, [data]);

  const filteredRowGroups = useMemo(() => {
    if (!data) return [];
    return data.rowGroups.filter((rg) => {
      if (selectedRowGroup !== 'ALL' && rg.rowGroupId !== Number(selectedRowGroup)) {
        return false;
      }
      if (selectedColumn !== 'ALL' && rg.pathInSchema !== selectedColumn) {
        return false;
      }
      return true;
    });
  }, [data, selectedRowGroup, selectedColumn]);

  if (!snapshotId) {
    return (
      <div className="flex-1 flex items-center justify-center text-[13px] text-[#636875]">
        Parquet iç yapısını incelemek için sol panelden bir snapshot seçin.
      </div>
    );
  }

  if (metaQuery.isLoading) {
    return (
      <div className="flex-1 flex items-center justify-center gap-2 text-[12px] text-[#9499A6]">
        <Loader2 className="w-4 h-4 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
        <span>Parquet metadata ve Zone-Map istatistikleri okunuyor...</span>
      </div>
    );
  }

  if (metaQuery.error || !data) {
    return (
      <div className="flex-1 flex items-center justify-center p-6">
        <div className="max-w-md w-full bg-[#0F1117] border border-red-500/40 rounded p-4 space-y-3">
          <div className="flex items-center gap-2 text-red-400 text-[13px] font-medium">
            <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.5} />
            <span>Metadata okunamadı</span>
          </div>
          <p className="text-[12px] text-[#9499A6] font-mono-code">
            {metaQuery.error?.message ?? 'Bilinmeyen hata'}
          </p>
          <button
            type="button"
            onClick={() => void metaQuery.refetch()}
            className="h-7 px-3 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[12px] text-[#ECEEF2] inline-flex items-center gap-1.5 cursor-pointer"
          >
            <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.5} />
            <span>Tekrar Dene</span>
          </button>
        </div>
      </div>
    );
  }

  const { overview, schema } = data;
  const leafSchema = schema.filter((col) => col.physicalType !== null || col.numChildren === 0);

  return (
    <div className="flex-1 min-h-0 overflow-y-auto bg-[#0A0B0E] divide-y divide-[#1E2230]">
      {/* Overview KPI Strip */}
      <section className="bg-[#0F1117] p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Layers className="w-4 h-4 text-[#3B82F6]" strokeWidth={1.5} />
            <h2 className="text-[13px] font-semibold text-[#ECEEF2]">
              Parquet Dosya Özeti (Footer Metadata)
            </h2>
          </div>
          <div className="flex items-center gap-3 text-[11px] text-[#9499A6] font-mono-code">
            <span>Format v{overview.formatVersion}</span>
            {overview.createdBy && (
              <>
                <span className="text-[#636875]">•</span>
                <span className="truncate max-w-xs" title={overview.createdBy}>
                  {overview.createdBy}
                </span>
              </>
            )}
          </div>
        </div>

        <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 border border-[#1E2230] divide-y sm:divide-y-0 sm:divide-x divide-[#1E2230] bg-[#0A0B0E]">
          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Toplam Satır</div>
            <div className="mt-1 text-[16px] font-semibold text-[#ECEEF2] tabular-nums font-mono-code">
              {overview.numRows.toLocaleString('tr-TR')}
            </div>
          </div>

          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Dosya Boyutu</div>
            <div className="mt-1 text-[16px] font-semibold text-[#ECEEF2] tabular-nums font-mono-code">
              {formatBytes(overview.fileSizeBytes)}
            </div>
          </div>

          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Sıkıştırma Oranı</div>
            <div className="mt-1 text-[16px] font-semibold text-[#3B82F6] tabular-nums font-mono-code">
              {overview.compressionRatio.toFixed(2)}x
            </div>
          </div>

          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Sıkıştırılmış / Açık</div>
            <div className="mt-1 text-[13px] font-medium text-[#ECEEF2] tabular-nums font-mono-code">
              {formatBytes(overview.totalCompressedBytes)} /{' '}
              <span className="text-[#9499A6]">
                {formatBytes(overview.totalUncompressedBytes)}
              </span>
            </div>
          </div>

          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Row-Group Sayısı</div>
            <div className="mt-1 text-[16px] font-semibold text-[#ECEEF2] tabular-nums font-mono-code">
              {overview.numRowGroups}
            </div>
          </div>

          <div className="p-3">
            <div className="text-[11px] text-[#636875]">Sütun Sayısı</div>
            <div className="mt-1 text-[16px] font-semibold text-[#ECEEF2] tabular-nums font-mono-code">
              {overview.numColumns}
            </div>
          </div>
        </div>

        <div className="text-[11px] text-[#636875] font-mono-code truncate" title={overview.filePath}>
          Yol: <span className="text-[#9499A6]">{overview.filePath}</span>
        </div>
      </section>

      {/* parquet_schema Table */}
      <section className="p-4 space-y-2.5">
        <div className="flex items-center justify-between">
          <h3 className="text-[12px] font-semibold text-[#ECEEF2]">
            Parquet Şeması (parquet_schema)
          </h3>
          <span className="text-[11px] text-[#636875] tabular-nums">
            {leafSchema.length} yaprak sütun
          </span>
        </div>

        <div className="border border-[#1E2230] overflow-x-auto bg-[#0F1117]">
          <table className="w-full border-collapse">
            <thead className="bg-[#0F1117] border-b border-[#1E2230]">
              <tr>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  ID
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Sütun Adı
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  DuckDB Tipi
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Fiziksel Tip
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Mantıksal / Dönüştürülmüş Tip
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Tekrar (Repetition)
                </th>
                <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6]">
                  Precision / Scale
                </th>
              </tr>
            </thead>
            <tbody className="bg-[#0A0B0E]">
              {leafSchema.map((col, idx) => (
                <tr key={`${col.name}-${idx}`} className="h-8 border-b border-[#161821] last:border-b-0">
                  <td className="px-3 text-[11px] font-mono-code tabular-nums text-[#636875]">
                    {col.columnId ?? idx}
                  </td>
                  <td className="px-3 text-[12px] font-mono-code text-[#ECEEF2]">
                    {col.name}
                  </td>
                  <td className="px-3 text-[11px] font-mono-code text-[#9499A6]">
                    {col.duckDbType ?? '—'}
                  </td>
                  <td className="px-3 text-[11px] font-mono-code text-[#9499A6]">
                    {col.physicalType ?? '—'}
                  </td>
                  <td className="px-3 text-[11px] font-mono-code text-[#636875]">
                    {col.logicalType || col.convertedType || '—'}
                  </td>
                  <td className="px-3 text-[11px] font-mono-code text-[#9499A6]">
                    {col.repetitionType ?? '—'}
                  </td>
                  <td className="px-3 text-right text-[11px] font-mono-code tabular-nums text-[#9499A6]">
                    {col.precision !== null
                      ? `${col.precision}${col.scale !== null ? `, ${col.scale}` : ''}`
                      : '—'}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {/* Row-Group Zone-Map Min/Max Table */}
      <section className="p-4 space-y-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 className="text-[12px] font-semibold text-[#ECEEF2]">
              Row-Group Zone-Map Min/Max İstatistikleri (parquet_metadata)
            </h3>
            <p className="text-[11px] text-[#636875]">
              Sorgu motoru, filtre koşullarını her Row-Group için Min/Max sınırlarıyla karşılaştırarak blok atlama (Row-Group Pruning) uygular.
            </p>
          </div>

          <div className="flex items-center gap-2">
            <select
              value={selectedRowGroup}
              onChange={(e) => setSelectedRowGroup(e.target.value)}
              aria-label="Row-Group filtresi"
              className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
            >
              <option value="ALL">Tüm Row-Grouplar ({rowGroupIds.length})</option>
              {rowGroupIds.map((id) => (
                <option key={id} value={String(id)}>
                  Row-Group #{id}
                </option>
              ))}
            </select>

            <select
              value={selectedColumn}
              onChange={(e) => setSelectedColumn(e.target.value)}
              aria-label="Sütun filtresi"
              className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
            >
              <option value="ALL">Tüm Sütunlar ({zoneMapColumns.length})</option>
              {zoneMapColumns.map((col) => (
                <option key={col} value={col}>
                  {col}
                </option>
              ))}
            </select>
          </div>
        </div>

        <div className="border border-[#1E2230] overflow-x-auto bg-[#0F1117]">
          <table className="w-full border-collapse">
            <thead className="bg-[#0F1117] border-b border-[#1E2230]">
              <tr>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  RG
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Sütun
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Codec
                </th>
                <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6]">
                  Satır / Değer
                </th>
                <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6]">
                  Sıkıştırılmış / Açık
                </th>
                <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6]">
                  Oran
                </th>
                <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6]">
                  Null
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Zone-Map Min
                </th>
                <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6]">
                  Zone-Map Max
                </th>
              </tr>
            </thead>
            <tbody className="bg-[#0A0B0E]">
              {filteredRowGroups.map((rg, idx) => {
                const ratio =
                  rg.totalCompressedSize > 0
                    ? rg.totalUncompressedSize / rg.totalCompressedSize
                    : 1;
                return (
                  <tr
                    key={`${rg.rowGroupId}-${rg.pathInSchema}-${idx}`}
                    className="h-8 border-b border-[#161821] last:border-b-0 hover:bg-[#1C202B]/50"
                  >
                    <td className="px-3 text-[11px] font-mono-code tabular-nums text-[#ECEEF2]">
                      #{rg.rowGroupId}
                    </td>
                    <td className="px-3 text-[12px] font-mono-code text-[#ECEEF2]">
                      {rg.pathInSchema}
                    </td>
                    <td className="px-3 text-[11px] font-mono-code text-[#9499A6]">
                      {rg.compression ?? '—'}
                    </td>
                    <td className="px-3 text-right text-[11px] font-mono-code tabular-nums text-[#9499A6]">
                      {rg.rowGroupNumRows.toLocaleString('tr-TR')}
                    </td>
                    <td className="px-3 text-right text-[11px] font-mono-code tabular-nums text-[#9499A6]">
                      {formatBytes(rg.totalCompressedSize)} /{' '}
                      <span className="text-[#636875]">
                        {formatBytes(rg.totalUncompressedSize)}
                      </span>
                    </td>
                    <td className="px-3 text-right text-[11px] font-mono-code tabular-nums text-[#ECEEF2]">
                      {ratio.toFixed(2)}x
                    </td>
                    <td className="px-3 text-right text-[11px] font-mono-code tabular-nums text-[#9499A6]">
                      {rg.nullCount !== null ? rg.nullCount.toLocaleString('tr-TR') : '—'}
                    </td>
                    <td
                      className="px-3 text-[11px] font-mono-code text-[#ECEEF2] max-w-[190px] truncate"
                      title={rg.minValue ?? undefined}
                    >
                      {rg.minValue !== null ? (
                        rg.minValue
                      ) : (
                        <span className="text-[#636875] italic">NULL</span>
                      )}
                    </td>
                    <td
                      className="px-3 text-[11px] font-mono-code text-[#ECEEF2] max-w-[190px] truncate"
                      title={rg.maxValue ?? undefined}
                    >
                      {rg.maxValue !== null ? (
                        rg.maxValue
                      ) : (
                        <span className="text-[#636875] italic">NULL</span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
