import { useEffect, useState } from 'react';
import { Activity, Check, Copy, Trash2, X } from 'lucide-react';
import { useTelemetry, type TelemetryEntry } from '../../api/telemetry.ts';

export interface ApiInspectorDrawerProps {
  isOpen: boolean;
  onClose: () => void;
}

function getStatusBadgeClass(entry: TelemetryEntry): string {
  if (entry.aborted) {
    return 'border-amber-500/40 bg-amber-500/10 text-amber-300';
  }
  if (entry.status !== null && entry.status >= 200 && entry.status < 300) {
    return 'border-emerald-500/40 bg-emerald-500/10 text-emerald-300';
  }
  return 'border-red-500/40 bg-red-500/10 text-red-300';
}

export function ApiInspectorDrawer({ isOpen, onClose }: ApiInspectorDrawerProps) {
  const { entries, clear } = useTelemetry();
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [copiedKey, setCopiedKey] = useState<'req' | 'res' | null>(null);

  useEffect(() => {
    if (entries.length === 0) {
      setSelectedId(null);
      return;
    }
    if (!selectedId || !entries.some((e) => e.id === selectedId)) {
      setSelectedId(entries[0].id);
    }
  }, [entries, selectedId]);

  if (!isOpen) return null;

  const selectedEntry = entries.find((e) => e.id === selectedId) ?? entries[0] ?? null;

  const handleCopyJson = async (kind: 'req' | 'res', payload: unknown) => {
    try {
      await navigator.clipboard.writeText(JSON.stringify(payload, null, 2));
      setCopiedKey(kind);
      window.setTimeout(() => setCopiedKey(null), 1500);
    } catch {
      // Clipboard unavailable
    }
  };

  return (
    <aside
      aria-label="Canlı API İzleyici"
      className="w-[420px] shrink-0 bg-[#0F1117] border-l border-[#1E2230] flex flex-col h-full"
    >
      {/* Header */}
      <div className="h-9 px-3 border-b border-[#1E2230] flex items-center justify-between shrink-0">
        <div className="flex items-center gap-2">
          <Activity className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
          <span className="text-[12px] font-semibold text-[#ECEEF2]">
            API Telemetri İzleyici
          </span>
          <span className="text-[11px] text-[#636875] tabular-nums">
            ({entries.length})
          </span>
        </div>

        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={clear}
            disabled={entries.length === 0}
            title="Geçmişi temizle"
            className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] disabled:opacity-40 text-[11px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
          >
            <Trash2 className="w-3 h-3" strokeWidth={1.5} />
            <span>Temizle</span>
          </button>

          <button
            type="button"
            onClick={onClose}
            aria-label="API İzleyiciyi kapat"
            className="p-1 rounded text-[#636875] hover:text-[#ECEEF2] hover:bg-[#1C202B] cursor-pointer"
          >
            <X className="w-3.5 h-3.5" strokeWidth={1.5} />
          </button>
        </div>
      </div>

      {entries.length === 0 ? (
        <div className="flex-1 flex items-center justify-center p-6 text-center text-[12px] text-[#636875]">
          Henüz HTTP isteği kaydedilmedi. Sorgu, filtre veya gruplama yaptığınızda tüm JSON payloadlar burada canlı izlenir.
        </div>
      ) : (
        <div className="flex-1 min-h-0 flex flex-col">
          {/* Request feed */}
          <div className="h-56 shrink-0 overflow-y-auto divide-y divide-[#1E2230] border-b border-[#1E2230]">
            {entries.map((entry) => {
              const isSelected = selectedEntry?.id === entry.id;
              return (
                <button
                  key={entry.id}
                  type="button"
                  onClick={() => setSelectedId(entry.id)}
                  className={`w-full px-3 py-2 text-left transition-colors cursor-pointer border-l-2 ${
                    isSelected
                      ? 'bg-[#192338] border-l-[#3B82F6]'
                      : 'hover:bg-[#1C202B] border-l-transparent'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex items-center gap-1.5 min-w-0">
                      <span className="px-1.5 py-0.5 rounded bg-[#161922] border border-[#2A2F40] text-[10px] font-mono-code font-semibold text-[#ECEEF2] shrink-0">
                        {entry.method}
                      </span>
                      <span className="text-[11px] font-mono-code text-[#ECEEF2] truncate">
                        {entry.url}
                      </span>
                    </div>

                    <div className="flex items-center gap-1.5 shrink-0">
                      <span
                        className={`px-1.5 py-0.5 rounded border text-[10px] font-mono-code tabular-nums ${getStatusBadgeClass(
                          entry
                        )}`}
                      >
                        {entry.aborted ? 'İPTAL' : entry.status ?? 'HATA'}
                      </span>
                      <span className="text-[11px] font-mono-code tabular-nums text-[#9499A6]">
                        {entry.elapsedMs} ms
                      </span>
                    </div>
                  </div>

                  <div className="mt-1 flex items-center justify-between text-[10px] text-[#636875] font-mono-code">
                    <span>{new Date(entry.timestamp).toLocaleTimeString('tr-TR')}</span>
                    {entry.aborted && (
                      <span className="text-amber-400">aborted: true</span>
                    )}
                  </div>
                </button>
              );
            })}
          </div>

          {/* Selected Request Details */}
          {selectedEntry && (
            <div className="flex-1 min-h-0 overflow-y-auto p-3 space-y-3 bg-[#0A0B0E]">
              {selectedEntry.error && (
                <div className="px-2.5 py-1.5 rounded border border-amber-500/40 bg-amber-500/10 text-[11px] text-amber-200 font-mono-code">
                  {selectedEntry.error}
                </div>
              )}

              {/* Request JSON */}
              <div className="space-y-1.5">
                <div className="flex items-center justify-between">
                  <span className="text-[11px] font-medium text-[#9499A6]">
                    İstek Payload (JSON)
                  </span>
                  <button
                    type="button"
                    onClick={() => handleCopyJson('req', selectedEntry.requestBody)}
                    className="h-5 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[10px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
                  >
                    {copiedKey === 'req' ? (
                      <>
                        <Check className="w-2.5 h-2.5 text-emerald-400" strokeWidth={1.5} />
                        <span>Kopyalandı</span>
                      </>
                    ) : (
                      <>
                        <Copy className="w-2.5 h-2.5" strokeWidth={1.5} />
                        <span>JSON Kopyala</span>
                      </>
                    )}
                  </button>
                </div>

                <pre className="p-2.5 rounded border border-[#1E2230] bg-[#0F1117] text-[11px] font-mono-code text-[#ECEEF2] overflow-x-auto max-h-56">
                  {selectedEntry.requestBody !== null && selectedEntry.requestBody !== undefined
                    ? JSON.stringify(selectedEntry.requestBody, null, 2)
                    : 'null (gövde yok)'}
                </pre>
              </div>

              {/* Response JSON */}
              <div className="space-y-1.5">
                <div className="flex items-center justify-between">
                  <span className="text-[11px] font-medium text-[#9499A6]">
                    Yanıt Özeti (JSON)
                  </span>
                  <button
                    type="button"
                    onClick={() => handleCopyJson('res', selectedEntry.responseBody)}
                    className="h-5 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[10px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
                  >
                    {copiedKey === 'res' ? (
                      <>
                        <Check className="w-2.5 h-2.5 text-emerald-400" strokeWidth={1.5} />
                        <span>Kopyalandı</span>
                      </>
                    ) : (
                      <>
                        <Copy className="w-2.5 h-2.5" strokeWidth={1.5} />
                        <span>JSON Kopyala</span>
                      </>
                    )}
                  </button>
                </div>

                <pre className="p-2.5 rounded border border-[#1E2230] bg-[#0F1117] text-[11px] font-mono-code text-[#9499A6] overflow-x-auto max-h-64">
                  {selectedEntry.responseBody !== null &&
                  selectedEntry.responseBody !== undefined
                    ? JSON.stringify(selectedEntry.responseBody, null, 2)
                    : 'null'}
                </pre>
              </div>
            </div>
          )}
        </div>
      )}
    </aside>
  );
}
