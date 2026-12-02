import { useState } from 'react';
import { Check, Copy, Loader2, Terminal, X } from 'lucide-react';

export interface ExplainDrawerProps {
  isOpen: boolean;
  onClose: () => void;
  explainPlan: string | null | undefined;
  elapsedMs?: number;
  isFetching: boolean;
}

export function ExplainDrawer({
  isOpen,
  onClose,
  explainPlan,
  elapsedMs,
  isFetching,
}: ExplainDrawerProps) {
  const [copied, setCopied] = useState(false);

  if (!isOpen) return null;

  const handleCopy = async () => {
    if (!explainPlan) return;
    try {
      await navigator.clipboard.writeText(explainPlan);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      // Clipboard API unavailable
    }
  };

  return (
    <section
      aria-label="DuckDB EXPLAIN Yürütme Planı"
      className="h-64 shrink-0 bg-[#0F1117] border-t border-[#1E2230] flex flex-col"
    >
      <div className="h-9 px-3 border-b border-[#1E2230] flex items-center justify-between shrink-0">
        <div className="flex items-center gap-2">
          <Terminal className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
          <span className="text-[12px] font-semibold text-[#ECEEF2]">
            DuckDB Fiziksel Yürütme Planı (EXPLAIN)
          </span>
          {elapsedMs !== undefined && (
            <span className="text-[11px] text-[#9499A6] font-mono-code tabular-nums">
              • {elapsedMs} ms
            </span>
          )}
          {isFetching && (
            <Loader2 className="w-3 h-3 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
          )}
        </div>

        <div className="flex items-center gap-1.5">
          <button
            type="button"
            onClick={handleCopy}
            disabled={!explainPlan}
            className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] disabled:opacity-40 text-[11px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
          >
            {copied ? (
              <>
                <Check className="w-3 h-3 text-emerald-400" strokeWidth={1.5} />
                <span>Kopyalandı</span>
              </>
            ) : (
              <>
                <Copy className="w-3 h-3" strokeWidth={1.5} />
                <span>Planı Kopyala</span>
              </>
            )}
          </button>

          <button
            type="button"
            onClick={onClose}
            aria-label="EXPLAIN panelini kapat"
            className="p-1 rounded text-[#636875] hover:text-[#ECEEF2] hover:bg-[#1C202B] cursor-pointer"
          >
            <X className="w-3.5 h-3.5" strokeWidth={1.5} />
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-auto p-3 bg-[#0A0B0E]">
        {explainPlan ? (
          <pre className="text-[11px] leading-relaxed font-mono-code text-[#ECEEF2] whitespace-pre">
            {explainPlan}
          </pre>
        ) : (
          <div className="h-full flex items-center justify-center text-[12px] text-[#636875]">
            {isFetching
              ? 'EXPLAIN yürütme planı hesaplanıyor...'
              : 'Henüz yürütme planı yok.'}
          </div>
        )}
      </div>
    </section>
  );
}
