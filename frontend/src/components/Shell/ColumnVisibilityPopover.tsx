import { useEffect, useRef, useState } from 'react';
import { Check, Columns3 } from 'lucide-react';
import type { ColumnInfo } from '../../api/types.ts';

export interface ColumnVisibilityPopoverProps {
  columns: ColumnInfo[];
  visibleColumns: string[];
  onToggleColumn: (column: string) => void;
  onShowAll: () => void;
  disabled?: boolean;
}

export function ColumnVisibilityPopover({
  columns,
  visibleColumns,
  onToggleColumn,
  onShowAll,
  disabled = false,
}: ColumnVisibilityPopoverProps) {
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!open) return;

    const handlePointerDown = (e: MouseEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
      }
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setOpen(false);
      }
    };

    document.addEventListener('mousedown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('mousedown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [open]);

  const totalCount = columns.length;
  const visibleSet = new Set(visibleColumns);
  const activeCount = columns.filter((c) => visibleSet.has(c.name)).length;
  const allVisible = totalCount > 0 && activeCount === totalCount;

  return (
    <div ref={containerRef} className="relative">
      <button
        type="button"
        disabled={disabled || totalCount === 0}
        onClick={() => setOpen((prev) => !prev)}
        aria-expanded={open}
        title="Sütun projeksiyonu (Projection Pushdown)"
        className={`h-7 px-2.5 rounded border text-[12px] flex items-center gap-1.5 transition-colors cursor-pointer disabled:opacity-40 disabled:pointer-events-none ${
          open || !allVisible
            ? 'bg-[#192338] border-[#3B82F6]/60 text-[#ECEEF2]'
            : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
        }`}
      >
        <Columns3 className="w-3.5 h-3.5" strokeWidth={1.5} />
        <span>Sütunlar</span>
        <span className="text-[11px] text-[#9499A6] tabular-nums">
          {activeCount}/{totalCount}
        </span>
      </button>

      {open && (
        <div className="absolute right-0 mt-1.5 w-72 bg-[#0F1117] border border-[#2A2F40] rounded-md shadow-2xl z-40 overflow-hidden">
          <div className="h-8 px-3 border-b border-[#1E2230] flex items-center justify-between">
            <span className="text-[11px] font-medium text-[#9499A6]">
              Projection Pushdown
            </span>
            <button
              type="button"
              onClick={onShowAll}
              disabled={allVisible}
              className="text-[11px] text-[#3B82F6] hover:underline disabled:opacity-40 disabled:no-underline cursor-pointer"
            >
              Tümünü Göster
            </button>
          </div>

          <div className="max-h-72 overflow-y-auto divide-y divide-[#1E2230]/50">
            {columns.map((col) => {
              const checked = visibleSet.has(col.name);
              const isLastVisible = checked && activeCount <= 1;

              return (
                <button
                  key={col.name}
                  type="button"
                  disabled={isLastVisible}
                  onClick={() => onToggleColumn(col.name)}
                  className="w-full px-3 py-1.5 flex items-center justify-between gap-2 text-left hover:bg-[#1C202B] disabled:opacity-60 cursor-pointer transition-colors"
                >
                  <div className="flex items-center gap-2 min-w-0">
                    <span
                      className={`w-3.5 h-3.5 rounded border flex items-center justify-center shrink-0 ${
                        checked
                          ? 'bg-[#3B82F6] border-[#3B82F6] text-white'
                          : 'bg-[#161922] border-[#2A2F40]'
                      }`}
                    >
                      {checked && <Check className="w-2.5 h-2.5" strokeWidth={2.5} />}
                    </span>
                    <span className="text-[12px] text-[#ECEEF2] font-mono-code truncate">
                      {col.name}
                    </span>
                  </div>
                  <span className="text-[10px] text-[#636875] font-mono-code shrink-0">
                    {col.duckDbType}
                  </span>
                </button>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
