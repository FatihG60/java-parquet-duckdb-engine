import type { ReactNode } from 'react';
import {
  Activity,
  BarChart3,
  Database,
  Download,
  Layers,
  Search,
  Table2,
  X,
} from 'lucide-react';
import type { ActiveWorkspaceTab, HealthResponse, SnapshotSummary } from '../../api/types.ts';

export interface TopCommandBarProps {
  activeTab: ActiveWorkspaceTab;
  onTabChange: (tab: ActiveWorkspaceTab) => void;
  searchTerm: string;
  onSearchChange: (term: string) => void;
  onOpenExport: () => void;
  isInspectorOpen: boolean;
  onToggleInspector: () => void;
  telemetryCount: number;
  health: HealthResponse | undefined;
  healthError: boolean;
  activeSnapshot: SnapshotSummary | null;
  columnVisibilitySlot?: ReactNode;
}

const TABS: Array<{
  id: ActiveWorkspaceTab;
  label: string;
  icon: typeof Table2;
}> = [
  { id: 'grid', label: 'Veri Tablosu', icon: Table2 },
  { id: 'group', label: 'Gruplama ve Özet', icon: BarChart3 },
  { id: 'metadata', label: 'Parquet İç Yapısı', icon: Layers },
];

export function TopCommandBar({
  activeTab,
  onTabChange,
  searchTerm,
  onSearchChange,
  onOpenExport,
  isInspectorOpen,
  onToggleInspector,
  telemetryCount,
  health,
  healthError,
  activeSnapshot,
  columnVisibilitySlot,
}: TopCommandBarProps) {
  const isHealthy = health?.status === 'OK' && !healthError;

  return (
    <header className="h-11 shrink-0 bg-[#0F1117] border-b border-[#1E2230] px-3 flex items-center justify-between gap-4 select-none">
      {/* Left: Brand & Health */}
      <div className="flex items-center gap-3 min-w-0">
        <div className="flex items-center gap-2 text-[#ECEEF2] font-medium text-[13px] tracking-tight shrink-0">
          <Database className="w-4 h-4 text-[#3B82F6]" strokeWidth={1.5} />
          <span>Parquet DuckDB</span>
        </div>

        <span className="h-4 w-px bg-[#1E2230]" aria-hidden="true" />

        <div
          className="flex items-center gap-1.5 text-[11px] text-[#9499A6] shrink-0"
          title={
            health
              ? `DuckDB ${health.duckDbVersion} • Java ${health.javaVersion} • ${health.availableProcessors} çekirdek`
              : 'Sunucu bağlantısı kontrol ediliyor'
          }
        >
          <span
            className={`w-1.5 h-1.5 rounded-full ${
              healthError
                ? 'bg-red-500'
                : isHealthy
                  ? 'bg-emerald-500'
                  : 'bg-[#636875]'
            }`}
          />
          <span className="tabular-nums">
            {healthError ? 'Çevrimdışı' : isHealthy ? `DuckDB ${health.duckDbVersion}` : 'Bağlanıyor'}
          </span>
        </div>

        {activeSnapshot && (
          <>
            <span className="h-4 w-px bg-[#1E2230]" aria-hidden="true" />
            <span className="text-[12px] text-[#9499A6] truncate max-w-[180px] font-mono-code">
              {activeSnapshot.name}
            </span>
          </>
        )}
      </div>

      {/* Center: Flat Underline Tab Strip */}
      <nav className="flex items-center h-full gap-1 shrink-0" aria-label="Çalışma Alanı Sekmeleri">
        {TABS.map((tab) => {
          const Icon = tab.icon;
          const active = activeTab === tab.id;
          return (
            <button
              key={tab.id}
              type="button"
              onClick={() => onTabChange(tab.id)}
              className={`relative h-full px-3 flex items-center gap-1.5 text-[12px] font-medium whitespace-nowrap shrink-0 transition-colors cursor-pointer ${
                active
                  ? 'text-[#ECEEF2]'
                  : 'text-[#9499A6] hover:text-[#ECEEF2] hover:bg-[#1C202B]/50'
              }`}
            >
              <Icon
                className={`w-3.5 h-3.5 shrink-0 ${active ? 'text-[#3B82F6]' : 'text-[#636875]'}`}
                strokeWidth={1.5}
              />
              <span>{tab.label}</span>
              {active && (
                <span className="absolute bottom-0 left-2 right-2 h-[2px] bg-[#3B82F6]" />
              )}
            </button>
          );
        })}
      </nav>

      {/* Right: Global Search, Column Visibility, Inspector, Export CTA */}
      <div className="flex items-center gap-2 shrink-0">
        <div className="relative flex items-center">
          <Search
            className="w-3.5 h-3.5 text-[#636875] absolute left-2.5 pointer-events-none"
            strokeWidth={1.5}
          />
          <input
            type="text"
            value={searchTerm}
            onChange={(e) => onSearchChange(e.target.value)}
            placeholder="Tüm sütunlarda ara..."
            disabled={!activeSnapshot}
            aria-label="Global arama"
            className="h-7 w-40 xl:w-56 pl-8 pr-7 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6] disabled:opacity-50"
          />
          {searchTerm.length > 0 && (
            <button
              type="button"
              onClick={() => onSearchChange('')}
              title="Aramayı temizle"
              aria-label="Aramayı temizle"
              className="absolute right-1.5 p-0.5 text-[#636875] hover:text-[#ECEEF2] cursor-pointer"
            >
              <X className="w-3.5 h-3.5" strokeWidth={1.5} />
            </button>
          )}
        </div>

        {columnVisibilitySlot}

        <button
          type="button"
          onClick={onToggleInspector}
          aria-pressed={isInspectorOpen}
          className={`h-7 px-2.5 rounded border text-[12px] whitespace-nowrap shrink-0 flex items-center gap-1.5 transition-colors cursor-pointer ${
            isInspectorOpen
              ? 'bg-[#192338] border-[#3B82F6]/60 text-[#ECEEF2]'
              : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
          }`}
        >
          <Activity className="w-3.5 h-3.5" strokeWidth={1.5} />
          <span>API İzleyici</span>
          {telemetryCount > 0 && (
            <span className="text-[11px] text-[#9499A6] tabular-nums">
              ({telemetryCount})
            </span>
          )}
        </button>

        <button
          type="button"
          onClick={onOpenExport}
          disabled={!activeSnapshot}
          className="h-7 px-3 rounded bg-[#3B82F6] hover:bg-[#2563EB] disabled:opacity-40 disabled:pointer-events-none text-white text-[12px] font-medium flex items-center gap-1.5 transition-colors cursor-pointer"
        >
          <Download className="w-3.5 h-3.5" strokeWidth={1.5} />
          <span>Dışa Aktar</span>
        </button>
      </div>
    </header>
  );
}
