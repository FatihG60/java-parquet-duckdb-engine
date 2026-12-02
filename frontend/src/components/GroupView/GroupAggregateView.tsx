import { useEffect, useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  AlertCircle,
  ArrowDown,
  ArrowUp,
  ArrowUpRight,
  BarChart3,
  Loader2,
  Plus,
  RefreshCw,
  Trash2,
} from 'lucide-react';
import { apiClient } from '../../api/client.ts';
import type {
  FilterCondition,
  FilterGroup,
  FilterOp,
  GroupSnapshotRequest,
  GroupSnapshotResponse,
  MetricAgg,
  MetricSpec,
  RowRecord,
  SearchSpec,
  SnapshotSummary,
  SortDir,
} from '../../api/types.ts';

interface HavingRuleDraft {
  id: string;
  column: string;
  op: Extract<FilterOp, 'GT' | 'GTE' | 'LT' | 'LTE' | 'EQ' | 'NEQ'>;
  value: string;
}

const HAVING_OPS: Array<{ op: HavingRuleDraft['op']; label: string }> = [
  { op: 'GTE', label: '>=' },
  { op: 'GT', label: '>' },
  { op: 'LTE', label: '<=' },
  { op: 'LT', label: '<' },
  { op: 'EQ', label: '=' },
  { op: 'NEQ', label: '!=' },
];

export interface GroupAggregateViewProps {
  snapshot: SnapshotSummary | null;
  search?: SearchSpec;
  filter: FilterGroup;
  onDrillDown: (conditions: FilterCondition[]) => void;
}

const AGG_OPTIONS: MetricAgg[] = [
  'COUNT',
  'COUNT_DISTINCT',
  'SUM',
  'AVG',
  'MIN',
  'MAX',
];

const LIMIT_OPTIONS = [25, 50, 100, 250, 500];

const ALIAS_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/;

function getEffectiveAlias(metric: MetricSpec): string {
  const trimmed = metric.alias?.trim();
  if (trimmed && ALIAS_PATTERN.test(trimmed)) {
    return trimmed;
  }
  const colPart = metric.column === '*' ? 'rows' : metric.column;
  return `${metric.agg.toLowerCase()}_${colPart}`;
}

function isNumericCol(duckDbType: string | undefined): boolean {
  const upper = (duckDbType ?? '').toUpperCase();
  return (
    upper.includes('BIGINT') ||
    upper.includes('INTEGER') ||
    upper.includes('INT') ||
    upper.includes('DECIMAL') ||
    upper.includes('NUMERIC') ||
    upper.includes('DOUBLE') ||
    upper.includes('FLOAT')
  );
}

function formatNumber(val: unknown): string {
  if (val === null || val === undefined) return 'NULL';
  if (typeof val === 'number') {
    if (Number.isInteger(val)) {
      return val.toLocaleString('tr-TR');
    }
    return val.toLocaleString('tr-TR', {
      minimumFractionDigits: 2,
      maximumFractionDigits: 4,
    });
  }
  return String(val);
}

export function GroupAggregateView({
  snapshot,
  search,
  filter,
  onDrillDown,
}: GroupAggregateViewProps) {
  const snapshotId = snapshot?.id ?? null;
  const allColumns = useMemo(() => snapshot?.columns ?? [], [snapshot]);
  const allColNames = useMemo(() => allColumns.map((c) => c.name), [allColumns]);
  const numericColNames = useMemo(
    () => allColumns.filter((c) => isNumericCol(c.duckDbType)).map((c) => c.name),
    [allColumns]
  );

  const [groupBy, setGroupBy] = useState<string[]>(['status']);
  const [metrics, setMetrics] = useState<MetricSpec[]>([
    { column: '*', agg: 'COUNT', alias: 'siparis_sayisi' },
    { column: 'amount', agg: 'SUM', alias: 'toplam_tutar' },
    { column: 'amount', agg: 'AVG', alias: 'ortalama_tutar' },
  ]);
  const [sortColumn, setSortColumn] = useState<string>('siparis_sayisi');
  const [sortDir, setSortDir] = useState<SortDir>('DESC');
  const [limit, setLimit] = useState<number>(100);
  const [havingRules, setHavingRules] = useState<HavingRuleDraft[]>([]);

  // Keep groupBy & metrics valid when snapshot columns change
  useEffect(() => {
    if (allColNames.length === 0) return;
    const validSet = new Set(allColNames);

    setGroupBy((prev) => {
      const kept = prev.filter((c) => validSet.has(c));
      if (kept.length > 0) return kept;
      return validSet.has('status') ? ['status'] : [allColNames[0]];
    });

    setMetrics((prev) =>
      prev.map((m) => {
        if (m.agg === 'COUNT' && m.column === '*') return m;
        if (validSet.has(m.column)) return m;
        return {
          ...m,
          column: numericColNames[0] ?? allColNames[0],
        };
      })
    );
  }, [allColNames, numericColNames]);

  const resolvedOutputs = useMemo(() => {
    const used = new Set<string>(groupBy);
    const metricAliases: string[] = [];
    for (const m of metrics) {
      let candidate = getEffectiveAlias(m);
      if (used.has(candidate)) {
        let idx = 2;
        while (used.has(`${candidate}_${idx}`)) {
          idx += 1;
        }
        candidate = `${candidate}_${idx}`;
      }
      used.add(candidate);
      metricAliases.push(candidate);
    }
    return {
      allOutputNames: [...groupBy, ...metricAliases],
      metricAliases,
    };
  }, [groupBy, metrics]);

  const effectiveSortColumn = useMemo(() => {
    if (resolvedOutputs.allOutputNames.includes(sortColumn)) {
      return sortColumn;
    }
    return resolvedOutputs.metricAliases[0] ?? groupBy[0] ?? '';
  }, [resolvedOutputs, sortColumn, groupBy]);

  const requestPayload = useMemo<GroupSnapshotRequest>(() => {
    const sanitizedMetrics: MetricSpec[] = metrics.map((m, idx) => ({
      column: m.agg === 'COUNT' && !m.column ? '*' : m.column,
      agg: m.agg,
      alias: resolvedOutputs.metricAliases[idx],
    }));

    const validOutSet = new Set(resolvedOutputs.allOutputNames);
    const compiledHavingConditions: FilterCondition[] = [];
    for (const rule of havingRules) {
      if (!validOutSet.has(rule.column)) continue;
      const trimmed = rule.value.trim();
      if (!trimmed) continue;
      const num = Number(trimmed);
      compiledHavingConditions.push({
        column: rule.column,
        op: rule.op,
        values: [Number.isFinite(num) ? num : trimmed],
      });
    }

    return {
      search: search && search.term.trim().length > 0 ? search : undefined,
      filter: filter.children.length > 0 ? filter : undefined,
      groupBy,
      metrics: sanitizedMetrics,
      having:
        compiledHavingConditions.length > 0
          ? { operator: 'AND', children: compiledHavingConditions }
          : undefined,
      sort: effectiveSortColumn
        ? [{ column: effectiveSortColumn, dir: sortDir, nulls: 'NULLS_LAST' }]
        : undefined,
      limit,
    };
  }, [
    search,
    filter,
    groupBy,
    metrics,
    havingRules,
    resolvedOutputs.allOutputNames,
    resolvedOutputs.metricAliases,
    effectiveSortColumn,
    sortDir,
    limit,
  ]);

  const groupQuery = useQuery<GroupSnapshotResponse, Error>({
    queryKey: ['snapshot-group', snapshotId, requestPayload],
    queryFn: ({ signal }) => apiClient.groupSnapshot(snapshotId!, requestPayload, signal),
    enabled: Boolean(snapshotId) && (groupBy.length > 0 || metrics.length > 0),
    staleTime: 10_000,
  });

  const toggleGroupColumn = (colName: string) => {
    setGroupBy((prev) =>
      prev.includes(colName) ? prev.filter((c) => c !== colName) : [...prev, colName]
    );
  };

  const addMetric = () => {
    const defaultCol = numericColNames[0] ?? allColNames[0] ?? '*';
    setMetrics((prev) => [
      ...prev,
      { column: defaultCol, agg: 'SUM', alias: '' },
    ]);
  };

  const updateMetric = (idx: number, patch: Partial<MetricSpec>) => {
    setMetrics((prev) =>
      prev.map((m, i) => {
        if (i !== idx) return m;
        const next = { ...m, ...patch };
        if (next.agg !== 'COUNT' && next.column === '*') {
          next.column = numericColNames[0] ?? allColNames[0] ?? 'amount';
        }
        return next;
      })
    );
  };

  const removeMetric = (idx: number) => {
    setMetrics((prev) => (prev.length <= 1 ? prev : prev.filter((_, i) => i !== idx)));
  };

  const buckets = groupQuery.data?.buckets ?? [];
  const returnedMetrics = groupQuery.data?.metrics ?? [];
  const primaryBarAlias = returnedMetrics[0]?.alias ?? null;

  const maxPrimaryBarValue = useMemo(() => {
    if (!primaryBarAlias) return 0;
    let max = 0;
    for (const b of buckets) {
      const raw = b[primaryBarAlias];
      if (typeof raw === 'number' && Number.isFinite(raw)) {
        const abs = Math.abs(raw);
        if (abs > max) max = abs;
      }
    }
    return max;
  }, [buckets, primaryBarAlias]);

  const handleRowDrillDown = (bucket: RowRecord) => {
    const activeGroupCols = groupQuery.data?.groupBy ?? groupBy;
    if (activeGroupCols.length === 0) return;

    const conditions: FilterCondition[] = activeGroupCols.map((col) => {
      const val = bucket[col];
      if (val === null || val === undefined) {
        return { column: col, op: 'IS_NULL', values: [] };
      }
      return { column: col, op: 'EQ', values: [val] };
    });

    onDrillDown(conditions);
  };

  if (!snapshot) {
    return (
      <div className="flex-1 flex items-center justify-center text-[13px] text-[#636875]">
        Gruplama analizi için sol panelden bir snapshot seçin.
      </div>
    );
  }

  return (
    <div className="flex-1 min-h-0 flex flex-col bg-[#0A0B0E] overflow-hidden">
      {/* Builder Controls */}
      <div className="bg-[#0F1117] border-b border-[#1E2230] p-3 space-y-3 shrink-0">
        {/* GroupBy Column Pills */}
        <div className="space-y-1.5">
          <div className="flex items-center justify-between">
            <span className="text-[11px] font-medium text-[#9499A6]">
              Gruplama Sütunları (GROUP BY)
            </span>
            {groupBy.length > 0 && (
              <button
                type="button"
                onClick={() => setGroupBy([])}
                className="text-[11px] text-[#636875] hover:text-[#ECEEF2] cursor-pointer"
              >
                Tümünü Kaldır (Genel Özet)
              </button>
            )}
          </div>
          <div className="flex flex-wrap gap-1.5">
            {allColumns.map((col) => {
              const idx = groupBy.indexOf(col.name);
              const selected = idx !== -1;
              return (
                <button
                  key={col.name}
                  type="button"
                  onClick={() => toggleGroupColumn(col.name)}
                  className={`h-6 px-2 rounded border text-[11px] font-mono-code inline-flex items-center gap-1 transition-colors cursor-pointer ${
                    selected
                      ? 'bg-[#192338] border-[#3B82F6] text-[#ECEEF2]'
                      : 'bg-[#161922] border-[#2A2F40] text-[#9499A6] hover:bg-[#1C202B] hover:text-[#ECEEF2]'
                  }`}
                >
                  {selected && (
                    <span className="text-[10px] text-[#3B82F6] tabular-nums">
                      {idx + 1}.
                    </span>
                  )}
                  <span>{col.name}</span>
                </button>
              );
            })}
          </div>
        </div>

        {/* Dynamic Metrics + Sort + Limit */}
        <div className="pt-2 border-t border-[#1E2230] flex flex-wrap items-start justify-between gap-3">
          <div className="space-y-1.5 flex-1 min-w-[320px]">
            <div className="flex items-center gap-2">
              <span className="text-[11px] font-medium text-[#9499A6]">
                Metrikler (Aggregations)
              </span>
              <button
                type="button"
                onClick={addMetric}
                className="h-5 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
              >
                <Plus className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
                <span>Metrik Ekle</span>
              </button>
            </div>

            <div className="space-y-1">
              {metrics.map((metric, idx) => (
                <div key={idx} className="flex flex-wrap items-center gap-1.5">
                  <select
                    value={metric.agg}
                    onChange={(e) =>
                      updateMetric(idx, { agg: e.target.value as MetricAgg })
                    }
                    aria-label="Agregasyon fonksiyonu"
                    className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
                  >
                    {AGG_OPTIONS.map((agg) => (
                      <option key={agg} value={agg}>
                        {agg}
                      </option>
                    ))}
                  </select>

                  <select
                    value={metric.column}
                    onChange={(e) => updateMetric(idx, { column: e.target.value })}
                    aria-label="Metrik sütunu"
                    className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
                  >
                    {metric.agg === 'COUNT' && <option value="*">* (tüm satırlar)</option>}
                    {allColNames.map((col) => (
                      <option key={col} value={col}>
                        {col}
                      </option>
                    ))}
                  </select>

                  <input
                    type="text"
                    value={metric.alias ?? ''}
                    onChange={(e) => updateMetric(idx, { alias: e.target.value })}
                    placeholder={getEffectiveAlias({ ...metric, alias: '' })}
                    aria-label="Metrik takma adı"
                    className="h-7 w-36 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6]"
                  />

                  <button
                    type="button"
                    onClick={() => removeMetric(idx)}
                    disabled={metrics.length <= 1}
                    title="Metriği kaldır"
                    aria-label="Metriği kaldır"
                    className="h-7 w-7 flex items-center justify-center rounded text-[#636875] hover:text-red-400 hover:bg-[#1C202B] disabled:opacity-30 disabled:pointer-events-none cursor-pointer"
                  >
                    <Trash2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                  </button>
                </div>
              ))}
            </div>
          </div>

          {/* Sort & Limit */}
          <div className="flex flex-wrap items-center gap-2 shrink-0 pt-5">
            <div className="flex items-center gap-1.5">
              <span className="text-[11px] text-[#636875]">Sırala:</span>
              <select
                value={effectiveSortColumn}
                onChange={(e) => setSortColumn(e.target.value)}
                aria-label="Grup sıralama sütunu"
                className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
              >
                {resolvedOutputs.allOutputNames.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>

              <button
                type="button"
                onClick={() => setSortDir((d) => (d === 'DESC' ? 'ASC' : 'DESC'))}
                className="h-7 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] font-mono-code text-[#ECEEF2] inline-flex items-center gap-1 cursor-pointer"
              >
                {sortDir === 'DESC' ? (
                  <>
                    <ArrowDown className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
                    <span>DESC</span>
                  </>
                ) : (
                  <>
                    <ArrowUp className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
                    <span>ASC</span>
                  </>
                )}
              </button>
            </div>

            <div className="flex items-center gap-1.5">
              <span className="text-[11px] text-[#636875]">Limit:</span>
              <select
                value={limit}
                onChange={(e) => setLimit(Number(e.target.value))}
                aria-label="Grup limiti"
                className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[11px] font-mono-code tabular-nums text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
              >
                {LIMIT_OPTIONS.map((l) => (
                  <option key={l} value={l}>
                    {l}
                  </option>
                ))}
              </select>
            </div>
          </div>
        </div>

        {/* HAVING Metric Filter Bar */}
        <div className="pt-2 border-t border-[#1E2230]/70 flex flex-wrap items-center gap-2">
          <span className="text-[11px] font-medium text-[#9499A6] whitespace-nowrap">
            HAVING (Grup Filtresi):
          </span>
          {havingRules.map((rule) => (
            <div
              key={rule.id}
              className="flex items-center gap-1 bg-[#161922] border border-[#2A2F40] rounded px-1.5 py-0.5"
            >
              <select
                value={
                  resolvedOutputs.allOutputNames.includes(rule.column)
                    ? rule.column
                    : (resolvedOutputs.metricAliases[0] ?? '')
                }
                onChange={(e) =>
                  setHavingRules((prev) =>
                    prev.map((r) => (r.id === rule.id ? { ...r, column: e.target.value } : r))
                  )
                }
                aria-label="HAVING alanı"
                className="h-6 bg-transparent text-[11px] font-mono-code text-[#ECEEF2] focus:outline-none"
              >
                {resolvedOutputs.allOutputNames.map((name) => (
                  <option key={name} value={name} className="bg-[#161922]">
                    {name}
                  </option>
                ))}
              </select>
              <select
                value={rule.op}
                onChange={(e) =>
                  setHavingRules((prev) =>
                    prev.map((r) =>
                      r.id === rule.id
                        ? { ...r, op: e.target.value as HavingRuleDraft['op'] }
                        : r
                    )
                  )
                }
                aria-label="HAVING operatörü"
                className="h-6 bg-transparent text-[11px] font-mono-code text-[#3B82F6] focus:outline-none"
              >
                {HAVING_OPS.map((o) => (
                  <option key={o.op} value={o.op} className="bg-[#161922] text-[#ECEEF2]">
                    {o.label}
                  </option>
                ))}
              </select>
              <input
                type="text"
                value={rule.value}
                onChange={(e) =>
                  setHavingRules((prev) =>
                    prev.map((r) => (r.id === rule.id ? { ...r, value: e.target.value } : r))
                  )
                }
                placeholder="10000"
                aria-label="HAVING eşik değeri"
                className="h-6 w-24 px-1.5 bg-[#0F1117] border border-[#2A2F40] rounded text-[11px] font-mono-code tabular-nums text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
              />
              <button
                type="button"
                onClick={() =>
                  setHavingRules((prev) => prev.filter((r) => r.id !== rule.id))
                }
                aria-label="HAVING kuralını kaldır"
                className="p-0.5 text-[#636875] hover:text-red-400 cursor-pointer"
              >
                <Trash2 className="w-3 h-3" strokeWidth={1.5} />
              </button>
            </div>
          ))}
          <button
            type="button"
            onClick={() => {
              const defaultCol =
                resolvedOutputs.metricAliases[0] ?? resolvedOutputs.allOutputNames[0] ?? '';
              if (!defaultCol) return;
              setHavingRules((prev) => [
                ...prev,
                {
                  id: `${Date.now()}-${prev.length}`,
                  column: defaultCol,
                  op: 'GTE',
                  value: '1000',
                },
              ]);
            }}
            className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] inline-flex items-center gap-1 whitespace-nowrap cursor-pointer"
          >
            <Plus className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
            <span>HAVING Kuralı Ekle</span>
          </button>
        </div>
      </div>

      {/* Results Header Info */}
      <div className="h-8 px-3 border-b border-[#1E2230] bg-[#0F1117]/60 flex items-center justify-between text-[11px] text-[#9499A6] shrink-0">
        <div className="flex items-center gap-2">
          <BarChart3 className="w-3.5 h-3.5 text-[#3B82F6]" strokeWidth={1.5} />
          <span>
            {groupQuery.data
              ? `${buckets.length} grup gösteriliyor (toplam ${groupQuery.data.totalGroups.toLocaleString('tr-TR')} grup)`
              : 'Gruplama sonuçları'}
          </span>
          {groupQuery.data && (
            <span className="font-mono-code text-[#ECEEF2] tabular-nums">
              • {groupQuery.data.elapsedMs} ms
            </span>
          )}
        </div>
        {(groupQuery.data?.groupBy.length ?? groupBy.length) > 0 && (
          <span className="text-[#636875]">
            Satıra tıklayarak Veri Tablosu üzerinde detaya inebilirsiniz
          </span>
        )}
      </div>

      {/* Results Table */}
      <div className="flex-1 min-h-0 overflow-auto">
        {groupQuery.error ? (
          <div className="h-full flex items-center justify-center p-6">
            <div className="max-w-md w-full bg-[#0F1117] border border-red-500/40 rounded p-4 space-y-3">
              <div className="flex items-center gap-2 text-red-400 text-[13px] font-medium">
                <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.5} />
                <span>Gruplama sorgusu başarısız</span>
              </div>
              <p className="text-[12px] text-[#9499A6] font-mono-code">
                {groupQuery.error.message}
              </p>
              <button
                type="button"
                onClick={() => void groupQuery.refetch()}
                className="h-7 px-3 rounded bg-[#161922] border border-[#2A2F40] hover:bg-[#1C202B] text-[12px] text-[#ECEEF2] inline-flex items-center gap-1.5 cursor-pointer"
              >
                <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Tekrar Dene</span>
              </button>
            </div>
          </div>
        ) : groupQuery.isLoading ? (
          <div className="h-full flex items-center justify-center gap-2 text-[12px] text-[#9499A6]">
            <Loader2 className="w-4 h-4 animate-spin text-[#3B82F6]" strokeWidth={1.5} />
            <span>Gruplar hesaplanıyor...</span>
          </div>
        ) : buckets.length === 0 ? (
          <div className="h-full flex items-center justify-center text-[12px] text-[#636875]">
            Seçili filtrelerle eşleşen grup bulunamadı.
          </div>
        ) : (
          <table className="w-full border-collapse">
            <thead className="sticky top-0 z-10 bg-[#0F1117] border-b border-[#1E2230]">
              <tr>
                {(groupQuery.data?.groupBy ?? []).map((col) => (
                  <th
                    key={col}
                    className="h-8 px-3 text-left text-[11px] font-medium font-mono-code text-[#9499A6] border-r border-[#1E2230]/60"
                  >
                    {col}
                  </th>
                ))}
                {returnedMetrics.map((m) => (
                  <th
                    key={m.alias}
                    className="h-8 px-3 text-right text-[11px] font-medium font-mono-code text-[#9499A6] border-r border-[#1E2230]/60"
                  >
                    <div>{m.alias}</div>
                  </th>
                ))}
                {primaryBarAlias && (
                  <th className="h-8 px-3 text-left text-[11px] font-medium text-[#9499A6] w-44">
                    Dağılım ({primaryBarAlias})
                  </th>
                )}
                {(groupQuery.data?.groupBy.length ?? 0) > 0 && (
                  <th className="h-8 px-3 text-right text-[11px] font-medium text-[#9499A6] w-28">
                    İşlem
                  </th>
                )}
              </tr>
            </thead>
            <tbody>
              {buckets.map((bucket, idx) => {
                const rawBarVal = primaryBarAlias ? bucket[primaryBarAlias] : null;
                const pct =
                  typeof rawBarVal === 'number' && maxPrimaryBarValue > 0
                    ? Math.max(2, Math.round((Math.abs(rawBarVal) / maxPrimaryBarValue) * 100))
                    : 0;
                const canDrill = (groupQuery.data?.groupBy.length ?? 0) > 0;

                return (
                  <tr
                    key={idx}
                    onClick={() => canDrill && handleRowDrillDown(bucket)}
                    className={`h-8 border-b border-[#161821] transition-colors ${
                      canDrill ? 'hover:bg-[#1C202B] cursor-pointer' : ''
                    }`}
                  >
                    {(groupQuery.data?.groupBy ?? []).map((col) => {
                      const val = bucket[col];
                      return (
                        <td
                          key={col}
                          className="h-8 px-3 text-[12px] font-mono-code border-r border-[#161821]/70"
                        >
                          {val === null || val === undefined ? (
                            <span className="text-[#636875] italic text-[11px]">NULL</span>
                          ) : (
                            <span className="text-[#ECEEF2]">{String(val)}</span>
                          )}
                        </td>
                      );
                    })}

                    {returnedMetrics.map((m) => {
                      const val = bucket[m.alias];
                      return (
                        <td
                          key={m.alias}
                          className="h-8 px-3 text-right text-[12px] font-mono-code tabular-nums text-[#ECEEF2] border-r border-[#161821]/70"
                        >
                          {val === null || val === undefined ? (
                            <span className="text-[#636875] italic text-[11px]">NULL</span>
                          ) : (
                            formatNumber(val)
                          )}
                        </td>
                      );
                    })}

                    {primaryBarAlias && (
                      <td className="h-8 px-3">
                        <div className="w-full h-2 rounded-sm bg-[#161922] overflow-hidden border border-[#1E2230]">
                          <div
                            className="h-full bg-[#3B82F6]/75"
                            style={{ width: `${pct}%` }}
                          />
                        </div>
                      </td>
                    )}

                    {canDrill && (
                      <td className="h-8 px-3 text-right">
                        <button
                          type="button"
                          onClick={(e) => {
                            e.stopPropagation();
                            handleRowDrillDown(bucket);
                          }}
                          className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#192338] hover:border-[#3B82F6]/60 text-[11px] text-[#ECEEF2] whitespace-nowrap shrink-0 inline-flex items-center gap-1 cursor-pointer"
                        >
                          <span>Detaya İn</span>
                          <ArrowUpRight className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
                        </button>
                      </td>
                    )}
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
}
