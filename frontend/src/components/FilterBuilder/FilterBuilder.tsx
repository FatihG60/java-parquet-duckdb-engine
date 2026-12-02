import { useEffect, useMemo, useState } from 'react';
import {
  ChevronDown,
  ChevronRight,
  Filter,
  FolderPlus,
  Play,
  Plus,
  RotateCcw,
  Trash2,
} from 'lucide-react';
import type {
  ColumnInfo,
  FilterCondition,
  FilterGroup,
  FilterNode,
  FilterOp,
  LogicalOp,
  SearchSpec,
} from '../../api/types.ts';
import { FacetPopover } from './FacetPopover.tsx';

export interface FilterBuilderProps {
  snapshotId: string | null;
  columns: ColumnInfo[];
  filter: FilterGroup;
  search?: SearchSpec;
  onChange: (next: FilterGroup) => void;
  onClear: () => void;
}

const FILTER_OPS: Array<{ op: FilterOp; label: string }> = [
  { op: 'EQ', label: 'Eşittir (=)' },
  { op: 'NEQ', label: 'Eşit Değil (≠)' },
  { op: 'GT', label: 'Büyüktür (>)' },
  { op: 'GTE', label: 'Büyük Eşit (≥)' },
  { op: 'LT', label: 'Küçüktür (<)' },
  { op: 'LTE', label: 'Küçük Eşit (≤)' },
  { op: 'BETWEEN', label: 'Arasında' },
  { op: 'IN', label: 'Listede (IN)' },
  { op: 'NOT_IN', label: 'Listede Değil' },
  { op: 'CONTAINS', label: 'İçerir' },
  { op: 'STARTS_WITH', label: 'İle Başlar' },
  { op: 'IS_NULL', label: 'Boş (NULL)' },
  { op: 'IS_NOT_NULL', label: 'Boş Değil' },
];

export function isFilterGroup(node: FilterNode): node is FilterGroup {
  return 'operator' in node && 'children' in node;
}

export function countFilterConditions(group: FilterGroup): number {
  let count = 0;
  for (const child of group.children) {
    if (isFilterGroup(child)) {
      count += countFilterConditions(child);
    } else {
      count += 1;
    }
  }
  return count;
}

type ColumnKind = 'number' | 'decimal' | 'boolean' | 'date' | 'timestamp' | 'uuid' | 'text';

function getColumnKind(duckDbType: string | undefined): ColumnKind {
  const upper = (duckDbType ?? '').toUpperCase();
  if (upper.includes('BOOL')) return 'boolean';
  if (upper.includes('DECIMAL') || upper.includes('NUMERIC')) return 'decimal';
  if (
    upper.includes('BIGINT') ||
    upper.includes('INTEGER') ||
    upper.includes('INT') ||
    upper.includes('DOUBLE') ||
    upper.includes('FLOAT')
  ) {
    return 'number';
  }
  if (upper.includes('TIMESTAMP')) return 'timestamp';
  if (upper === 'DATE') return 'date';
  if (upper.includes('UUID')) return 'uuid';
  return 'text';
}

function coerceScalarForColumn(
  raw: string,
  colInfo: ColumnInfo | undefined,
  op: FilterOp
): string | number | boolean | null {
  const trimmed = raw.trim();
  if (trimmed.length === 0) return null;

  if (op === 'CONTAINS' || op === 'STARTS_WITH') {
    return raw;
  }

  const kind = getColumnKind(colInfo?.duckDbType);
  if (kind === 'boolean') {
    const low = trimmed.toLowerCase();
    if (low === 'true' || low === '1' || low === 'evet') return true;
    if (low === 'false' || low === '0' || low === 'hayır') return false;
    return null;
  }
  if (kind === 'number') {
    const num = Number(trimmed);
    return Number.isFinite(num) ? num : null;
  }
  if (kind === 'decimal') {
    if (!/^[+-]?\d+(\.\d+)?$/.test(trimmed)) return null;
    return trimmed;
  }
  return trimmed;
}

function isConditionValid(cond: FilterCondition, colMap: Map<string, ColumnInfo>): boolean {
  if (!cond.column) return false;
  if (cond.op === 'IS_NULL' || cond.op === 'IS_NOT_NULL') {
    return true;
  }
  if (cond.op === 'BETWEEN') {
    return (
      cond.values.length === 2 &&
      String(cond.values[0]).trim().length > 0 &&
      String(cond.values[1]).trim().length > 0
    );
  }
  if (cond.op === 'IN' || cond.op === 'NOT_IN') {
    return cond.values.length > 0;
  }
  if (cond.values.length === 0) return false;
  const first = cond.values[0];
  if (typeof first === 'string' && first.trim().length === 0 && cond.op !== 'CONTAINS' && cond.op !== 'STARTS_WITH') {
    return false;
  }
  if (cond.op === 'CONTAINS' || cond.op === 'STARTS_WITH') {
    return typeof first === 'string' ? first.length > 0 : String(first).length > 0;
  }
  const colInfo = colMap.get(cond.column);
  const kind = getColumnKind(colInfo?.duckDbType);
  if (kind === 'uuid') {
    return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
      String(first).trim()
    );
  }
  return true;
}

function validateGroup(group: FilterGroup, colMap: Map<string, ColumnInfo>): boolean {
  for (const child of group.children) {
    if (isFilterGroup(child)) {
      if (!validateGroup(child, colMap)) return false;
    } else if (!isConditionValid(child, colMap)) {
      return false;
    }
  }
  return true;
}

function pruneEmptySubgroups(group: FilterGroup): FilterGroup {
  const nextChildren: FilterNode[] = [];
  for (const child of group.children) {
    if (isFilterGroup(child)) {
      const cleaned = pruneEmptySubgroups(child);
      if (cleaned.children.length > 0) {
        nextChildren.push(cleaned);
      }
    } else {
      nextChildren.push(child);
    }
  }
  return {
    operator: group.operator,
    children: nextChildren,
  };
}

function toDateTimeLocalValue(val: string | number | boolean | undefined): string {
  if (val === undefined || val === null) return '';
  const s = String(val).trim();
  if (s.length >= 16) {
    return s.replace(' ', 'T').slice(0, 19);
  }
  return s;
}

function toDateValue(val: string | number | boolean | undefined): string {
  if (val === undefined || val === null) return '';
  return String(val).trim().slice(0, 10);
}

interface ConditionRowProps {
  snapshotId: string | null;
  condition: FilterCondition;
  columns: ColumnInfo[];
  colMap: Map<string, ColumnInfo>;
  search?: SearchSpec;
  activeFilter: FilterGroup;
  onUpdate: (next: FilterNode, applyImmediately?: boolean) => void;
  onRemove: () => void;
  onApplyImmediate: () => void;
}

function ConditionRow({
  snapshotId,
  condition,
  columns,
  colMap,
  search,
  activeFilter,
  onUpdate,
  onRemove,
  onApplyImmediate,
}: ConditionRowProps) {
  const colInfo = colMap.get(condition.column);
  const kind = getColumnKind(colInfo?.duckDbType);
  const isNullOp = condition.op === 'IS_NULL' || condition.op === 'IS_NOT_NULL';
  const isBetweenOp = condition.op === 'BETWEEN';
  const isListOp = condition.op === 'IN' || condition.op === 'NOT_IN';
  const isTextMatchOp = condition.op === 'CONTAINS' || condition.op === 'STARTS_WITH';
  const effectiveKind: ColumnKind = isTextMatchOp ? 'text' : kind;

  const [listText, setListText] = useState<string>(() =>
    isListOp ? condition.values.map(String).join(', ') : ''
  );

  useEffect(() => {
    if (isListOp) {
      setListText(condition.values.map(String).join(', '));
    }
  }, [isListOp, condition.values]);

  const valid = isConditionValid(condition, colMap);

  const handleColumnChange = (nextCol: string) => {
    const nextKind = getColumnKind(colMap.get(nextCol)?.duckDbType);
    if (isNullOp) {
      onUpdate({ ...condition, column: nextCol, values: [] });
      return;
    }
    if (nextKind === 'boolean' && !isTextMatchOp && !isListOp && !isBetweenOp) {
      onUpdate({ ...condition, column: nextCol, values: [true] });
      return;
    }
    onUpdate({ ...condition, column: nextCol, values: [] });
  };

  const handleOpChange = (nextOp: FilterOp) => {
    if (nextOp === 'IS_NULL' || nextOp === 'IS_NOT_NULL') {
      onUpdate({ ...condition, op: nextOp, values: [] });
      return;
    }
    if (nextOp === 'BETWEEN') {
      const v0 = condition.values[0] ?? '';
      const v1 = condition.values[1] ?? '';
      onUpdate({ ...condition, op: nextOp, values: v0 !== '' || v1 !== '' ? [v0, v1] : [] });
      return;
    }
    if (nextOp === 'IN' || nextOp === 'NOT_IN') {
      setListText(condition.values.map(String).join(', '));
      onUpdate({ ...condition, op: nextOp, values: condition.values });
      return;
    }
    if (kind === 'boolean' && nextOp !== 'CONTAINS' && nextOp !== 'STARTS_WITH') {
      const existing = condition.values[0];
      onUpdate({
        ...condition,
        op: nextOp,
        values: [typeof existing === 'boolean' ? existing : true],
      });
      return;
    }
    onUpdate({
      ...condition,
      op: nextOp,
      values: condition.values.length > 0 ? [condition.values[0]] : [],
    });
  };

  const handleSingleInput = (raw: string) => {
    if (isTextMatchOp) {
      onUpdate({ ...condition, values: raw.length > 0 ? [raw] : [] });
      return;
    }
    const coerced = coerceScalarForColumn(raw, colInfo, condition.op);
    if (coerced === null) {
      onUpdate({ ...condition, values: raw.trim().length > 0 ? [raw] : [] });
    } else {
      onUpdate({ ...condition, values: [coerced] });
    }
  };

  const handleBetweenInput = (index: 0 | 1, raw: string) => {
    const prev0 = condition.values[0] !== undefined ? String(condition.values[0]) : '';
    const prev1 = condition.values[1] !== undefined ? String(condition.values[1]) : '';
    const rawPair: [string, string] = index === 0 ? [raw, prev1] : [prev0, raw];
    const c0 = coerceScalarForColumn(rawPair[0], colInfo, condition.op) ?? rawPair[0].trim();
    const c1 = coerceScalarForColumn(rawPair[1], colInfo, condition.op) ?? rawPair[1].trim();
    if (String(c0).length === 0 && String(c1).length === 0) {
      onUpdate({ ...condition, values: [] });
    } else {
      onUpdate({ ...condition, values: [c0, c1] });
    }
  };

  const handleListInput = (raw: string) => {
    setListText(raw);
    const tokens = raw
      .split(',')
      .map((t) => t.trim())
      .filter((t) => t.length > 0);
    const coerced: Array<string | number | boolean> = [];
    for (const token of tokens) {
      const val = coerceScalarForColumn(token, colInfo, condition.op);
      if (val !== null) {
        coerced.push(val);
      }
    }
    onUpdate({ ...condition, values: coerced });
  };

  const handleKeyDown = (e: React.KeyboardEvent) => {
    if (e.key === 'Enter') {
      e.preventDefault();
      onApplyImmediate();
    }
  };

  const renderTypedInput = (
    val: string | number | boolean | undefined,
    onChangeVal: (next: string) => void,
    placeholder: string
  ) => {
    if (effectiveKind === 'boolean') {
      const boolStr = val === false || val === 'false' ? 'false' : 'true';
      return (
        <select
          value={val === undefined ? '' : boolStr}
          onChange={(e) => onChangeVal(e.target.value)}
          className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] font-mono-code focus:outline-none focus:border-[#3B82F6]"
        >
          <option value="true">true</option>
          <option value="false">false</option>
        </select>
      );
    }

    if (effectiveKind === 'date') {
      return (
        <input
          type="date"
          value={toDateValue(val)}
          onChange={(e) => onChangeVal(e.target.value)}
          onKeyDown={handleKeyDown}
          className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] font-mono-code tabular-nums focus:outline-none focus:border-[#3B82F6]"
        />
      );
    }

    if (effectiveKind === 'timestamp') {
      return (
        <input
          type="datetime-local"
          step="1"
          value={toDateTimeLocalValue(val)}
          onChange={(e) => onChangeVal(e.target.value)}
          onKeyDown={handleKeyDown}
          className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] font-mono-code tabular-nums focus:outline-none focus:border-[#3B82F6]"
        />
      );
    }

    return (
      <input
        type="text"
        inputMode={effectiveKind === 'number' || effectiveKind === 'decimal' ? 'decimal' : 'text'}
        value={val !== undefined && val !== null ? String(val) : ''}
        onChange={(e) => onChangeVal(e.target.value)}
        onKeyDown={handleKeyDown}
        placeholder={
          effectiveKind === 'uuid'
            ? 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx'
            : effectiveKind === 'number' || effectiveKind === 'decimal'
              ? 'Sayısal değer...'
              : placeholder
        }
        className={`h-7 min-w-[140px] px-2 bg-[#161922] border rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] focus:outline-none focus:border-[#3B82F6] ${
          effectiveKind === 'number' || effectiveKind === 'decimal' || effectiveKind === 'uuid'
            ? 'font-mono-code tabular-nums'
            : ''
        } ${!valid ? 'border-amber-500/50' : 'border-[#2A2F40]'}`}
      />
    );
  };

  return (
    <div className="flex flex-wrap items-center gap-1.5 py-1">
      {/* Column select */}
      <select
        value={condition.column}
        onChange={(e) => handleColumnChange(e.target.value)}
        aria-label="Filtre sütunu"
        className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] font-mono-code focus:outline-none focus:border-[#3B82F6]"
      >
        {columns.map((c) => (
          <option key={c.name} value={c.name}>
            {c.name} ({c.duckDbType})
          </option>
        ))}
      </select>

      {/* Lazy Facet Popover */}
      <FacetPopover
        snapshotId={snapshotId}
        column={condition.column}
        search={search}
        filter={activeFilter}
        onApplyFacet={(_col, node) => {
          onUpdate(node, true);
        }}
        buttonLabel="Faset"
      />

      {/* Operator select */}
      <select
        value={condition.op}
        onChange={(e) => handleOpChange(e.target.value as FilterOp)}
        aria-label="Filtre operatörü"
        className="h-7 px-2 bg-[#161922] border border-[#2A2F40] rounded text-[12px] text-[#ECEEF2] focus:outline-none focus:border-[#3B82F6]"
      >
        {FILTER_OPS.map((item) => (
          <option key={item.op} value={item.op}>
            {item.label}
          </option>
        ))}
      </select>

      {/* Value inputs */}
      {isNullOp ? (
        <span className="h-7 px-2 inline-flex items-center rounded border border-[#1E2230] bg-[#0A0B0E] text-[11px] text-[#636875] font-mono-code">
          Değer gerekmez
        </span>
      ) : isBetweenOp ? (
        <div className="flex items-center gap-1">
          {renderTypedInput(
            condition.values[0],
            (v) => handleBetweenInput(0, v),
            'Başlangıç'
          )}
          <span className="text-[11px] text-[#636875] px-0.5">—</span>
          {renderTypedInput(
            condition.values[1],
            (v) => handleBetweenInput(1, v),
            'Bitiş'
          )}
        </div>
      ) : isListOp ? (
        <div className="flex items-center gap-1.5">
          <input
            type="text"
            value={listText}
            onChange={(e) => handleListInput(e.target.value)}
            onKeyDown={handleKeyDown}
            placeholder="Virgülle ayırın (ör. PAID, SHIPPED)"
            className={`h-7 min-w-[210px] px-2 bg-[#161922] border rounded text-[12px] text-[#ECEEF2] placeholder-[#636875] font-mono-code focus:outline-none focus:border-[#3B82F6] ${
              !valid ? 'border-amber-500/50' : 'border-[#2A2F40]'
            }`}
          />
          <span className="text-[11px] text-[#636875] tabular-nums">
            {condition.values.length} öğe
          </span>
        </div>
      ) : (
        renderTypedInput(condition.values[0], handleSingleInput, 'Değer girin...')
      )}

      {/* Remove condition */}
      <button
        type="button"
        onClick={onRemove}
        title="Kuralı sil"
        aria-label="Kuralı sil"
        className="h-7 w-7 flex items-center justify-center rounded text-[#636875] hover:text-red-400 hover:bg-[#1C202B] transition-colors cursor-pointer"
      >
        <Trash2 className="w-3.5 h-3.5" strokeWidth={1.5} />
      </button>
    </div>
  );
}

interface GroupNodeEditorProps {
  snapshotId: string | null;
  group: FilterGroup;
  depth: number;
  columns: ColumnInfo[];
  colMap: Map<string, ColumnInfo>;
  search?: SearchSpec;
  activeFilter: FilterGroup;
  onChange: (next: FilterGroup, applyImmediately?: boolean) => void;
  onRemove?: () => void;
  onApplyImmediate: () => void;
}

function GroupNodeEditor({
  snapshotId,
  group,
  depth,
  columns,
  colMap,
  search,
  activeFilter,
  onChange,
  onRemove,
  onApplyImmediate,
}: GroupNodeEditorProps) {
  const defaultColumn = columns[0]?.name ?? 'id';

  const toggleOperator = () => {
    const nextOp: LogicalOp = group.operator === 'AND' ? 'OR' : 'AND';
    onChange({ ...group, operator: nextOp });
  };

  const addCondition = () => {
    const colInfo = colMap.get(defaultColumn);
    const kind = getColumnKind(colInfo?.duckDbType);
    const cond: FilterCondition = {
      column: defaultColumn,
      op: 'EQ',
      values: kind === 'boolean' ? [true] : [],
    };
    onChange({
      ...group,
      children: [...group.children, cond],
    });
  };

  const addSubgroup = () => {
    const colInfo = colMap.get(defaultColumn);
    const kind = getColumnKind(colInfo?.duckDbType);
    const sub: FilterGroup = {
      operator: group.operator === 'AND' ? 'OR' : 'AND',
      children: [
        {
          column: defaultColumn,
          op: 'EQ',
          values: kind === 'boolean' ? [true] : [],
        },
      ],
    };
    onChange({
      ...group,
      children: [...group.children, sub],
    });
  };

  const updateChild = (idx: number, nextNode: FilterNode, applyImmediately = false) => {
    onChange(
      {
        ...group,
        children: group.children.map((c, i) => (i === idx ? nextNode : c)),
      },
      applyImmediately
    );
  };

  const removeChild = (idx: number) => {
    onChange({
      ...group,
      children: group.children.filter((_, i) => i !== idx),
    });
  };

  return (
    <div
      className={
        depth === 0
          ? 'space-y-1.5'
          : 'ml-4 pl-3 border-l border-[#2A2F40] py-1.5 space-y-1.5 bg-[#0A0B0E]/40 rounded-r'
      }
    >
      {/* Group header bar */}
      <div className="flex items-center gap-2 flex-wrap">
        <button
          type="button"
          onClick={toggleOperator}
          title="Mantıksal bağlacı değiştir (AND / OR)"
          className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] font-mono-code font-medium text-[#ECEEF2] flex items-center gap-1.5 cursor-pointer"
        >
          <span
            className={`w-1.5 h-1.5 rounded-full ${
              group.operator === 'AND' ? 'bg-[#3B82F6]' : 'bg-amber-400'
            }`}
          />
          <span>{group.operator === 'AND' ? 'VE (AND)' : 'VEYA (OR)'}</span>
        </button>

        <button
          type="button"
          onClick={addCondition}
          disabled={columns.length === 0}
          className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] flex items-center gap-1 cursor-pointer disabled:opacity-40"
        >
          <Plus className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
          <span>Kural Ekle</span>
        </button>

        <button
          type="button"
          onClick={addSubgroup}
          disabled={columns.length === 0 || depth >= 4}
          className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] flex items-center gap-1 cursor-pointer disabled:opacity-40"
        >
          <FolderPlus className="w-3 h-3" strokeWidth={1.5} />
          <span>Alt Grup</span>
        </button>

        {depth > 0 && onRemove && (
          <button
            type="button"
            onClick={onRemove}
            className="h-6 px-2 rounded text-[11px] text-[#636875] hover:text-red-400 hover:bg-[#1C202B] flex items-center gap-1 cursor-pointer"
          >
            <Trash2 className="w-3 h-3" strokeWidth={1.5} />
            <span>Grubu Sil</span>
          </button>
        )}
      </div>

      {/* Children */}
      {group.children.length === 0 ? (
        <div className="text-[11px] text-[#636875] py-1">
          {depth === 0
            ? 'Aktif filtre kuralı yok. Kural ekleyerek Parquet Zone-Map ve filtre itmesini (predicate pushdown) kullanabilirsiniz.'
            : 'Boş alt grup.'}
        </div>
      ) : (
        <div className="space-y-1">
          {group.children.map((child, idx) =>
            isFilterGroup(child) ? (
              <GroupNodeEditor
                key={`grp-${depth}-${idx}`}
                snapshotId={snapshotId}
                group={child}
                depth={depth + 1}
                columns={columns}
                colMap={colMap}
                search={search}
                activeFilter={activeFilter}
                onChange={(nextSub, applyImmediately) =>
                  updateChild(idx, nextSub, applyImmediately)
                }
                onRemove={() => removeChild(idx)}
                onApplyImmediate={onApplyImmediate}
              />
            ) : (
              <ConditionRow
                key={`cond-${depth}-${idx}`}
                snapshotId={snapshotId}
                condition={child}
                columns={columns}
                colMap={colMap}
                search={search}
                activeFilter={activeFilter}
                onUpdate={(nextNode, applyImmediately) =>
                  updateChild(idx, nextNode, applyImmediately)
                }
                onRemove={() => removeChild(idx)}
                onApplyImmediate={onApplyImmediate}
              />
            )
          )}
        </div>
      )}
    </div>
  );
}

export function FilterBuilder({
  snapshotId,
  columns,
  filter,
  search,
  onChange,
  onClear,
}: FilterBuilderProps) {
  const [expanded, setExpanded] = useState<boolean>(true);
  const [draft, setDraft] = useState<FilterGroup>(filter);
  const [validationError, setValidationError] = useState<string | null>(null);

  useEffect(() => {
    setDraft(filter);
    setValidationError(null);
  }, [filter]);

  const colMap = useMemo(() => {
    const map = new Map<string, ColumnInfo>();
    for (const c of columns) {
      map.set(c.name, c);
    }
    return map;
  }, [columns]);

  const activeCount = useMemo(() => countFilterConditions(filter), [filter]);
  const draftCount = useMemo(() => countFilterConditions(draft), [draft]);
  const isDirty = useMemo(
    () => JSON.stringify(draft) !== JSON.stringify(filter),
    [draft, filter]
  );

  const applyDraft = (candidate: FilterGroup = draft) => {
    const cleaned = pruneEmptySubgroups(candidate);
    if (!validateGroup(cleaned, colMap)) {
      setValidationError(
        'Bazı filtre kurallarında eksik veya geçersiz değer var. Lütfen alanları tamamlayın.'
      );
      return;
    }
    setValidationError(null);
    onChange(cleaned);
  };

  const handleDraftChange = (next: FilterGroup, applyImmediately = false) => {
    setDraft(next);
    setValidationError(null);
    if (countFilterConditions(next) === 0 && activeCount > 0) {
      onClear();
      return;
    }
    if (applyImmediately) {
      applyDraft(next);
    }
  };

  const handleQuickAddRule = () => {
    if (!expanded) setExpanded(true);
    const defaultColumn = columns[0]?.name ?? 'id';
    const kind = getColumnKind(colMap.get(defaultColumn)?.duckDbType);
    setDraft((prev) => ({
      ...prev,
      children: [
        ...prev.children,
        {
          column: defaultColumn,
          op: 'EQ',
          values: kind === 'boolean' ? [true] : [],
        },
      ],
    }));
  };

  return (
    <section
      aria-label="Filtre Oluşturucu"
      className="bg-[#0F1117] border-b border-[#1E2230] shrink-0"
    >
      {/* Compact bar */}
      <div className="h-9 px-3 flex items-center justify-between gap-3">
        <div className="flex items-center gap-2 min-w-0">
          <button
            type="button"
            onClick={() => setExpanded((prev) => !prev)}
            className="flex items-center gap-1.5 text-[12px] font-medium text-[#ECEEF2] hover:text-white cursor-pointer"
          >
            {expanded ? (
              <ChevronDown className="w-3.5 h-3.5 text-[#636875]" strokeWidth={1.5} />
            ) : (
              <ChevronRight className="w-3.5 h-3.5 text-[#636875]" strokeWidth={1.5} />
            )}
            <Filter
              className={`w-3.5 h-3.5 ${activeCount > 0 ? 'text-[#3B82F6]' : 'text-[#636875]'}`}
              strokeWidth={1.5}
            />
            <span>Filtreler</span>
          </button>

          {activeCount > 0 && (
            <span className="px-1.5 py-0.5 rounded bg-[#192338] border border-[#3B82F6]/40 text-[11px] text-[#ECEEF2] tabular-nums">
              {activeCount} aktif kural
            </span>
          )}

          {!expanded && draftCount === 0 && (
            <button
              type="button"
              onClick={handleQuickAddRule}
              disabled={columns.length === 0}
              className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] flex items-center gap-1 cursor-pointer disabled:opacity-40"
            >
              <Plus className="w-3 h-3 text-[#3B82F6]" strokeWidth={1.5} />
              <span>Kural Ekle</span>
            </button>
          )}
        </div>

        <div className="flex items-center gap-2 shrink-0">
          {validationError && (
            <span className="text-[11px] text-amber-400 truncate max-w-xs">
              {validationError}
            </span>
          )}

          {(activeCount > 0 || draftCount > 0) && (
            <button
              type="button"
              onClick={() => {
                setValidationError(null);
                onClear();
              }}
              className="h-6 px-2 rounded border border-[#2A2F40] bg-[#161922] hover:bg-[#1C202B] text-[11px] text-[#9499A6] hover:text-[#ECEEF2] flex items-center gap-1 cursor-pointer"
            >
              <RotateCcw className="w-3 h-3" strokeWidth={1.5} />
              <span>Temizle</span>
            </button>
          )}

          {isDirty && (
            <button
              type="button"
              onClick={() => applyDraft()}
              className="h-6 px-2.5 rounded bg-[#3B82F6] hover:bg-[#2563EB] text-white text-[11px] font-medium flex items-center gap-1 cursor-pointer"
            >
              <Play className="w-3 h-3" strokeWidth={1.5} />
              <span>Filtreyi Uygula</span>
            </button>
          )}
        </div>
      </div>

      {/* Expanded recursive tree */}
      {expanded && (
        <div className="px-3 pb-2.5 pt-1 border-t border-[#1E2230]/70 max-h-60 overflow-y-auto">
          <GroupNodeEditor
            snapshotId={snapshotId}
            group={draft}
            depth={0}
            columns={columns}
            colMap={colMap}
            search={search}
            activeFilter={filter}
            onChange={handleDraftChange}
            onApplyImmediate={() => applyDraft()}
          />
        </div>
      )}
    </section>
  );
}
