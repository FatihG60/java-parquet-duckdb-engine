export type CompressionCodec = 'ZSTD' | 'SNAPPY' | 'LZ4' | 'GZIP' | 'UNCOMPRESSED';

export type PaginationMode = 'KEYSET' | 'OFFSET';

export type SortDir = 'ASC' | 'DESC';
export type NullsOrder = 'NULLS_FIRST' | 'NULLS_LAST';

export type FilterOp =
  | 'EQ'
  | 'NEQ'
  | 'GT'
  | 'GTE'
  | 'LT'
  | 'LTE'
  | 'BETWEEN'
  | 'IN'
  | 'NOT_IN'
  | 'CONTAINS'
  | 'STARTS_WITH'
  | 'IS_NULL'
  | 'IS_NOT_NULL';

export type LogicalOp = 'AND' | 'OR';

export interface FilterCondition {
  column: string;
  op: FilterOp;
  values: Array<string | number | boolean>;
}

export interface FilterGroup {
  operator: LogicalOp;
  children: FilterNode[];
}

export type FilterNode = FilterCondition | FilterGroup;

export interface SearchSpec {
  term: string;
  columns?: string[];
}

export interface SortSpec {
  column: string;
  dir: SortDir;
  nulls?: NullsOrder;
}

export type KeysetCursor = Array<string | number | boolean | null>;

export interface PaginationSpec {
  mode: PaginationMode;
  limit: number;
  offset?: number;
  cursor?: KeysetCursor | null;
  tieBreakerColumn?: string;
}

export interface ColumnInfo {
  name: string;
  duckDbType: string;
  physicalType: string | null;
  nullable: boolean;
}

export interface SnapshotSummary {
  id: string;
  name: string;
  rowCount: number;
  fileSizeBytes: number;
  numRowGroups: number;
  compression: string;
  compressionRatio: number;
  sortByColumns: string[];
  columns: ColumnInfo[];
  createdAt: string;
  expiresAt?: string | null;
}

export interface CreateSnapshotResponse extends SnapshotSummary {
  writeElapsedMs: number;
  rowsPerSecond: number;
}

export interface SnapshotJobStatus {
  jobId: string;
  name: string;
  targetRows: number;
  compression: string;
  status: 'PENDING' | 'RUNNING' | 'READY' | 'FAILED';
  snapshotId: string | null;
  snapshot: CreateSnapshotResponse | null;
  error: string | null;
  createdAt: string;
}

export interface HealthResponse {
  status: string;
  duckDbVersion: string;
  javaVersion: string;
  availableProcessors: number;
  snapshotCount: number;
}

export interface ListSnapshotsResponse {
  snapshots: SnapshotSummary[];
}

export interface CreateSnapshotRequest {
  name?: string;
  rowCount?: number;
  sortBy?: string[];
  rowGroupSize?: number;
  compression?: 'ZSTD' | 'SNAPPY' | 'LZ4';
}

export interface QuerySnapshotRequest {
  columns?: string[];
  search?: SearchSpec;
  filter?: FilterGroup;
  sort?: SortSpec[];
  pagination?: PaginationSpec;
  includeFilteredCount?: boolean;
  includeExplain?: boolean;
}

export type RowRecord = Record<string, string | number | boolean | null>;

export interface QuerySnapshotResponse {
  rows: RowRecord[];
  columns: string[];
  nextCursor: KeysetCursor | null;
  hasMore: boolean;
  totalUnfilteredRows: number;
  totalFilteredRows: number | null;
  elapsedMs: number;
  mode: PaginationMode;
  explainPlan?: string | null;
}

export type MetricAgg = 'COUNT' | 'COUNT_DISTINCT' | 'SUM' | 'AVG' | 'MIN' | 'MAX';

export interface MetricSpec {
  column: string;
  agg: MetricAgg;
  alias?: string;
}

export interface GroupSnapshotRequest {
  search?: SearchSpec;
  filter?: FilterGroup;
  groupBy: string[];
  metrics: MetricSpec[];
  having?: FilterNode;
  sort?: SortSpec[];
  limit?: number;
}

export interface GroupMetricMeta {
  column: string;
  agg: MetricAgg;
  alias: string;
}

export interface GroupSnapshotResponse {
  buckets: RowRecord[];
  groupBy: string[];
  metrics: GroupMetricMeta[];
  totalGroups: number;
  elapsedMs: number;
}

export interface FacetsRequest {
  column: string;
  search?: SearchSpec;
  filter?: FilterGroup;
  limit?: number;
}

export interface FacetValueCount {
  value: string | number | boolean | null;
  count: number;
}

export interface FacetsResponse {
  column: string;
  facets: FacetValueCount[];
  elapsedMs: number;
}

export interface ColumnMetaDto {
  fileName: string | null;
  name: string;
  physicalType: string | null;
  repetitionType: string | null;
  numChildren: number;
  convertedType: string | null;
  logicalType: string | null;
  duckDbType: string | null;
  scale: number | null;
  precision: number | null;
  fieldId: number | null;
  columnId: number | null;
}

export interface RowGroupStatsDto {
  fileName: string | null;
  rowGroupId: number;
  rowGroupNumRows: number;
  rowGroupNumColumns: number;
  rowGroupBytes: number;
  columnId: number;
  pathInSchema: string;
  physicalType: string | null;
  compression: string | null;
  encodings: string | null;
  numValues: number;
  totalCompressedSize: number;
  totalUncompressedSize: number;
  nullCount: number | null;
  distinctCount: number | null;
  minValue: string | null;
  maxValue: string | null;
  minIsExact: boolean | null;
  maxIsExact: boolean | null;
}

export interface ParquetOverviewDto {
  filePath: string;
  fileSizeBytes: number;
  numRows: number;
  numRowGroups: number;
  numColumns: number;
  createdBy: string | null;
  formatVersion: number;
  totalCompressedBytes: number;
  totalUncompressedBytes: number;
  compressionRatio: number;
}

export interface SnapshotMetadataResponse {
  overview: ParquetOverviewDto;
  schema: ColumnMetaDto[];
  rowGroups: RowGroupStatsDto[];
}

export type ExportFormat =
  | 'XLSX'
  | 'XLSX_DUCKDB'
  | 'CSV'
  | 'CSV_TURKISH_EXCEL'
  | 'CSV_GZIP'
  | 'PARQUET_ZSTD'
  | 'NDJSON';

export interface ExportRequest {
  columns?: string[];
  search?: SearchSpec;
  filter?: FilterGroup;
  sort?: SortSpec[];
  format: ExportFormat;
  sheetName?: string;
  autoSplitSheets?: boolean;
  filename?: string;
}

export type ExportJobState = 'PENDING' | 'RUNNING' | 'READY' | 'FAILED';

export interface ExportJobStatus {
  jobId: string;
  snapshotId: string;
  format: ExportFormat;
  filename: string;
  status: ExportJobState;
  rowCount: number;
  bytesWritten: number;
  elapsedMs: number;
  error: string | null;
  downloadUrl: string | null;
  createdAt: string;
  expiresAt?: string | null;
}

export interface ListExportJobsResponse {
  jobs: ExportJobStatus[];
}

export interface ApiErrorPayload {
  error: string;
  message: string;
}

export type ActiveWorkspaceTab = 'grid' | 'group' | 'metadata';
