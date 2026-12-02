import { recordTelemetry } from './telemetry.ts';
import type {
  ApiErrorPayload,
  CreateSnapshotRequest,
  CreateSnapshotResponse,
  ExportJobStatus,
  ExportRequest,
  FacetsRequest,
  FacetsResponse,
  GroupSnapshotRequest,
  GroupSnapshotResponse,
  HealthResponse,
  ListExportJobsResponse,
  ListSnapshotsResponse,
  QuerySnapshotRequest,
  QuerySnapshotResponse,
  SnapshotJobStatus,
  SnapshotMetadataResponse,
} from './types.ts';

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

function isAbortError(err: unknown): boolean {
  return (
    (err instanceof DOMException && err.name === 'AbortError') ||
    (err instanceof Error && err.name === 'AbortError')
  );
}

async function requestJson<T>(
  method: string,
  url: string,
  body?: unknown,
  signal?: AbortSignal
): Promise<T> {
  const start = performance.now();
  const hasBody = body !== undefined;

  try {
    const response = await fetch(url, {
      method,
      headers: hasBody ? { 'Content-Type': 'application/json' } : undefined,
      body: hasBody ? JSON.stringify(body) : undefined,
      signal,
    });

    const elapsedMs = Math.round(performance.now() - start);
    const text = response.status === 204 ? '' : await response.text();
    let parsed: unknown = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }

    if (!response.ok) {
      const errPayload = parsed as Partial<ApiErrorPayload> | null;
      const code = errPayload?.error ?? `HTTP_${response.status}`;
      const message = errPayload?.message ?? (typeof parsed === 'string' && parsed ? parsed : response.statusText);
      recordTelemetry({
        method,
        url,
        requestBody: body ?? null,
        responseBody: parsed,
        status: response.status,
        elapsedMs,
        aborted: false,
        error: message,
      });
      throw new ApiError(response.status, code, message);
    }

    recordTelemetry({
      method,
      url,
      requestBody: body ?? null,
      responseBody: summarizeTelemetryPayload(url, parsed),
      status: response.status,
      elapsedMs,
      aborted: false,
    });

    return parsed as T;
  } catch (err) {
    const elapsedMs = Math.round(performance.now() - start);
    if (isAbortError(err)) {
      recordTelemetry({
        method,
        url,
        requestBody: body ?? null,
        responseBody: null,
        status: null,
        elapsedMs,
        aborted: true,
        error: 'İstek iptal edildi (AbortSignal)',
      });
      throw err;
    }
    if (err instanceof ApiError) {
      throw err;
    }
    const message = err instanceof Error ? err.message : 'Bilinmeyen ağ hatası';
    recordTelemetry({
      method,
      url,
      requestBody: body ?? null,
      responseBody: null,
      status: null,
      elapsedMs,
      aborted: false,
      error: message,
    });
    throw new ApiError(0, 'NETWORK_ERROR', message);
  }
}

function summarizeTelemetryPayload(url: string, parsed: unknown): unknown {
  if (!parsed || typeof parsed !== 'object') {
    return parsed;
  }
  const obj = parsed as Record<string, unknown>;
  if (url.endsWith('/query') && Array.isArray(obj.rows)) {
    return {
      ...obj,
      rows: `[${obj.rows.length} satır (önizleme için ilk 2 satır)]`,
      sampleRows: obj.rows.slice(0, 2),
    };
  }
  return parsed;
}

export interface DirectExportResult {
  filename: string;
  exportedRows: number | null;
  exportMs: number | null;
  byteLength: number;
}

function extractFilenameFromDisposition(header: string | null, fallback: string): string {
  if (!header) return fallback;
  const utf8Match = header.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match?.[1]) {
    try {
      return decodeURIComponent(utf8Match[1]);
    } catch {
      return utf8Match[1];
    }
  }
  const plainMatch = header.match(/filename="?([^";]+)"?/i);
  return plainMatch?.[1] ?? fallback;
}

export async function downloadDirectExport(
  snapshotId: string,
  payload: ExportRequest,
  signal?: AbortSignal
): Promise<DirectExportResult> {
  const url = `/api/snapshots/${encodeURIComponent(snapshotId)}/export`;
  const start = performance.now();

  try {
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal,
    });

    const elapsedMs = Math.round(performance.now() - start);
    if (!response.ok) {
      const text = await response.text();
      let errMsg = response.statusText;
      try {
        const parsed = JSON.parse(text) as Partial<ApiErrorPayload>;
        errMsg = parsed.message ?? errMsg;
      } catch {
        if (text) errMsg = text;
      }
      recordTelemetry({
        method: 'POST',
        url,
        requestBody: payload,
        responseBody: { error: errMsg },
        status: response.status,
        elapsedMs,
        aborted: false,
        error: errMsg,
      });
      throw new ApiError(response.status, `HTTP_${response.status}`, errMsg);
    }

    const blob = await response.blob();
    const fallbackExt = payload.format.toLowerCase().includes('xlsx')
      ? 'xlsx'
      : payload.format === 'CSV_GZIP'
        ? 'csv.gz'
        : payload.format === 'PARQUET_ZSTD'
          ? 'parquet'
          : payload.format === 'NDJSON'
            ? 'ndjson'
            : 'csv';
    const filename = extractFilenameFromDisposition(
      response.headers.get('Content-Disposition'),
      payload.filename || `export.${fallbackExt}`
    );
    const rowsHeader = response.headers.get('X-Export-Rows');
    const msHeader = response.headers.get('X-Export-Ms');
    const exportedRows = rowsHeader ? Number(rowsHeader) : null;
    const exportMs = msHeader ? Number(msHeader) : null;

    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    link.remove();
    window.setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);

    recordTelemetry({
      method: 'POST',
      url,
      requestBody: payload,
      responseBody: {
        streamedBlob: true,
        filename,
        byteLength: blob.size,
        exportedRows,
        exportMs,
      },
      status: response.status,
      elapsedMs,
      aborted: false,
    });

    return {
      filename,
      exportedRows: Number.isFinite(exportedRows) ? exportedRows : null,
      exportMs: Number.isFinite(exportMs) ? exportMs : null,
      byteLength: blob.size,
    };
  } catch (err) {
    const elapsedMs = Math.round(performance.now() - start);
    if (isAbortError(err)) {
      recordTelemetry({
        method: 'POST',
        url,
        requestBody: payload,
        responseBody: null,
        status: null,
        elapsedMs,
        aborted: true,
        error: 'Dışa aktarım iptal edildi',
      });
    }
    throw err;
  }
}

export const apiClient = {
  getHealth(signal?: AbortSignal): Promise<HealthResponse> {
    return requestJson<HealthResponse>('GET', '/api/health', undefined, signal);
  },

  listSnapshots(signal?: AbortSignal): Promise<ListSnapshotsResponse> {
    return requestJson<ListSnapshotsResponse>('GET', '/api/snapshots', undefined, signal);
  },

  createSnapshot(
    req: CreateSnapshotRequest,
    signal?: AbortSignal
  ): Promise<CreateSnapshotResponse> {
    return requestJson<CreateSnapshotResponse>('POST', '/api/snapshots', req, signal);
  },

  createSnapshotJob(
    req: CreateSnapshotRequest,
    signal?: AbortSignal
  ): Promise<SnapshotJobStatus> {
    return requestJson<SnapshotJobStatus>('POST', '/api/snapshots/jobs', req, signal);
  },

  getSnapshotJob(jobId: string, signal?: AbortSignal): Promise<SnapshotJobStatus> {
    return requestJson<SnapshotJobStatus>(
      'GET',
      `/api/snapshots/jobs/${encodeURIComponent(jobId)}`,
      undefined,
      signal
    );
  },

  async uploadSnapshotFile(
    file: File,
    options?: { name?: string; sheetName?: string },
    signal?: AbortSignal
  ): Promise<CreateSnapshotResponse> {
    const url = '/api/snapshots/upload';
    const start = performance.now();
    const headers: Record<string, string> = {
      'Content-Type': 'application/octet-stream',
      'X-File-Name': encodeURIComponent(file.name),
    };
    if (options?.name?.trim()) {
      headers['X-Snapshot-Name'] = encodeURIComponent(options.name.trim());
    }
    if (options?.sheetName?.trim()) {
      headers['X-Sheet-Name'] = encodeURIComponent(options.sheetName.trim());
    }

    try {
      const response = await fetch(url, {
        method: 'POST',
        headers,
        body: file,
        signal,
      });
      const elapsedMs = Math.round(performance.now() - start);
      const text = await response.text();
      let parsed: unknown = null;
      if (text.length > 0) {
        try {
          parsed = JSON.parse(text);
        } catch {
          parsed = text;
        }
      }
      if (!response.ok) {
        const errPayload = parsed as Partial<ApiErrorPayload> | null;
        const code = errPayload?.error ?? `HTTP_${response.status}`;
        const message = errPayload?.message ?? (typeof parsed === 'string' && parsed ? parsed : response.statusText);
        recordTelemetry({
          method: 'POST',
          url,
          requestBody: { filename: file.name, bytes: file.size, ...options },
          responseBody: parsed,
          status: response.status,
          elapsedMs,
          aborted: false,
          error: message,
        });
        throw new ApiError(response.status, code, message);
      }
      recordTelemetry({
        method: 'POST',
        url,
        requestBody: { filename: file.name, bytes: file.size, ...options },
        responseBody: parsed,
        status: response.status,
        elapsedMs,
        aborted: false,
      });
      return parsed as CreateSnapshotResponse;
    } catch (err) {
      if (err instanceof ApiError) {
        throw err;
      }
      const message = err instanceof Error ? err.message : 'Dosya yükleme hatası';
      throw new ApiError(0, 'UPLOAD_ERROR', message);
    }
  },

  deleteSnapshot(snapshotId: string, signal?: AbortSignal): Promise<void> {
    return requestJson<void>(
      'DELETE',
      `/api/snapshots/${encodeURIComponent(snapshotId)}`,
      undefined,
      signal
    );
  },

  querySnapshot(
    snapshotId: string,
    req: QuerySnapshotRequest,
    signal?: AbortSignal
  ): Promise<QuerySnapshotResponse> {
    return requestJson<QuerySnapshotResponse>(
      'POST',
      `/api/snapshots/${encodeURIComponent(snapshotId)}/query`,
      req,
      signal
    );
  },

  groupSnapshot(
    snapshotId: string,
    req: GroupSnapshotRequest,
    signal?: AbortSignal
  ): Promise<GroupSnapshotResponse> {
    return requestJson<GroupSnapshotResponse>(
      'POST',
      `/api/snapshots/${encodeURIComponent(snapshotId)}/group`,
      req,
      signal
    );
  },

  getFacets(
    snapshotId: string,
    req: FacetsRequest,
    signal?: AbortSignal
  ): Promise<FacetsResponse> {
    return requestJson<FacetsResponse>(
      'POST',
      `/api/snapshots/${encodeURIComponent(snapshotId)}/facets`,
      req,
      signal
    );
  },

  getMetadata(
    snapshotId: string,
    signal?: AbortSignal
  ): Promise<SnapshotMetadataResponse> {
    return requestJson<SnapshotMetadataResponse>(
      'GET',
      `/api/snapshots/${encodeURIComponent(snapshotId)}/metadata`,
      undefined,
      signal
    );
  },

  downloadDirectExport,

  createExportJob(
    snapshotId: string,
    req: ExportRequest,
    signal?: AbortSignal
  ): Promise<ExportJobStatus> {
    return requestJson<ExportJobStatus>(
      'POST',
      `/api/snapshots/${encodeURIComponent(snapshotId)}/export/jobs`,
      req,
      signal
    );
  },

  listExportJobs(signal?: AbortSignal): Promise<ListExportJobsResponse> {
    return requestJson<ListExportJobsResponse>('GET', '/api/exports', undefined, signal);
  },

  getExportJob(jobId: string, signal?: AbortSignal): Promise<ExportJobStatus> {
    return requestJson<ExportJobStatus>(
      'GET',
      `/api/exports/${encodeURIComponent(jobId)}`,
      undefined,
      signal
    );
  },
};
