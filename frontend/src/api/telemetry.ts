import { useSyncExternalStore } from 'react';

export interface TelemetryEntry {
  id: string;
  timestamp: string;
  method: string;
  url: string;
  requestBody: unknown;
  responseBody: unknown;
  status: number | null;
  elapsedMs: number;
  aborted: boolean;
  error?: string;
}

const MAX_ENTRIES = 60;
let entries: TelemetryEntry[] = [];
const listeners = new Set<() => void>();

function notify(): void {
  for (const listener of listeners) {
    listener();
  }
}

export function recordTelemetry(entry: Omit<TelemetryEntry, 'id' | 'timestamp'>): TelemetryEntry {
  const full: TelemetryEntry = {
    ...entry,
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    timestamp: new Date().toISOString(),
  };
  entries = [full, ...entries].slice(0, MAX_ENTRIES);
  notify();
  return full;
}

export function clearTelemetry(): void {
  entries = [];
  notify();
}

export function getTelemetrySnapshot(): TelemetryEntry[] {
  return entries;
}

export function subscribeTelemetry(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function useTelemetry(): {
  entries: TelemetryEntry[];
  clear: () => void;
} {
  const snapshot = useSyncExternalStore(
    subscribeTelemetry,
    getTelemetrySnapshot,
    getTelemetrySnapshot
  );
  return {
    entries: snapshot,
    clear: clearTelemetry,
  };
}
