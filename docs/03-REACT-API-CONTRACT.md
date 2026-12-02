# 03 — React 19 Workbench ↔ Java REST API Sözleşmesi

Bu doküman, React arayüzü (`frontend/`, port `5173`) ile Java 25 HTTP API sunucusu (`ParquetApiServer`, port `8085`) arasındaki tam REST sözleşmesini ve performans kurallarını tanımlar.

---

## 1. İki Aşamalı İstek Yaşam Döngüsü

```mermaid
sequenceDiagram
    autonumber
    participant UI as React 19 Workbench (:5173)
    participant API as ParquetApiServer (:8085 / Virtual Threads)
    participant DUCK as DuckDB + Parquet

    Note over UI,DUCK: 1. Aşama: Snapshot Hazırlama (Açılışta veya Yeni Snapshot Butonuyla)
    UI->>API: GET /api/snapshots
    API-->>UI: 200 { snapshots: [orders-250k ...] }

    Note over UI,DUCK: 2. Aşama: Tüm Etkileşimler Snapshot Üzerinden (< 50 ms)
    UI->>API: POST /api/snapshots/{id}/query (columns, search, filter AST, sort, KEYSET cursor)
    API->>DUCK: SafeQueryBuilder (Allow-list) -> READ_PARQUET Top-N
    DUCK-->>API: Satırlar + nextCursor + (opsiyonel EXPLAIN)
    API-->>UI: 200 { rows, nextCursor, hasMore, totalUnfilteredRows, elapsedMs }

    UI->>API: POST /api/snapshots/{id}/facets ({ column, search, filter })
    API-->>UI: 200 { column, facets: [{ value, count }], elapsedMs }

    UI->>API: POST /api/snapshots/{id}/group ({ groupBy, metrics, search, filter })
    API-->>UI: 200 { buckets, totalGroups, elapsedMs }

    Note over UI,DUCK: 3. Aşama: Aktif Görünümün Export Edilmesi
    UI->>API: POST /api/snapshots/{id}/export/jobs (aynı AST + format=XLSX|CSV_GZIP|PARQUET_ZSTD)
    API-->>UI: 202 Accepted { jobId, status: "PENDING" }
    UI->>API: GET /api/exports/{jobId} -> READY { downloadUrl }
    UI->>API: GET /api/exports/{jobId}/download
```

---

## 2. Endpoint Referansı

| Metod & Yol | Amaç | Notlar |
| :--- | :--- | :--- |
| `GET /api/health` | Sunucu durumu | `duckDbVersion`, `javaVersion`, `availableProcessors`, `snapshotCount` |
| `GET /api/snapshots` | Mevcut snapshot listesi | Açılışta otomatik `orders-250k` (250K satır, ZSTD) hazır gelir |
| `POST /api/snapshots` | Yeni sentetik snapshot üret | `{ name, rowCount, sortBy, rowGroupSize, compression }` (`201 Created`) |
| `POST /api/snapshots/jobs` | Büyük snapshot üretimi (async) | `202 Accepted` → `GET /api/snapshots/jobs/{jobId}` ile polling |
| `POST /api/snapshots/upload` | Yerel dosya yükle (`.parquet`/`.xlsx`/`.csv`) | Ham ikili gövde (`<= 100 MB`) + `X-File-Name`, opsiyonel `X-Snapshot-Name`, `X-Sheet-Name` |
| `DELETE /api/snapshots/{id}` | Snapshot sil | `204 No Content` |
| `POST /api/snapshots/{id}/query` | Filtre + Arama + Sırala + Sayfala | Projection pushdown + `KEYSET`/`OFFSET` + opsiyonel `EXPLAIN` |
| `POST /api/snapshots/{id}/group` | Gruplama, Agregasyon ve `HAVING` | `COUNT`, `COUNT_DISTINCT`, `SUM`, `AVG`, `MIN`, `MAX` + `having` AST + Drill-Down |
| `POST /api/snapshots/{id}/facets` | Sütun değer dağılımları | Filter dropdown'u açıldığında lazy çağrılır |
| `GET /api/snapshots/{id}/metadata` | Parquet iç yapısı | `overview`, `parquet_schema` ve satır grubu `zone-map` min/max istatistikleri |
| `POST /api/snapshots/{id}/export` | Doğrudan O(1)-RAM indirme | `XLSX`, `XLSX_DUCKDB`, `CSV`, `CSV_TURKISH_EXCEL`, `CSV_GZIP`, `PARQUET_ZSTD`, `NDJSON` |
| `POST /api/snapshots/{id}/export/jobs` | Arka plan export işi | `202 Accepted` → `GET /api/exports/{jobId}` → `/download` |

---

## 3. JSON Gövde Örnekleri

### `POST /api/snapshots/{id}/query`
```json
{
  "columns": ["id", "created_at", "customer_name", "status", "amount"],
  "search": { "term": "Çağrı", "columns": ["customer_name", "tenant_id"] },
  "filter": {
    "operator": "AND",
    "children": [
      { "column": "status", "op": "IN", "values": ["PAID", "DELIVERED"] },
      { "column": "amount", "op": "BETWEEN", "values": [500, 5000] }
    ]
  },
  "sort": [
    { "column": "created_at", "dir": "DESC", "nulls": "NULLS_LAST" },
    { "column": "id", "dir": "ASC", "nulls": "NULLS_LAST" }
  ],
  "pagination": {
    "mode": "KEYSET",
    "limit": 50,
    "offset": 0,
    "cursor": null,
    "tieBreakerColumn": "id"
  },
  "includeFilteredCount": true,
  "includeExplain": false
}
```

### `POST /api/snapshots/{id}/group`
```json
{
  "search": { "term": "Çağrı", "columns": ["customer_name"] },
  "filter": { "operator": "AND", "children": [] },
  "groupBy": ["region", "status"],
  "metrics": [
    { "column": "id", "agg": "COUNT", "alias": "order_count" },
    { "column": "amount", "agg": "SUM", "alias": "total_amount" },
    { "column": "amount", "agg": "AVG", "alias": "avg_amount" }
  ],
  "having": {
    "operator": "AND",
    "children": [
      { "column": "order_count", "op": "GTE", "values": [10] }
    ]
  },
  "sort": [{ "column": "total_amount", "dir": "DESC" }],
  "limit": 100
}
```

---

## 4. React İstemci Performans Kuralları

1. **Debounce + `AbortController`:** Global arama kutusu `250 ms` debounce edilir; her yeni istekte önceki `fetch(..., { signal })` iptal edilir (`useSnapshotGrid.ts`).
2. **İmleç Sıfırlama:** `filter`, `search`, `sort` veya `pageSize` değiştiğinde `cursorStack` ve `offset` otomatik başa alınır.
3. **Projection Pushdown:** Yalnız kullanıcı tarafından açık olan sütunlar (`visibleColumns`) `columns` dizisinde gönderilir; kapalı sütunlar Parquet'ten hiç okunmaz.
4. **Sanallaştırma (`@tanstack/react-virtual`):** Yalnız ekranda görünen satırlar DOM'a basılır.
5. **Büyük Exportlarda Direct Download:** `202` async job tamamlanınca tarayıcıya `res.blob()` ile RAM yüklemek yerine doğrudan `<a href={downloadUrl} download>` akışı kullanılır.
