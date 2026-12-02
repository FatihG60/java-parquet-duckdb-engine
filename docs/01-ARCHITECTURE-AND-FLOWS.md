# 01 — Sistem Mimarisi ve Uçtan Uca Veri Akışları

Bu doküman, `java-parquet-duckdb-engine` projesinin **depolama, yazma, sorgulama, önbellekleme ve dışa aktarım** mimarisini tüm akış diyagramlarıyla birlikte açıklar.

---

## 1. Genel Sistem Mimarisi

```mermaid
flowchart TB
    subgraph SRC["1. Veri Kaynakları"]
        DB["RDBMS (PostgreSQL / Oracle / MSSQL / MySQL / SQLite)"]
        JVM["Java Stream&lt;OrderRecord&gt; / Iterator"]
        FILE["CSV / JSON / XLSX (fastexcel-reader)"]
    end

    subgraph WRITE["2. Yazma ve Snapshot Yaşam Döngüsü"]
        W1["DirectSqlParquetWriter (ATTACH + COPY)"]
        W2["DuckDbAppenderParquetWriter (TEMP TABLE + COPY)"]
        W3["JdbcDatabaseStreamingWriter (Path 2 &amp; Path 3 Chunked)"]
        W4["ExcelParquetWriter (Çevrimdışı XLSX -&gt; Parquet)"]
        SLM["SnapshotLifecycleManager (SHA-256 + Single-Flight + TTL)"]
    end

    subgraph STORE["3. Kolon Bazlı Depolama"]
        PQ[("Apache Parquet (ZSTD L3, RG=250K, Sıralı Zone-Map)")]
        HIVE[("Hive Bölümleme (tenant_id=.../part-*.parquet)")]
    end

    subgraph ENGINE["4. DuckDB v2.0.1 C++ Çekirdeği"]
        MGR["DuckDbConnectionManager (Buffer Pool + Spill Dir)"]
        DUP["openSession() -&gt; rootConnection.duplicate()"]
        SQL["SafeQueryBuilder (Allow-list + Parameterized ?)"]
        MGR --> DUP
    end

    subgraph READ["5. Okuma, Gruplama ve Export"]
        PREV["ParquetPreviewReader (Top-N, Keyset/Offset, Facets)"]
        GRP["ParquetGroupReader (GROUP BY + SUM/COUNT/AVG/MIN/MAX)"]
        META["ParquetMetadataInspector (&lt;1 ms Footer + Zone-Map + EXPLAIN)"]
        EXP["StreamingParquetExporter (Parquet, CSV+BOM, CSV.GZ, NDJSON, XLSX)"]
    end

    subgraph UI["6. React 19 + Java HTTP (:8085 / :5173)"]
        API["ParquetApiServer (JDK 25 Virtual Threads)"]
        REACT["React 19 Workbench (TanStack Table + Virtual + Query)"]
        REACT <--> API
    end

    DB --> W1
    DB --> W3
    JVM --> W2
    FILE --> W1
    FILE --> W4
    W1 --> PQ
    W2 --> PQ
    W3 --> PQ
    W3 --> HIVE
    W4 --> PQ
    SLM --> W1

    PQ --> DUP
    HIVE --> DUP
    SQL --> DUP
    DUP --> PREV
    DUP --> GRP
    DUP --> META
    DUP --> EXP

    API --> SLM
    API --> PREV
    API --> GRP
    API --> META
    API --> EXP
```

---

## 2. Güvenli Atomik Yazma ve Single-Flight Snapshot Akışı

Aynı raporu aynı parametrelerle aynı anda isteyen kullanıcıların veritabanını iki kez yormasını önlemek için **Single-Flight** tekilleştirme ve `.tmp` → `ATOMIC_MOVE` protokolü uygulanır.

```mermaid
sequenceDiagram
    autonumber
    participant C1 as Kullanıcı 1 (React)
    participant C2 as Kullanıcı 2 (React)
    participant SLM as SnapshotLifecycleManager
    participant DB as Kaynak DB / DuckDB
    participant FS as Disk / NVMe

    C1->>SLM: getOrCreateSnapshot(querySql, params, opts, ttl)
    SLM->>SLM: cacheKey = SHA-256(sql + params + opts)
    SLM-->>SLM: Manifest geçerli mi? (Hayır -> CompletableFuture kaydet)
    C2->>SLM: Aynı querySql + params ile istek
    SLM-->>C2: Aynı CompletableFuture üzerinde bekle (DB'ye gitme!)
    SLM->>DB: Tek sorgu / Appender akışı
    DB->>FS: .snapshot.tmp.parquet (ZSTD L3, ORDER BY)
    FS->>FS: Files.move(.tmp, final.parquet, ATOMIC_MOVE)
    SLM->>FS: .manifest.json atomik yaz
    SLM-->>C1: SnapshotManifest (READY)
    SLM-->>C2: Aynı SnapshotManifest (READY)
```

---

## 3. Zone-Map Satır Grubu Budaması ve Keyset Sayfalama Akışı

Veri `(created_at, tenant_id)` sırasıyla `ROW_GROUP_SIZE = 250_000` olarak yazıldığında her row-group kendi `min`/`max` zaman aralığını altbilgide (footer) taşır:

```mermaid
flowchart LR
    Q["WHERE created_at BETWEEN '2025-06-15' AND '2025-06-18'"] --> PLAN["DuckDB READ_PARQUET Filter Pushdown"]
    PLAN --> RG0["RG#0 (2024-01..2024-07) -> ATLANDI"]
    PLAN --> RG1["RG#1 (2024-07..2025-01) -> ATLANDI"]
    PLAN --> RG2["RG#2 (2025-01..2025-07) -> OKUNDU (Yalnız 2 kolon)"]
    PLAN --> RG3["RG#3 (2025-07..2025-12) -> ATLANDI"]
```

- **Altbilgi Satır Sayımı (`parquet_file_metadata`):** Veri bloklarını hiç açmadan `~1 ms` içinde toplam satır sayısını döndürür (`1M`, `10M` ve `20M` satırda sabit O(1)).
- **Keyset Cursor vs Offset:** `20.000.000` satırda `@4.899.463` konumuna atlarken `OFFSET` **1.010 ms** sürerken `KEYSET` imleci **136 ms**'de (**7.4x** daha hızlı) sonuç döndürür.

---

## 4. Ölçekleme Özeti (Doğrulanmış Gerçek Ölçümler)

| Metrik | 1.000.000 Satır | 10.000.000 Satır | 20.000.000 Satır |
| :--- | :--- | :--- | :--- |
| **Sıralı Yazım (`ZSTD L3`, `RG=250K`)** | `2.111 ms` (`28.71 MB`) | `20.805 ms` (`282.43 MB`) | `42.765 ms` (`562.51 MB`) |
| **JVM Heap (yazım / export sonrası)** | — | `48 MB` / `143 MB` | `24 MB` / `166 MB` |
| **Footer Satır Sayımı** | `0.947 ms` min | `1.129 ms` min | `1.020 ms` min |
| **Derin Sayfalama (`Offset` vs `Keyset`)** | `56 ms` vs `38 ms` | `502 ms` vs `87 ms` | `1.010 ms` vs `136 ms` |
| **Dar 3 Günlük Tarih Penceresi (Sıralı vs Sırasız)** | `29 ms` vs `31 ms` | `36 ms` vs `104 ms` | `37 ms` vs `168 ms` |
| **`.xlsx` Export (`fastexcel` / `DuckDB native`)** | `286 ms` / `262 ms` (`37.4K` satır) | `1.777 ms` / `2.448 ms` (`376.3K` satır) | `3.327 ms` / `4.521 ms` (`751.3K` satır) |
