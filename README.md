# Java Parquet + DuckDB Motoru (`java-parquet-duckdb-engine`)

**Oracle JDK 25 (saf Java 25 bytecode hedefi) ve DuckDB JDBC `2.0.1.0` (motor `v2.0.1`) üzerinde çalışan; yüksek verimli Apache Parquet yazma (4 ayrı yol), SQL enjeksiyonuna karşı korumalı filtreleme/sıralama/sayfalama, alt-milisaniye footer/zone-map inceleme, TTL + tek-uçuşlu (single-flight) anlık görüntü önbellekleme ve O(1) RAM akışlı dışa aktarım motoru.**

---

## İçindekiler

- [Mimari Dokümanlar (`docs/`)](#-mimari-dokümanlar-docs)
- [Mimari Genel Bakış](#-mimari-genel-bakış)
- [Paket ve Sınıf Yapısı](#-paket-ve-sınıf-yapısı)
- [Derin Teknik Tasarım Kararları ve Kritik Bulgular](#-derin-teknik-tasarım-kararları-ve-kritik-bulgular)
- [Hızlı Kullanım Örnekleri](#-hızlı-kullanım-örnekleri)
- [Gereksinimler ve Çalıştırma Komutları (Windows + JDK 25)](#-gereksinimler-ve-çalıştırma-komutları-windows--jdk-25)
- [Full-Stack React Workbench ve Java REST API](#-full-stack-react-workbench-ve-java-rest-api)
- [1.000.000 Satırlık Doğrulanmış Benchmark ve Test Sonuçları](#-1000000-satırlık-doğrulanmış-benchmark-ve-test-sonuçları)

---

## 📚 Mimari Dokümanlar (`docs/`)

Tüm mimari akış diyagramları, veritabanı akış rehberi ve React API sözleşmesi `docs/` klasöründe tutulur:

- [01 — Sistem Mimarisi ve Uçtan Uca Veri Akışları](docs/01-ARCHITECTURE-AND-FLOWS.md) (Yazma/okuma/önbellekleme mimarisi, Single-Flight snapshot sekansı, Zone-Map budaması ve 1M/10M/20M ölçümleri)
- [02 — Veritabanı Sorgu Sonucunu Java'da Parquet'e Yazma Rehberi](docs/02-DATABASE-TO-PARQUET-GUIDE.md) (Yol 1 `ATTACH`, Yol 2 Streaming JDBC, Yol 3 `50M+` Chunked akış + PG/Oracle/MySQL/MSSQL sürücü kuralları)
- [03 — React 19 Workbench ↔ Java REST API Sözleşmesi](docs/03-REACT-API-CONTRACT.md) (Endpoint referansı, JSON AST gövdeleri, `AbortController`/Keyset kuralları)

---

## 🏛️ Mimari Genel Bakış

Motor, Java tarafında ağır nesne tahsisinden kaçınarak **DuckDB'nin vektörel C++ yürütme motorunu** gömülü bir analitik çekirdek olarak kullanır. Tek bir kök `DuckDBConnection` üzerinden ayarlanan bellek havuzu, nesne önbelleği ve Parquet metaveri önbelleği, her iş parçacığı veya oturum için `DuckDBConnection.duplicate()` aracılığıyla paylaşılır.

```mermaid
flowchart LR
    subgraph APP["Java 21/25 Uygulama Katmanı"]
        A1["Path A1: Stream&lt;OrderRecord&gt; / Iterator"]
        A2["Path A2: JDBC ResultSet (SQLite vb.)"]
        B["Path B: Chunked / Out-of-Core / Hive"]
        C["Path C: Direct SQL / CSV / JSON / SQLite"]
        SL["SnapshotLifecycleManager (SHA-256 + TTL)"]
        Q["SafeQueryBuilder + ParquetPreviewReader"]
        E["StreamingParquetExporter"]
    end

    subgraph CORE["DuckDbConnectionManager"]
        ROOT["Kök DuckDBConnection (Buffer Pool + Object/Metadata Cache)"]
        SESS["openSession() → rootConnection.duplicate()"]
        ROOT --> SESS
    end

    subgraph DUCK["DuckDB v2.0.1 C++ Vektörel Motor"]
        APPENDER["DuckDBAppender → TEMP TABLE"]
        COPY["COPY (...) TO .tmp → Atomic Move"]
        META["parquet_file_metadata / parquet_schema / parquet_metadata"]
        PRUNE["READ_PARQUET + Zone-Map / Projection Pushdown"]
    end

    A1 --> SESS
    A2 --> SESS
    B --> SESS
    C --> SESS
    SL --> C
    SESS --> APPENDER --> COPY
    Q --> SESS --> META
    SESS --> PRUNE
    E --> SESS
```

---

## 📦 Paket ve Sınıf Yapısı

### 1. `config/` — Motor Konfigürasyonu ve Oturum Yönetimi
| Sınıf | Sorumluluk |
| :--- | :--- |
| `DuckDbEngineConfig` | Değişmez (immutable `record` + `Builder`) motor konfigürasyonu: `threads`, `memoryLimit` (varsayılan `"2GB"`), `tempDirectory` (disk spill dizini), `maxTempDirectorySize`, `preserveInsertionOrder`, `enableObjectCache`, `parquetMetadataCache`, `databaseUrl`. Ayrıca Windows uyumlu güvenli SQL yol yardımcıları (`toDuckDbSqlPath`, `toDuckDbSqlLiteral`, `toDuckDbSqlPathLiteral`, `escapeSqlStringContent`) içerir. |
| `DuckDbConnectionManager` | `AutoCloseable` kök bağlantı yöneticisi. `SET threads`, `memory_limit`, `temp_directory`, `max_temp_directory_size`, `preserve_insertion_order`, `enable_object_cache` ve `parquet_metadata_cache` ayarlarını uygular; `ReentrantLock` (`lifecycleLock`) korumalı `openSession()` ile `rootConnection.duplicate()` döndürür. |

### 2. `model/` — Kanonik Şema ve Metaveri Modelleri
| Sınıf | Sorumluluk |
| :--- | :--- |
| `OrderRecord` | 13 alanlı değişmez domain kaydı (`id`, `eventId`, `tenantId`, `status`, `region`, `customerName` [nullable, UTF-8 Türkçe], `amount` [`DECIMAL(18,4)`], `discountRate` [nullable], `itemCount`, `priority`, `createdAt`, `orderDate`, `metadataJson` [nullable]). Kanonik `COLUMN_NAMES`, `ALLOWED_COLUMNS`, `COLUMN_TYPES`, `DUCKDB_COLUMNS_DDL` ve `createTempTableDdl(...)` sabitlerini sağlar. |
| `ColumnMeta` | `parquet_schema(...)` çıktısını temsil eder (`fileName`, `name`, `physicalType`, `repetitionType`, `numChildren`, `convertedType`, `logicalType`, `duckDbType`, `scale`, `precision`, `fieldId`, `columnId`). |
| `RowGroupStats` | `parquet_metadata(...)` satır grubu istatistikleri (`rowGroupId`, `rowGroupNumRows`, `totalCompressedSize`, `totalUncompressedSize`, `nullCount`, `distinctCount`, `minValue`, `maxValue`, `minIsExact`, `maxIsExact`, `compressionRatio()`). |
| `ParquetFileOverview` | Dosya düzeyi özet (`parquet_file_metadata` + şema + satır grubu istatistikleri + `compressionRatio()`). |
| `SnapshotManifest` | Jackson `JavaTimeModule` ile `*.manifest.json` olarak serileştirilen snapshot bildirimi (`cacheKey`, `queryHash`, `parquetPath`, `rowCount`, `fileSizeBytes`, `compression`, `createdAt`, `expiresAt`, `ttlSeconds`, `sha256Checksum`, `metadata`) + akışlı `sha256File(Path)` yardımcısı. |

### 3. `write/` — 4 Farklı Yüksek Hızlı Parquet Yazma Yolu + Snapshot Yaşam Döngüsü
| Sınıf | Sorumluluk |
| :--- | :--- |
| `ParquetWriteOptions` | `CompressionCodec` (`ZSTD`, `SNAPPY`, `LZ4`, `GZIP`, `UNCOMPRESSED`), `zstdLevel` (varsayılan `3`), `rowGroupSize` (varsayılan `250_000`), `sortByColumns`, `partitionByColumns` (Hive `PARTITION_BY`), `chunkFlushSize` (varsayılan `100_000`), `overwrite`, `validateIdentifier`. |
| `WriteResult` | Yazma sonucu (`outputPath`, `partFiles`, `rowCount`, `totalBytes`, `elapsedMs`, `compression`, `rowsPerSecond()`). |
| `DuckDbAppenderParquetWriter` | **Path A1** (`writeStream(Stream\|Iterator<OrderRecord>, ...)`): Oturuma özel `TEMP TABLE` içine periyodik `flush()` ile yazar, `ORDER BY` uygular ve `.tmp` → hedef yola atomik taşır. **Path A2** (`writeFromJdbcResultSet(ResultSet, ...)`): `ResultSetMetaData` inceleyip dinamik DuckDB DDL oluşturur; tam yığın tamponlaması yapmadan `ResultSet` akışını doğrudan Parquet'e aktarır. |
| `ChunkedMultiFileParquetWriter` | **Path B** (Sınırlı RAM / Out-of-Core): `writeChunkedParts` ile her `chunkFlushSize` satırda bağımsız `part-00000.parquet` üretip `TEMP TABLE` düşürerek RAM'i sabit tutar; `writeOutOfCoreSorted` ile `read_parquet('.../part-*.parquet') ORDER BY ...` üzerinden disk destekli birleşik sıralama yapar; `writeHivePartitioned` ile `PARTITION_BY` dizin ağacı yazar. |
| `DirectSqlParquetWriter` | **Path C** (Zero-JVM-Hop): Java satır nesnesi tahsis etmeden doğrudan DuckDB içinde `writeFromSql` (parametreli `PreparedStatement`), `writeFromPostgres`, `writeFromMysql`, `writeFromSqlite` (`ATTACH ... READ_ONLY`), `writeFromCsv`, `writeFromJson`, `writeFromParquet` ve `writeFromXlsxNative` (`read_xlsx`) yürütür. |
| `JdbcDatabaseStreamingWriter` | **RDBMS → Parquet (Yol 2 & Yol 3):** PostgreSQL (`autoCommit=false` + `fetchSize`), Oracle, MySQL (`useCursorFetch`), MSSQL ve SQLite için sunucu imleçli akışla doğrudan `DuckDBAppender`'a yazar (`exportQueryToParquet`) veya `50M+` satırlar için parçalı/out-of-core merge-sort (`exportQueryToChunkedParquet`) yürütür. |
| `ExcelParquetWriter` | **Çevrimdışı `.xlsx → Parquet`:** `org.dhatim:fastexcel-reader` (`ReadableWorkbook` akışı) + `DuckDBAppender` ile sıfır ağ erişimiyle büyük `.xlsx` dosyalarını Parquet'e dönüştürür (512 satırlık bounded tip çıkarımı veya açık kolon tipleri). |
| `SnapshotLifecycleManager` | `(querySql, params, options)` üzerinden deterministik SHA-256 önbellek anahtarı üretir; `ConcurrentHashMap<String, CompletableFuture<SnapshotManifest>>` ile **single-flight** tekilleştirme yapar; atomik `*.manifest.json` yazar ve `evictExpired()` ile TTL temizliği sağlar. |

### 4. `query/`, `read/`, `export/` — Güvenli Sorgulama, Önizleme ve Akışlı Dışa Aktarım
| Paket / Sınıf | Sorumluluk |
| :--- | :--- |
| `query/FilterOp`, `FilterCondition`, `FilterGroup`, `FilterNode` | `EQ`, `NEQ`, `GT`, `GTE`, `LT`, `LTE`, `BETWEEN`, `IN`, `NOT_IN`, `CONTAINS`, `STARTS_WITH`, `IS_NULL`, `IS_NOT_NULL` operatörleri ve birleştirilebilir `AND` / `OR` düğüm ağacı. |
| `query/SortSpec`, `PageRequest` | Çoklu sütun sıralama (`ASC`/`DESC`, `NULLS_FIRST`/`NULLS_LAST`) + `OFFSET` ve `KEYSET` (`KeysetCursor`) sayfalama kipleri. |
| `query/SafeQueryBuilder` | Tüm projeksiyon, filtre, sıralama, tie-breaker ve facet sütunlarını `parquet_schema(...)` beyaz listesine (allow-list) karşı doğrular; bilinmeyen veya zararlı tanımlayıcıları `IllegalArgumentException` ile reddeder. Hem `PreparedStatement` (`?`) hem de `COPY` / `EXPLAIN` için tip-güvenli literal SQL üretir. |
| `read/ParquetMetadataInspector` | `fastTotalRowCount` (~1 ms footer okuması), `readSchema`, `readRowGroupStats`, `inspect` (`ParquetFileOverview`) ve `explainPlan` / `explainAnalyze`. |
| `read/ParquetPreviewReader`, `PreviewPage` | `openSession()` (`duplicate()`) ile eşzamanlı güvenli Top-N önizleme (`previewPage`, `previewOrderRecords`), `computeColumnFacets`, O(1)-RAM `streamFilteredRows` / `openRowStream`. Tek `.parquet` dosyaları ile glob/Hive dizinlerini (`hive_partitioning=true`) destekler. |
| `export/StreamingParquetExporter`, `ExportFormat`, `ExportOptions`, `ExportResult` | `exportToFile` (doğrudan `COPY (...) TO '.tmp'` + atomik yeniden adlandırma) ve `exportToOutputStream` (O(1) RAM: `BufferedWriter`, `GZIPOutputStream`, RFC 4180 CSV kaçışı, Türkçe Excel için opsiyonel UTF-8 BOM `0xEF 0xBB 0xBF`, NDJSON, **çevrimdışı `fastexcel` `XLSX` [otomatik çoklu sheet bölme dahil]**, **DuckDB native `XLSX_DUCKDB`** ve Excel `1.048.576` satır sınırı koruması). |

---

## 🔬 Derin Teknik Tasarım Kararları ve Kritik Bulgular

1. **`DuckDBAppender.append(BigDecimal)` Ölçek (Scale) Zorunluluğu:**
   - DuckDB JDBC `2.0.1.0` üzerinde `DECIMAL(18,4)` sütununa `scale != 4` olan bir `BigDecimal` (ör. `new BigDecimal("199.5")`) verildiğinde sürücü `SQLException: invalid decimal scale, expected: 4, actual: 1` hatası fırlatır.
   - Bu nedenle `OrderRecord` yapıcı metodu `amount` değerini otomatik olarak `setScale(4, RoundingMode.HALF_UP)` ile normalize eder; `DuckDbAppenderParquetWriter.writeFromJdbcResultSet` ise hedef sütun ölçeğine göre dinamik ölçekleme yapar.

2. **`DuckDBConnection.duplicate()` ve Paylaşılan Tampon Havuzu:**
   - `DuckDbConnectionManager`, kök bağlantıyı `lifecycleLock` ile koruyarak `openSession()` çağrılarında `rootConnection.duplicate()` döndürür.
   - Her oturum aynı bellek içi/dosya tabanlı DuckDB veritabanı örneğini (buffer pool, `enable_object_cache`, `parquet_metadata_cache`) paylaşırken kendi bağımsız işlem ve `TEMP TABLE` yalıtımına sahip olur.

3. **Zone-Map Satır Grubu Budaması (Row-Group Pruning):**
   - Veriler `(created_at, tenant_id)` sırasıyla `ROW_GROUP_SIZE = 250_000` ve `ZSTD` seviye 3 ile yazıldığında, her satır grubunun (`RG#0..RG#3`) `parquet_metadata` içindeki `stats_min_value` / `stats_max_value` aralıkları birbirinden tamamen ayrışır.
   - Dar tarih aralığı sorgularında (`READ_PARQUET` içine itilen filtrelerle) DuckDB ilgisiz satır gruplarını sıkıştırmasını açmadan atlar.

4. **Offset vs Keyset İmleç Sayfalama ve Nullable Güvenliği:**
   - Derin sayfalarda (`offset = 200_000`) `OFFSET` önceki tüm satırları tarayıp atmak zorundayken, `KEYSET` imleci `(sortCol, tieBreakerId)` karşılaştırmasıyla doğrudan hedef konuma atlar.
   - `SafeQueryBuilder.canUseRowTupleComparison`, `NULLS_LAST` / `NULLS_FIRST` ve sütun nullability kurallarını tüm sıralama konumlarında tutarlı denetleyerek tuple karşılaştırması ile `OR` açılımı arasında doğru ve birebir eşdeğer sonuç garanti eder.

5. **SQL Injection ve Windows Dosya Yolu Güvenliği:**
   - `SafeQueryBuilder` tüm sütun adlarını `parquet_schema(...)` veya `OrderRecord.ALLOWED_COLUMNS` kümesiyle doğrular, çift tırnak içine alır ve `LIKE` kalıplarında `\`, `%`, `_` karakterlerini `ESCAPE '\'` ile kaçırır.
   - `DuckDbEngineConfig.toDuckDbSqlPath(Path)` Windows `\` ayraçlarını `/` yapar, NUL baytını reddeder ve tek tırnakları `'` → `''` olarak bir kez kaçar (tek tırnak içeren `sub'dir/orders_all_types.parquet` yolunda test edilmiştir).

6. **O(1) RAM Dışa Aktarım, Türkçe Excel UTF-8 BOM ve Atomik Commit Hijyeni:**
   - `StreamingParquetExporter.exportToOutputStream`, `ResultSet` akışını doğrudan `GZIPOutputStream` / `BufferedWriter` içine yazarak bellek kullanımını sabit tutar; `try-with-resources` + kapanmayan `CountingOutputStream` sarmalayıcısı ile yerel `zlib` `Deflater` kaynağının hata durumunda bile sızmamasını garanti eder.
   - `ExportOptions.csvForTurkishExcel()`, Türkçe karakterlerin (`Çağrı Yılmaz`, `Şebnem Öztürk`, `İbrahim Gündoğdu`) Excel'de bozulmaması için `0xEF 0xBB 0xBF` UTF-8 BOM ekler ve `1.048.576` satır limitini korur.
   - Tüm dosya/dizin yazıcıları önce `.tmp` veya kardeş geçici dizine yazar, ardından `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)` (farklı disk/birim durumunda `REPLACE_EXISTING` geri dönüşüyle) atomik commit yapar.

---

## 💻 Hızlı Kullanım Örnekleri

### Parquet Yazma (Path A1 — `DuckDbAppenderParquetWriter`)
```java
DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
        .threads(4)
        .memoryLimit("2GB")
        .parquetMetadataCache(true)
        .build();

try (DuckDbConnectionManager mgr = new DuckDbConnectionManager(cfg)) {
    DuckDbAppenderParquetWriter writer = new DuckDbAppenderParquetWriter(mgr);
    ParquetWriteOptions opts = ParquetWriteOptions.builder()
            .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
            .zstdLevel(3)
            .rowGroupSize(250_000)
            .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID)
            .chunkFlushSize(100_000)
            .overwrite(true)
            .build();

    WriteResult res = writer.writeStream(orderStream, Path.of("orders_sorted.parquet"), opts);
}
```

### Güvenli Filtreleme ve Keyset Önizleme (`ParquetPreviewReader`)
```java
ParquetPreviewReader reader = new ParquetPreviewReader(mgr);
FilterNode filter = FilterGroup.and(
        FilterCondition.eq(OrderRecord.COL_STATUS, "PAID"),
        FilterCondition.contains(OrderRecord.COL_CUSTOMER_NAME, "Çağrı")
);
List<SortSpec> sorts = List.of(
        SortSpec.desc(OrderRecord.COL_CREATED_AT),
        SortSpec.asc(OrderRecord.COL_ID)
);

PreviewPage<Map<String, Object>> page1 = reader.previewPage(
        Path.of("orders_sorted.parquet"),
        List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT, OrderRecord.COL_CREATED_AT),
        filter,
        sorts,
        PageRequest.keysetFirst(25)
);
```

### Akışlı Dışa Aktarım (`.xlsx` Çift Kip + Türkçe Excel UTF-8 BOM / `.csv.gz`)
```java
StreamingParquetExporter exporter = new StreamingParquetExporter(mgr);

// 1) %100 çevrimdışı O(1)-RAM streaming XLSX (fastexcel — 1.048.576 satırı aşarsa Rapor_2, Rapor_3... açar)
exporter.exportToFile(
        Path.of("orders_sorted.parquet"),
        List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT, OrderRecord.COL_CREATED_AT),
        filter, sorts,
        ExportOptions.xlsx("Siparişler"),
        Path.of("rapor_fastexcel.xlsx")
);

// 2) DuckDB yerleşik C++ excel eklentisi ile native XLSX (ilk çalışmada INSTALL excel; LOAD excel;)
exporter.exportToFile(
        Path.of("orders_sorted.parquet"),
        List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT, OrderRecord.COL_CREATED_AT),
        filter, sorts,
        ExportOptions.xlsxDuckDbNative("Siparişler"),
        Path.of("rapor_duckdb.xlsx")
);

// 3) Doğrudan .xlsx -> Parquet geri yükleme (çevrimdışı fastexcel-reader veya native read_xlsx)
new ExcelParquetWriter(mgr).writeFromXlsxOffline(Path.of("rapor_fastexcel.xlsx"), Path.of("geri_yuklenen.parquet"));
new DirectSqlParquetWriter(mgr).writeFromXlsxNative(Path.of("rapor_duckdb.xlsx"), Path.of("geri_yuklenen_native.parquet"));
```

---

## 🛠️ Gereksinimler ve Çalıştırma Komutları (Windows + JDK 25)

- **JDK:** Oracle JDK 25 (derleme hedefi `maven.compiler.release = 25`)
- **Bağımlılıklar:** `duckdb_jdbc:2.0.1.0`, `fastexcel:0.20.3`, `fastexcel-reader:0.20.3`, `slf4j-api:2.0.20`, `logback-classic:1.5.38`, `jackson-databind:2.23.0`, `jackson-datatype-jsr310:2.23.0`, `junit-jupiter:5.12.2` (test), `sqlite-jdbc:3.54.1.0` (test)
- **Maven (IntelliJ gömülü Maven ile PowerShell üzerinden):**

```powershell
# Derleme ve tüm JUnit 5 testlerini çalıştırma (25 test)
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' clean test

# 3 farklı DB -> Parquet yolunun canlı demosunu çalıştırma
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' -q exec:java "-Dexec.mainClass=com.engine.parquetduckdb.demo.DatabaseToParquetExamples" "-Dexec.args=25000"

# 1.000.000 satırlık uçtan uca benchmark ve özellik demosunu çalıştırma
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' exec:java '-Dexec.args=1000000'
```

> Not: `pom.xml` içinde `maven-surefire-plugin` (`3.5.2`), JDK 25 JNI uyarıları olmadan temiz test çalıştırmak için `--enable-native-access=ALL-UNNAMED -Dfile.encoding=UTF-8` ile yapılandırılmıştır.

---

## 📊 1.000.000 Satırlık Doğrulanmış Benchmark ve Test Sonuçları

Aşağıdaki tüm sayılar, son kod düzeltmelerinin ardından doğrudan yürütülen `mvn clean test` ve `mvn exec:java -Dexec.args=1000000` (ZSTD seviye 3, `ROW_GROUP_SIZE=250_000`) koşularından alınmıştır.

### Test Paketi (`mvn clean test` — 25/25 Geçti, `6.126 s`)
| Test Sınıfı | Koşulan | Başarısız | Hata | Atlanan | Kapsam |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `ParquetWriteDeepTest` | 8 | 0 | 0 | 0 | Appender akışı, tüm tipler + NULL + Türkçe UTF-8, atomik commit, SQLite `ResultSet` → Parquet, Chunked & Hive, Direct SQL, `SnapshotLifecycleManager` single-flight + TTL |
| `ParquetReadFilterPreviewTest` | 7 | 0 | 0 | 0 | SQLi reddi, tüm `FilterOp` + iç içe `AND`/`OR`, çoklu `SortSpec` + `NULLS FIRST/LAST`, Offset vs Keyset birebir eşdeğerliği, `parquet_metadata` + `EXPLAIN`, 8 iş parçacıklı `duplicate()` |
| `StreamingExportTest` | 4 | 0 | 0 | 0 | Filtreli/sıralı `.parquet`, `.csv`, `.csv.gz`, `.ndjson`, Türkçe UTF-8 BOM, O(1) `OutputStream`, Excel satır limiti |
| `XlsxSupportTest` | 6 | 0 | 0 | 0 | Çevrimdışı `fastexcel` `.xlsx` yazım + tipler/Türkçe UTF-8, otomatik çoklu sayfa bölme (`Rapor_2`, `Rapor_3`), tek sayfa limit koruması, `OutputStream`, `ExcelParquetWriter` + DuckDB native `XLSX_DUCKDB` & `read_xlsx` |
| **Toplam** | **25** | **0** | **0** | **0** | **BUILD SUCCESS (`6.126 s`)** |

### 1.000.000 Satır Uçtan Uca Benchmark (`ParquetDuckDbDeepDemo`)
| Senaryo / Metrik | Ölçülen Sonuç |
| :--- | :--- |
| **Sıralı Yazma** `(created_at, tenant_id)`, ZSTD L3, RG=250K | **2.111 ms** (**473.709 satır/sn**), `30.102.295 B` (`28.71 MB`), **4 row group**, `1.44x` sıkıştırma oranı (RG#0..RG#3 çakışmayan `created_at` zone-map'leri) |
| **Sırasız Baz Yazma** ZSTD L3, RG=250K | **1.864 ms** (**536.481 satır/sn**), `31.845.554 B` (`30.37 MB`), **5 row group**, `1.40x` sıkıştırma oranı |
| **Hızlı Footer Satır Sayımı** (`parquet_file_metadata`) | `1.000.000` satır: **0.947 ms** (min) / **1.025 ms** (ort.) |
| **Top-N Önizleme Sayfa 1** (`keysetFirst(10)`) | **50 ms** (`489.410` filtrelenmiş / `1.000.000` ham satır) |
| **Sayfa 2 Offset vs Keyset Birebir Eşleşme** | `exact match = true` (`offsetMs = 34 ms`, `keysetMs = 36 ms`) |
| **Derin Sayfa Atlama (`seek @ 200.000`)** | Offset: **56 ms** vs Keyset: **38 ms** (10 satır) |
| **Dar 3 Günlük Tarih Penceresi (`1.243` satır, `EXPLAIN`)** | Sıralı: **29 ms** vs Sırasız: **31 ms** (`READ_PARQUET` filtre itme doğrulandı) |
| **8 İş Parçacıklı Eşzamanlı Okuma (`duplicate()`)** | 8 thread × 5 sorgu = **40 eşzamanlı sorgu 283 ms** (**141.3 sorgu/sn**, 1.000 satır, 0 hata) |
| **Akışlı Dışa Aktarım (`37.418` filtrelenmiş satır)** | `.parquet`: `494.353 B` (**37 ms**) · `.csv.gz`: `634.460 B` (**110 ms**) · `.ndjson`: `5.427.665 B` (**39 ms**) · `.xlsx` (`fastexcel`): `1.545.378 B` (**286 ms**) · `.xlsx` (DuckDB native): `1.556.396 B` (**262 ms**) |
| **SQLite `ResultSet` → Parquet Akışı** | 4 satır, `1.114 B` — **4 ms** (4 satır okunarak doğrulandı) |

### 1M vs 10M vs 20M Ölçekleme Karşılaştırması (`ParquetDuckDbDeepDemo`)

> `>= 5M` satır koşularında demo otomatik olarak `memory_limit = 4GB` ve `max_temp_directory_size = 16GB` kullanır; ZSTD seviye 3, `ROW_GROUP_SIZE = 250.000`.

| Metrik | 1.000.000 Satır | 10.000.000 Satır | 20.000.000 Satır |
| :--- | :--- | :--- | :--- |
| **Sıralı Yazım** `(created_at, tenant_id)` | **2.111 ms** (`473.709 satır/sn`) · `28.71 MB` · 4 RG (`1.44x`) | **20.805 ms** (`480.654 satır/sn`) · `282.43 MB` · 40 RG (`1.46x`) | **42.765 ms** (`467.672 satır/sn`) · `562.51 MB` · 80 RG (`1.47x`) |
| **Sırasız Baz Yazım** | **1.864 ms** (`536.481 satır/sn`) · `30.37 MB` · 5 RG (`1.40x`) | **18.601 ms** (`537.606 satır/sn`) · `303.31 MB` · 41 RG (`1.40x`) | **41.476 ms** (`482.207 satır/sn`) · `606.56 MB` · 81 RG (`1.40x`) |
| **JVM Heap (yazım / export sonrası)** | — | `48 MB` / `143 MB` | `24 MB` / `166 MB` |
| **Footer Satır Sayımı (`parquet_file_metadata`)** | **0.947 ms** min (`1.025 ms` ort.) | **1.129 ms** min (`1.588 ms` ort.) | **1.020 ms** min (`1.090 ms` ort.) |
| **Top-N Önizleme Sayfa 1 (`keysetFirst(10)`)** | **50 ms** (`489.410` eşleşen) | **105 ms** (`4.898.209` eşleşen) | **138 ms** (`9.798.926` eşleşen) |
| **Derin Sayfalama (`Offset` vs `Keyset`)** | `@200K`: **56 ms** vs **38 ms** | `@2.449.104`: **502 ms** vs **87 ms** (`5.8x`) | `@4.899.463`: **1.010 ms** vs **136 ms** (`7.4x`) |
| **Dar 3 Günlük Tarih Penceresi (Sıralı vs Sırasız)** | `1.243` satır: **29 ms** vs **31 ms** | `12.117` satır: **36 ms** vs **104 ms** (`2.9x`) | `24.567` satır: **37 ms** vs **168 ms** (`4.5x`) |
| **8 Thread × 5 Eşzamanlı Sorgu (`duplicate()`)** | **283 ms** (`141.3 QPS`) | **1.807 ms** (`22.1 QPS`) | **3.115 ms** (`12.8 QPS`) |
| **Export: `.parquet` (ZSTD)** | `37.418` satır: **37 ms** (`494 KB`) | `376.282` satır: **207 ms** (`4.64 MB`) | `751.251` satır: **305 ms** (`9.34 MB`) |
| **Export: `.csv.gz`** | `37.418` satır: **110 ms** (`634 KB`) | `376.282` satır: **882 ms** (`6.30 MB`) | `751.251` satır: **1.706 ms** (`12.53 MB`) |
| **Export: `.ndjson`** | `37.418` satır: **39 ms** (`5.43 MB`) | `376.282` satır: **210 ms** (`54.95 MB`) | `751.251` satır: **297 ms** (`110.12 MB`) |
| **Export: `.xlsx` (`fastexcel` O(1) RAM)** | `37.418` satır: **286 ms** (`1.55 MB`) | `376.282` satır: **1.777 ms** (`15.58 MB`) | `751.251` satır: **3.327 ms** (`31.09 MB`) |
| **Export: `.xlsx` (`DuckDB excel` native)** | `37.418` satır: **262 ms** (`1.56 MB`) | `376.282` satır: **2.448 ms** (`15.56 MB`) | `751.251` satır: **4.521 ms** (`31.03 MB`) |

```powershell
# 10 milyon satır benchmark
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' exec:java '-Dexec.args=10000000'

# 20 milyon satır benchmark
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' exec:java '-Dexec.args=20000000'
```

---

## 🖥️ Full-Stack React Workbench ve Java REST API

Proje, çekirdek Parquet/DuckDB Java motorunu etkileşimli olarak kullanabilmek için JDK `HttpServer` (sanal iş parçacıklarıyla) tabanlı bir **Java REST API (`ParquetApiServer`)** ve **Vite + React 19 + TypeScript + Tailwind CSS** tabanlı bir **React Workbench (`frontend/`)** arayüzü içerir.

### Mimari Özeti

```mermaid
flowchart LR
    UI["React 19 + TypeScript Workbench (localhost:5173)\nTanStack Query • Table • Virtual • Tailwind CSS"]
    PROXY["Vite Dev / Preview Proxy\n/api/* → http://127.0.0.1:8085"]
    API["ParquetApiServer (JDK HttpServer + Virtual Threads)\nExecutors.newVirtualThreadPerTaskExecutor() • Jackson 2.23.0"]
    ENG["DuckDbConnectionManager + SafeQueryBuilder\nParquetPreviewReader • ParquetGroupReader • ParquetMetadataInspector • StreamingParquetExporter"]
    REG["SnapshotRegistry (orders-250k varsayılan tohum)\nExportJobManager (Arka Plan İş Kuyruğu)"]

    UI -->|fetch + AbortSignal| PROXY --> API
    API --> REG
    API --> ENG
```

- **Backend (`api/` + `query/` + `read/`):** `ParquetApiServer` varsayılan olarak `8085` portunda başlar, tüm istekleri `Executors.newVirtualThreadPerTaskExecutor()` ile karşılar ve açılışta `orders-250k` (`250.000` satır, `(created_at, tenant_id)` sıralı, `ZSTD`, `5` row group, `7.551.360 B`) Parquet snapshot'ını otomatik üretir (`--port`, `--seed-rows`, `--data-dir` bayrakları desteklenir).
- **Frontend (`frontend/src/`):** Vite geliştirme/önizleme sunucusu `5173` portunda çalışır ve `/api` isteklerini `http://127.0.0.1:8085` adresine yönlendirir. Tüm HTTP çağrıları `AbortSignal` iptali ve canlı JSON telemetri kaydıyla yürütülür.

### REST API Endpoint Tablosu

| Yöntem & Yol | Açıklama | Önemli İstek / Yanıt Alanları |
| :--- | :--- | :--- |
| `GET /api/health` | Motor ve sunucu sağlık durumu | `{ status, duckDbVersion, javaVersion, availableProcessors, snapshotCount }` |
| `GET /api/snapshots` | Kayıtlı Parquet snapshot listesi | `{ snapshots: SnapshotSummary[] }` (`rowCount`, `fileSizeBytes`, `numRowGroups`, `compression`, `compressionRatio`, `columns`, `expiresAt?`) |
| `POST /api/snapshots` | Yeni sentetik snapshot üret (`201`) | İstek: `{ name?, rowCount?, sortBy?, rowGroupSize?, compression? }` → Yanıt: `SnapshotSummary + { writeElapsedMs, rowsPerSecond }` |
| `POST /api/snapshots/jobs` | Büyük sentetik snapshot üretimini arka planda başlat (`202`) | `SnapshotJobStatus` (`PENDING` → `RUNNING` → `READY` \| `FAILED`, `snapshotId`, `snapshot`) |
| `GET /api/snapshots/jobs/{jobId}` | Asenkron snapshot üretim işinin durumunu sorgula | `SnapshotJobStatus` |
| `POST /api/snapshots/upload` | Yerel `.parquet`, `.xlsx` veya `.csv` dosyasını yükle (`201`) | Ham gövde (`<= 100 MB`) + `X-File-Name` (URL-encoded), opsiyonel `X-Snapshot-Name`, `X-Sheet-Name` |
| `DELETE /api/snapshots/{id}` | Snapshot sil (`204 No Content`) | Son kalan snapshot silinmek istenirse güvenli hata döner |
| `POST /api/snapshots/{id}/query` | Projeksiyon, arama, filtre, sıralama ve sayfalama | İstek: `{ columns?, search?, filter?, sort?, pagination: { mode: "KEYSET"\|"OFFSET", limit, offset?, cursor? }, includeFilteredCount?, includeExplain? }` → Yanıt: `{ rows, columns, nextCursor, hasMore, totalUnfilteredRows, totalFilteredRows, elapsedMs, mode, explainPlan? }` |
| `POST /api/snapshots/{id}/group` | Dinamik `GROUP BY ... HAVING` ve metrik toplama | İstek: `{ search?, filter?, groupBy, metrics: [{ column, agg, alias? }], having?, sort?, limit? }` (`COUNT`, `COUNT_DISTINCT`, `SUM`, `AVG`, `MIN`, `MAX`) → Yanıt: `{ buckets, groupBy, metrics, totalGroups, elapsedMs }` |
| `POST /api/snapshots/{id}/facets` | Sütun bazlı tekil değer frekansları | İstek: `{ column, search?, filter?, limit? }` → Yanıt: `{ column, facets: [{ value, count }], elapsedMs }` |
| `GET /api/snapshots/{id}/metadata` | Parquet dosya içi fiziksel yapı ve istatistikler | `{ overview, schema: ColumnMeta[], rowGroups: RowGroupStats[] }` |
| `POST /api/snapshots/{id}/export` | O(1) RAM doğrudan akışlı dosya indirme | İstek: `{ columns?, search?, filter?, sort?, format, sheetName?, autoSplitSheets?, filename? }` → `Content-Disposition`, `X-Export-Rows`, `X-Export-Ms` |
| `POST /api/snapshots/{id}/export/jobs` | Asenkron dışa aktarım işi başlat (`202`) | `ExportJobStatus` (`PENDING` → `RUNNING` → `READY` \| `FAILED`) |
| `GET /api/exports` | Tüm dışa aktarım işlerini listele | `{ jobs: ExportJobStatus[] }` |
| `GET /api/exports/{jobId}` | Tekil iş durumunu sorgula | `ExportJobStatus` (`rowCount`, `bytesWritten`, `elapsedMs`, `downloadUrl`) |
| `GET /api/exports/{jobId}/download` | Tamamlanan asenkron dışa aktarım dosyasını indir | `Content-Disposition: attachment` dosya akışı |

> Hata durumunda tüm endpoint'ler standart `{ error, message }` JSON gövdesi döner (`400` geçersiz sütun/operatör/SQLi girişimi, `401` API anahtarı eksik/geçersiz, `403` sahip izolasyonu ihlali, `404` bilinmeyen snapshot/iş).

#### Güvenlik, CORS ve TTL Yapılandırma Bayrakları (`ParquetApiServer`)

- `--api-key=<secret>` (veya `PARQUET_API_KEY`): `/api/health` dışındaki tüm uç noktalar için `X-API-Key` veya `Authorization: Bearer <secret>` doğrulaması açar (`401`).
- `--allowed-origins=<o1,o2>` (veya `PARQUET_ALLOWED_ORIGINS`): Dinamik `Origin` başlığını doğrular; eşleşmeyen kökenlere `Access-Control-Allow-Origin` basılmaz.
- `--enforce-owner` (veya `PARQUET_ENFORCE_OWNER=true`): `X-User-Id` başlığı üzerinden kullanıcı bazlı snapshot/export izolasyonu (`403`) uygular.
- `--snapshot-ttl-seconds=<sn>` / `--export-ttl-seconds=<sn>`: Geçici snapshot ve export işlerinin arka plan `ScheduledExecutorService` ile otomatik disk+bellek temizliğini ayarlar (`orders-250k` seed muaf).

### React Workbench Özellikleri (`frontend/src/`)

- **Özyinelemeli Filter AST & Lazy Facet Popover (`FilterBuilder.tsx`, `FacetPopover.tsx`):** İç içe `AND` / `OR` grupları, `13` `FilterOp` operatörünün tamamı (`EQ`, `NEQ`, `GT`, `GTE`, `LT`, `LTE`, `BETWEEN`, `IN`, `NOT_IN`, `CONTAINS`, `STARTS_WITH`, `IS_NULL`, `IS_NOT_NULL`), sütun tipine duyarlı girdi denetimleri ve sütun başlığından tembel `POST /facets` ile çoklu seçim.
- **Global Arama (`useDebounce.ts`, `useSnapshotGrid.ts`, `client.ts`):** `260 ms` debounce ile birleştirilen çoklu sütun arama (`CAST("col" AS VARCHAR) ILIKE ? ESCAPE '\'`), aktif `AbortController` / `AbortSignal` iptaliyle gereksiz sorguları keser; filtre/arama/sıralama değiştiğinde keyset `cursorStack` ve `offset` otomatik sıfırlanır.
- **Sanallaştırılmış Veri Tablosu & Sayfalama (`VirtualizedDataGrid.tsx`, `PaginationBar.tsx`, `ExplainDrawer.tsx`):** `@tanstack/react-table` + `@tanstack/react-virtual` ile `32px` yüksek yoğunluklu satırlar, `Shift+Click` çoklu sütun sıralama ve `NULLS_LAST` / `NULLS_FIRST` geçişi, `KEYSET` (`cursorStack` İleri/Geri) ve `OFFSET` kip değişimi, satır inceleme çekmecesi ve canlı DuckDB `EXPLAIN` planı görüntüleyici.
- **Gruplama, Özet ve Drill-Down (`GroupAggregateView.tsx`):** Çoklu `groupBy` sütun seçimi, dinamik metrik oluşturucu (`COUNT`, `COUNT_DISTINCT`, `SUM`, `AVG`, `MIN`, `MAX`), oransal çubuklar ve tek tıkla grubu filtreye çevirip Veri Tablosu sekmesine geçiş (Drill-Down).
- **Parquet İç Yapısı İnceleyici (`ParquetInternalsView.tsx`):** `parquet_file_metadata`, `parquet_schema` ve Row-Group bazlı Zone-Map `min`/`max`, sıkıştırma oranı ve null sayacı tabloları.
- **7 Formatlı Dışa Aktarım & Canlı API JSON İzleyici (`ExportModal.tsx`, `ExportJobsBar.tsx`, `ApiInspectorDrawer.tsx`):** Aktif filtre/sıralama/projeksiyon görünümünü `XLSX` (`fastexcel`, `sheetName` ve `autoSplitSheets`), `XLSX_DUCKDB`, `CSV_TURKISH_EXCEL`, `CSV`, `CSV_GZIP`, `PARQUET_ZSTD` ve `NDJSON` biçimlerinde doğrudan akış (`POST /export`) veya asenkron iş (`POST /export/jobs`) olarak dışa aktarır; `ApiInspectorDrawer` tüm HTTP istek/yanıt JSON gövdelerini, durum kodlarını, `elapsedMs` süresini ve iptal bayraklarını canlı gösterir.

### Çalıştırma Komutları (Workbench)

Tek komutla hem Java REST API sunucusunu (`8085`) hem de Vite React arayüzünü (`5173`) başlatıp `Ctrl+C` ile ikisini birden temiz kapatmak için:

```powershell
.\start-workbench.ps1
```

İki ayrı terminalde elle çalıştırmak isterseniz:

```powershell
# Terminal 1: Java ParquetApiServer (port 8085, varsayılan 250.000 satır seed)
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' -q compile exec:java "-Dexec.mainClass=com.engine.parquetduckdb.api.ParquetApiServer" "-Dexec.args=--port=8085"

# Terminal 2: Vite + React Workbench (http://localhost:5173)
Set-Location .\frontend
npm install
npm run dev
```

### Güncel Full-Stack Test ve E2E Doğrulama Özeti

- **Maven `clean test`:** **42/42 test geçti** (`0` hata, `0` başarısız, `0` atlanan, Java 25 bytecode):
  - `DatabaseToParquetPathsTest` (**4/4**): Yol 1 SQLite `ATTACH`, Yol 2 parametreli streaming JDBC + bağlantı durumu geri yükleme, Yol 3 5-parçalı & out-of-core merge-sort ve PostgreSQL/MySQL doğrulamaları
  - `ParquetApiServerTest` (**8/8**): temel REST endpoint'leri, `fastexcel-reader` ile `.xlsx` doğrulama, asenkron iş yaşam döngüsü, `GROUP BY`, arama+filtre+sıralama+keyset, `EXPLAIN` ve `400` SQLi reddi
  - `ParquetApiProductionHardeningTest` (**5/5**): `GROUP BY ... HAVING`, `.parquet`/`.xlsx`/`.csv` gerçek dosya yükleme, asenkron snapshot üretim işi (`202`), periyodik TTL disk temizliği ve API Key (`401`) / sıkı CORS / sahip izolasyonu (`403`)
  - Çekirdek motor testleri (**25/25**): `ParquetWriteDeepTest` (`8`), `ParquetReadFilterPreviewTest` (`7`), `StreamingExportTest` (`4`), `XlsxSupportTest` (`6`)
- **GitHub Actions CI (`.github/workflows/ci.yml`):** `Temurin JDK 25` üzerinde `mvn -B clean test` ve `Node 22` üzerinde `npx tsc --noEmit` + `npm run build` doğrulama hatları.
- **Frontend Derleme (`frontend/`):** `npx tsc --noEmit` ve `npm run build` (`tsc -b && vite build`) **0 hata** ile tamamlandı (`dist/index.html` `0.52 kB`, CSS `28.35 kB`, JS `478.93 kB`).
- **Canlı Proxy E2E (`127.0.0.1:8085` + `vite preview` `127.0.0.1:5173`):** `GET /` (`200`), `GET /api/health` (`OK`, `DuckDB v2.0.1`), `GET /api/snapshots` (`orders-250k`, `250.000` satır, `5` row group, `7.551.360 B`), `POST /query` (`KEYSET` sayfa 1 & 2 çakışmasız, `totalFilteredRows=117.940/250.000`, `32 ms`, `EXPLAIN`), `POST /group` (`17 ms`), `POST /facets` (`6 ms`), `GET /metadata` (`65` row-group sütun istatistiği, `1.44x` oran), `POST /export` (`XLSX` `PK` imzası, `500` satır, `4 ms`) ve `POST /export/jobs` (`CSV_TURKISH_EXCEL` `READY` → `8.911 B` indirme) canlı olarak doğrulandı.
