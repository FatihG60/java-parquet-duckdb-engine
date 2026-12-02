# 02 — Veritabanı Sorgu Sonucunu Java'da Parquet'e Yazma Rehberi

İlişkisel veritabanı (PostgreSQL, Oracle, MSSQL, MySQL, SQLite) sorgu sonuçlarını `List<Entity>` veya `JdbcTemplate.queryForList()` içine doldurmak milyonlarca satırda **OutOfMemoryError (OOM)** ve ağır GC duraklamalarına yol açar.

Bu projede bunun yerine **3 üretim seviyesi akış yolu** hazır olarak sunulur:

---

## 1. Karar Akışı: Hangi Yolu Seçmeliyim?

```mermaid
flowchart TD
    START(["Kaynak RDBMS Sorgusu"]) --> Q1{"Kaynak DB: PostgreSQL, MySQL veya SQLite mı?"}
    Q1 -- "Evet (En Hızlı)" --> P1["Yol 1: DirectSqlParquetWriter<br/>(DuckDB ATTACH + COPY, Sıfır JVM Satır Tahsisi)"]
    Q1 -- "Hayır (Oracle / MSSQL / DB2 / Özel JDBC)" --> Q2{"Tahmini satır sayısı > 50M veya RAM çok kısıtlı mı?"}
    Q2 -- "Hayır (100K - 50M)" --> P2["Yol 2: JdbcDatabaseStreamingWriter.exportQueryToParquet<br/>(Server-Side Cursor + DuckDBAppender)"]
    Q2 -- "Evet (50M+)" --> P3["Yol 3: JdbcDatabaseStreamingWriter.exportQueryToChunkedParquet<br/>(Parçalı part-*.parquet + Opsiyonel Out-of-Core Merge)"]
```

---

## 2. Sürücü Bazlı Zorunlu Streaming Ayarları (`JdbcDatabaseStreamingWriter`)

Aşağıdaki ayarlar yapılmazsa JDBC sürücüsü ilk `executeQuery()` çağrısında tüm sonucu istemci RAM'ine tamponlar. [JdbcDatabaseStreamingWriter](file:///C:/Users/Dragos/.gemini/antigravity/scratch/java-parquet-duckdb-engine/src/main/java/com/engine/parquetduckdb/write/JdbcDatabaseStreamingWriter.java) seçilen `DatabaseDialect` değerine göre bu kuralları otomatik yönetir:

| Veritabanı (`DatabaseDialect`) | Zorunlu JDBC Akış Kuralı | Unutulursa Ne Olur? |
| :--- | :--- | :--- |
| **`POSTGRESQL`** | `conn.setAutoCommit(false)` + `ps.setFetchSize(10_000)` + `TYPE_FORWARD_ONLY` | `autoCommit=true` iken pgJDBC tüm sonucu RAM'e çeker (OOM) |
| **`ORACLE`** | `ps.setFetchSize(10_000)` | Varsayılan `fetchSize=10` yüzünden 1000x fazla ağ gidiş-gelişi olur |
| **`MYSQL`** | URL'de `useCursorFetch=true` + `ps.setFetchSize(10_000)` (veya `Integer.MIN_VALUE`) | Sürücü tüm satırları JVM belleğine yığar |
| **`MSSQL`** | URL'de `responseBuffering=adaptive` + `ps.setFetchSize(10_000)` | `full` modda büyük sonuç belleği doldurur |
| **`SQLITE`** | İleri yönlü `ResultSet.TYPE_FORWARD_ONLY` imleci | Tek geçişli sıralı okuma |

> **Önemli Mimari Kural:** `ORDER BY` sıralamasını kaynak OLTP veritabanında değil, DuckDB `COPY (... ORDER BY ...)` aşamasında yapın. Böylece üretim veritabanında yalnızca hafif bir sıralı tarama yükü oluşur.

---

## 3. Her 3 Yolun Java 25 Kullanım Örnekleri

### Yol 1 — Sıfır-JVM-Hop (`DirectSqlParquetWriter`: PostgreSQL / MySQL / SQLite)

Veri JVM heap'ine hiç uğramadan DuckDB C++ tarayıcı eklentisi üzerinden ikili protokolle okunur ve doğrudan ZSTD Parquet'e yazılır:

```java
DirectSqlParquetWriter directWriter = new DirectSqlParquetWriter(connMgr);
ParquetWriteOptions opts = ParquetWriteOptions.builder()
        .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
        .zstdLevel(3)
        .rowGroupSize(250_000)
        .sortByColumns("created_at", "tenant_id")
        .build();

// PostgreSQL (ATTACH ... TYPE POSTGRES, READ_ONLY + postgres_query)
directWriter.writeFromPostgres(
        "host=db.internal port=5432 dbname=app user=ro password=secret",
        "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders WHERE created_at >= '2025-01-01'",
        Path.of("snapshots/pg_orders.parquet"),
        opts
);

// MySQL / MariaDB (ATTACH ... TYPE MYSQL, READ_ONLY + mysql_query)
directWriter.writeFromMysql(
        "host=mysql.internal port=3306 database=app user=ro password=secret",
        "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders",
        Path.of("snapshots/mysql_orders.parquet"),
        opts
);

// SQLite (ATTACH ... TYPE SQLITE, READ_ONLY)
directWriter.writeFromSqlite(
        Path.of("data/oltp.sqlite"),
        "SELECT * FROM src.orders WHERE status = 'PAID'",
        Path.of("snapshots/sqlite_orders.parquet"),
        opts
);
```

### Yol 2 — Evrensel Streaming JDBC (`JdbcDatabaseStreamingWriter.exportQueryToParquet`)

Oracle, MSSQL, DB2 veya mevcut Spring `DataSource` bağlantıları üzerinden parametreli SQL sorgusunu sunucu imleciyle akıtır:

```java
JdbcDatabaseStreamingWriter jdbcWriter = new JdbcDatabaseStreamingWriter(connMgr);

try (Connection oraOrPgConn = dataSource.getConnection()) {
    WriteResult res = jdbcWriter.exportQueryToParquet(
            oraOrPgConn,
            StreamingQueryConfig.forDialect(DatabaseDialect.POSTGRESQL), // veya ORACLE / MSSQL / MYSQL
            "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders WHERE created_at >= ? AND tenant_id = ?",
            List.of(LocalDateTime.of(2025, 1, 1, 0, 0), "tenant-alpha"),
            Path.of("snapshots/jdbc_orders.parquet"),
            opts
    );
}
```

### Yol 3 — `50M+` Satır İçin Parçalı & Out-of-Core Akış (`exportQueryToChunkedParquet`)

Her `chunkFlushSize` satırda bağımsız bir `part-00000.parquet` dosyası üretip oturum `TEMP TABLE` tablosunu hemen düşürür; böylece hem JVM hem DuckDB belleği **O(chunk)** boyutunda sabit kalır:

```java
ParquetWriteOptions chunkedOpts = ParquetWriteOptions.builder()
        .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
        .chunkFlushSize(250_000)
        .rowGroupSize(250_000)
        .sortByColumns("created_at", "tenant_id")
        .build();

// mergeToSingleSortedFile = false -> part-00000.parquet, part-00001.parquet ... klasörü
// mergeToSingleSortedFile = true  -> disk destekli merge-sort ile tek sıralı .parquet dosyası
WriteResult res = jdbcWriter.exportQueryToChunkedParquet(
        sourceConn,
        StreamingQueryConfig.forDialect(DatabaseDialect.ORACLE),
        "SELECT * FROM large_orders",
        List.of(),
        Path.of("snapshots/orders_50m_sorted.parquet"),
        chunkedOpts,
        true
);
```

---

## 4. Çalıştırılabilir Demo ve Testler

Projede tüm 3 yolu canlı SQLite üzerinde çalıştıran demo ve test paketleri hazırdır:

- Demo sınıfı: [DatabaseToParquetExamples.java](file:///C:/Users/Dragos/.gemini/antigravity/scratch/java-parquet-duckdb-engine/src/main/java/com/engine/parquetduckdb/demo/DatabaseToParquetExamples.java)
- Test paketi: [DatabaseToParquetPathsTest.java](file:///C:/Users/Dragos/.gemini/antigravity/scratch/java-parquet-duckdb-engine/src/test/java/com/engine/parquetduckdb/DatabaseToParquetPathsTest.java)

```powershell
& 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' -q exec:java "-Dexec.mainClass=com.engine.parquetduckdb.demo.DatabaseToParquetExamples" "-Dexec.args=25000"
```
