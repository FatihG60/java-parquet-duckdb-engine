package com.engine.parquetduckdb.demo;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.DirectSqlParquetWriter;
import com.engine.parquetduckdb.write.JdbcDatabaseStreamingWriter;
import com.engine.parquetduckdb.write.JdbcDatabaseStreamingWriter.DatabaseDialect;
import com.engine.parquetduckdb.write.JdbcDatabaseStreamingWriter.StreamingQueryConfig;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.WriteResult;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Runnable showcase demonstrating all 3 production Database -> Parquet streaming paths:
 * <ol>
 *   <li><b>Path 1 (Zero-JVM-Hop ATTACH):</b> {@link DirectSqlParquetWriter#writeFromSqlite}
 *       (same pattern applies to {@code writeFromPostgres} and {@code writeFromMysql}).</li>
 *   <li><b>Path 2 (Universal Streaming JDBC):</b> {@link JdbcDatabaseStreamingWriter#exportQueryToParquet}
 *       with server-side cursor / {@code fetchSize} and parameterized SQL.</li>
 *   <li><b>Path 3 (50M+ Bounded Chunked / Out-of-Core):</b>
 *       {@link JdbcDatabaseStreamingWriter#exportQueryToChunkedParquet} in both multi-part
 *       ({@code part-*.parquet}) and merged single-file sorted ZSTD modes.</li>
 * </ol>
 *
 * <p>Usage: {@code mvn -q exec:java "-Dexec.mainClass=com.engine.parquetduckdb.demo.DatabaseToParquetExamples" "-Dexec.args=25000"}
 */
public final class DatabaseToParquetExamples {

    private static final int DEFAULT_ROWS = 25_000;

    private DatabaseToParquetExamples() {
    }

    public static void main(String[] args) throws Exception {
        int totalRows = DEFAULT_ROWS;
        if (args != null && args.length > 0 && !args[0].isBlank()) {
            totalRows = Integer.parseInt(args[0].replace("_", "").trim());
        }

        Path workDir = Files.createTempDirectory("db-to-parquet-examples-");
        try {
            runExamples(workDir, totalRows);
        } finally {
            deleteRecursivelyQuietly(workDir);
        }
    }

    private static void runExamples(Path workDir, int totalRows) throws Exception {
        System.out.println("=========================================================================");
        System.out.printf(Locale.ROOT, " Database -> Parquet 3-Path Streaming Examples (sourceRows=%,d)%n", totalRows);
        System.out.println("=========================================================================");

        Path sqliteDb = workDir.resolve("source_oltp.sqlite");
        seedSqliteDatabase(sqliteDb, totalRows);

        DuckDbEngineConfig config = DuckDbEngineConfig.builder()
                .threads(Math.max(2, Runtime.getRuntime().availableProcessors()))
                .memoryLimit("2GB")
                .tempDirectory(workDir.resolve("duckdb-spill"))
                .preserveInsertionOrder(false)
                .build();

        try (DuckDbConnectionManager connMgr = new DuckDbConnectionManager(config)) {
            DirectSqlParquetWriter directWriter = new DirectSqlParquetWriter(connMgr);
            JdbcDatabaseStreamingWriter jdbcWriter = new JdbcDatabaseStreamingWriter(connMgr);
            ParquetMetadataInspector inspector = new ParquetMetadataInspector(connMgr);
            ParquetPreviewReader reader = new ParquetPreviewReader(connMgr, inspector);

            ParquetWriteOptions sortedZstdOpts = ParquetWriteOptions.builder()
                    .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                    .zstdLevel(3)
                    .rowGroupSize(250_000)
                    .sortByColumns("created_at", "tenant_id")
                    .chunkFlushSize(5_000)
                    .overwrite(true)
                    .build();

            // -----------------------------------------------------------------
            // PATH 1: Zero-JVM-Hop DuckDB ATTACH + COPY (SQLite / PG / MySQL)
            // -----------------------------------------------------------------
            System.out.println("\n[PATH 1] Zero-JVM-Hop ATTACH + COPY (DirectSqlParquetWriter)");
            Path path1Out = workDir.resolve("path1_attach_orders.parquet");
            WriteResult p1 = directWriter.writeFromSqlite(
                    sqliteDb,
                    "SELECT id, tenant_id, status, customer_name, amount, created_at FROM src.orders WHERE status IN ('PAID', 'DELIVERED')",
                    path1Out,
                    sortedZstdOpts
            );
            printResult("Path 1 (SQLite ATTACH)", p1, inspector.fastTotalRowCount(path1Out));

            // -----------------------------------------------------------------
            // PATH 2: Universal Streaming JDBC -> DuckDBAppender (Oracle / MSSQL / PG / MySQL)
            // -----------------------------------------------------------------
            System.out.println("\n[PATH 2] Universal Streaming JDBC + DuckDBAppender (JdbcDatabaseStreamingWriter)");
            Path path2Out = workDir.resolve("path2_jdbc_stream.parquet");
            try (Connection srcConn = openSourceJdbcConnection(sqliteDb)) {
                WriteResult p2 = jdbcWriter.exportQueryToParquet(
                        srcConn,
                        StreamingQueryConfig.forDialect(DatabaseDialect.SQLITE),
                        "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders WHERE amount >= ? AND tenant_id = ?",
                        List.of(250.0d, "tenant-alpha"),
                        path2Out,
                        sortedZstdOpts
                );
                printResult("Path 2 (JDBC ResultSet)", p2, inspector.fastTotalRowCount(path2Out));

                PreviewPage<Map<String, Object>> preview = reader.previewPage(
                        path2Out,
                        List.of("id", "tenant_id", "customer_name", "amount", "created_at"),
                        FilterCondition.isNotNull("customer_name"),
                        List.of(SortSpec.desc("amount")),
                        PageRequest.firstPage(3)
                );
                System.out.println("  Sample top row: " + (preview.isEmpty() ? "<empty>" : preview.rows().get(0)));
            }

            // -----------------------------------------------------------------
            // PATH 3A: 50M+ Bounded-RAM Multi-Part Chunks (part-00000.parquet...)
            // -----------------------------------------------------------------
            System.out.println("\n[PATH 3A] 50M+ Bounded-RAM Multi-Part Chunks (O(chunk) RAM)");
            Path path3PartsDir = workDir.resolve("path3_parts");
            try (Connection srcConn = openSourceJdbcConnection(sqliteDb)) {
                WriteResult p3a = jdbcWriter.exportQueryToChunkedParquet(
                        srcConn,
                        StreamingQueryConfig.forDialect(DatabaseDialect.SQLITE),
                        "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders",
                        List.of(),
                        path3PartsDir,
                        sortedZstdOpts,
                        false
                );
                System.out.printf(Locale.ROOT,
                        "  Path 3A (Multi-Part) -> parts=%d | rows=%,d | bytes=%,d | time=%d ms%n",
                        p3a.partFiles().size(), p3a.rowCount(), p3a.totalBytes(), p3a.elapsedMs());
            }

            // -----------------------------------------------------------------
            // PATH 3B: 50M+ Bounded-RAM Chunks + Out-of-Core Merge-Sort
            // -----------------------------------------------------------------
            System.out.println("\n[PATH 3B] 50M+ Bounded-RAM Chunks + Out-of-Core Merge-Sort -> Single Parquet");
            Path path3Merged = workDir.resolve("path3_merged_sorted.parquet");
            try (Connection srcConn = openSourceJdbcConnection(sqliteDb)) {
                WriteResult p3b = jdbcWriter.exportQueryToChunkedParquet(
                        srcConn,
                        StreamingQueryConfig.forDialect(DatabaseDialect.SQLITE),
                        "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders",
                        List.of(),
                        path3Merged,
                        sortedZstdOpts,
                        true
                );
                printResult("Path 3B (Merged Sorted)", p3b, inspector.fastTotalRowCount(path3Merged));
            }
        }

        System.out.println("\n=========================================================================");
        System.out.println(" All 3 Database -> Parquet paths completed cleanly.");
        System.out.println("=========================================================================");
    }

    private static Connection openSourceJdbcConnection(Path sqliteDb) throws SQLException {
        try {
            Class.forName("org.sqlite.JDBC");
            return DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath());
        } catch (ClassNotFoundException ignored) {
            // When sqlite-jdbc is test-scoped under `mvn exec:java`, DuckDB's JDBC driver + ATTACH SQLite works seamlessly
            Connection conn = DriverManager.getConnection("jdbc:duckdb:");
            try (Statement st = conn.createStatement()) {
                st.execute("ATTACH " + DuckDbEngineConfig.toDuckDbSqlPathLiteral(sqliteDb) + " AS sq_src (TYPE SQLITE, READ_ONLY)");
                st.execute("USE sq_src");
            }
            return conn;
        }
    }

    private static void seedSqliteDatabase(Path sqliteDb, int rowCount) throws SQLException {
        long t0 = System.nanoTime();
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = conn.createStatement()) {
            st.execute("ATTACH " + DuckDbEngineConfig.toDuckDbSqlPathLiteral(sqliteDb) + " AS sq_seed (TYPE SQLITE)");
            st.execute("""
                    CREATE TABLE sq_seed.orders (
                        id BIGINT,
                        tenant_id VARCHAR,
                        status VARCHAR,
                        customer_name VARCHAR,
                        amount DOUBLE,
                        created_at TIMESTAMP
                    )
                    """);
            Iterator<OrderRecord> it = SyntheticOrderGenerator.iterator(rowCount, 4242L);
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO sq_seed.orders (id, tenant_id, status, customer_name, amount, created_at) VALUES (?, ?, ?, ?, ?, ?)")) {
                int batch = 0;
                while (it.hasNext()) {
                    OrderRecord r = it.next();
                    ps.setLong(1, r.id());
                    ps.setString(2, r.tenantId());
                    ps.setString(3, r.status());
                    ps.setString(4, r.customerName());
                    ps.setDouble(5, r.amount().doubleValue());
                    ps.setTimestamp(6, java.sql.Timestamp.valueOf(r.createdAt()));
                    ps.addBatch();
                    batch++;
                    if (batch % 2_000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        System.out.printf(Locale.ROOT, "  Seeded SQLite source table with %,d rows in %d ms%n", rowCount, elapsedMs);
    }

    private static void printResult(String label, WriteResult wr, long verifiedFooterRows) {
        System.out.printf(Locale.ROOT,
                "  %-24s -> rows=%,d (footer=%,d) | bytes=%,d | throughput=%,.0f rows/sec | time=%d ms%n",
                label, wr.rowCount(), verifiedFooterRows, wr.totalBytes(), wr.rowsPerSecond(), wr.elapsedMs());
    }

    private static void deleteRecursivelyQuietly(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
