package com.engine.parquetduckdb;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabaseToParquetPathsTest {

    @TempDir
    Path tempDir;

    private DuckDbConnectionManager connMgr;
    private DirectSqlParquetWriter directWriter;
    private JdbcDatabaseStreamingWriter jdbcWriter;
    private ParquetMetadataInspector inspector;
    private ParquetPreviewReader reader;
    private Path sqliteDb;
    private int totalSeedRows;
    private long expectedPaidAlphaRows;

    @BeforeEach
    void setUp() throws Exception {
        DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
                .threads(4)
                .memoryLimit("1GB")
                .tempDirectory(tempDir.resolve("duckdb-spill"))
                .build();
        connMgr = new DuckDbConnectionManager(cfg);
        directWriter = new DirectSqlParquetWriter(connMgr);
        jdbcWriter = new JdbcDatabaseStreamingWriter(connMgr);
        inspector = new ParquetMetadataInspector(connMgr);
        reader = new ParquetPreviewReader(connMgr, inspector);

        totalSeedRows = 5_000;
        sqliteDb = tempDir.resolve("oltp_test.sqlite");
        seedSqliteDb();
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connMgr != null) {
            connMgr.close();
        }
    }

    private void seedSqliteDb() throws Exception {
        Class.forName("org.sqlite.JDBC");
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath());
             Statement st = conn.createStatement()) {
            st.execute("""
                    CREATE TABLE orders (
                        id INTEGER PRIMARY KEY,
                        tenant_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        customer_name TEXT,
                        amount REAL NOT NULL,
                        created_at TEXT NOT NULL
                    )
                    """);
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO orders (id, tenant_id, status, customer_name, amount, created_at) VALUES (?, ?, ?, ?, ?, ?)")) {
                Iterator<OrderRecord> it = SyntheticOrderGenerator.iterator(totalSeedRows, 101L);
                while (it.hasNext()) {
                    OrderRecord r = it.next();
                    String name = r.id() == 1L ? "Çağrı Yılmaz"
                            : (r.id() == 2L ? "Şebnem Öztürk" : (r.id() == 3L ? "İbrahim Gündoğdu" : r.customerName()));
                    String tenant = r.id() <= 3L ? "tenant-alpha" : r.tenantId();
                    String status = r.id() <= 3L ? "PAID" : r.status();
                    BigDecimal amount = r.id() <= 3L ? new BigDecimal("1500.00") : r.amount();

                    if ("PAID".equals(status) && "tenant-alpha".equals(tenant) && amount.doubleValue() >= 500.0d) {
                        expectedPaidAlphaRows++;
                    }

                    ps.setLong(1, r.id());
                    ps.setString(2, tenant);
                    ps.setString(3, status);
                    if (name == null) {
                        ps.setNull(4, java.sql.Types.VARCHAR);
                    } else {
                        ps.setString(4, name);
                    }
                    ps.setDouble(5, amount.doubleValue());
                    ps.setString(6, r.createdAt().toString());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            conn.commit();
            conn.setAutoCommit(true);
        }
    }

    @Test
    void path1DirectAttachZeroJvmHopFromSqlite() throws Exception {
        Path out = tempDir.resolve("path1_sqlite_attach.parquet");
        ParquetWriteOptions opts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .sortByColumns("created_at", "id")
                .build();

        WriteResult res = directWriter.writeFromSqlite(
                sqliteDb,
                "SELECT id, tenant_id, status, customer_name, amount, created_at FROM src.orders WHERE status = 'PAID' AND tenant_id = 'tenant-alpha' AND amount >= 500.0",
                out,
                opts
        );

        assertEquals(expectedPaidAlphaRows, res.rowCount());
        assertEquals(expectedPaidAlphaRows, inspector.fastTotalRowCount(out));

        PreviewPage<Map<String, Object>> page = reader.previewPage(
                out,
                List.of("id", "customer_name"),
                FilterCondition.eq("id", 1L),
                List.of(),
                PageRequest.firstPage(5)
        );
        assertEquals(1, page.size());
        assertEquals("Çağrı Yılmaz", page.rows().get(0).get("customer_name"));
    }

    @Test
    void path2UniversalStreamingJdbcWithParamsAndConnectionStateRestore() throws Exception {
        Path out = tempDir.resolve("path2_jdbc_stream.parquet");
        ParquetWriteOptions opts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .sortByColumns("id")
                .chunkFlushSize(1_000)
                .build();

        try (Connection sqliteConn = DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath())) {
            assertTrue(sqliteConn.getAutoCommit());
            WriteResult res = jdbcWriter.exportQueryToParquet(
                    sqliteConn,
                    new StreamingQueryConfig(DatabaseDialect.SQLITE, 500, true, true),
                    "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders WHERE status = ? AND tenant_id = ? AND amount >= ?",
                    List.of("PAID", "tenant-alpha", 500.0d),
                    out,
                    opts
            );
            assertTrue(sqliteConn.getAutoCommit(), "Source connection autoCommit must remain restored");
            assertEquals(expectedPaidAlphaRows, res.rowCount());
            assertEquals(expectedPaidAlphaRows, inspector.fastTotalRowCount(out));

            PreviewPage<Map<String, Object>> page = reader.previewPage(
                    out,
                    List.of("id", "customer_name"),
                    FilterCondition.in("id", 1L, 2L, 3L),
                    List.of(SortSpec.asc("id")),
                    PageRequest.firstPage(10)
            );
            assertEquals(3, page.size());
            assertEquals("Çağrı Yılmaz", page.rows().get(0).get("customer_name"));
            assertEquals("Şebnem Öztürk", page.rows().get(1).get("customer_name"));
            assertEquals("İbrahim Gündoğdu", page.rows().get(2).get("customer_name"));
        }
    }

    @Test
    void path3BoundedChunkedMultiPartAndOutOfCoreMergedFromJdbc() throws Exception {
        Path multiPartDir = tempDir.resolve("path3_parts");
        ParquetWriteOptions chunkOpts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .chunkFlushSize(1_200) // 5,000 rows -> 1200 + 1200 + 1200 + 1200 + 200 = 5 parts
                .sortByColumns("created_at", "id")
                .build();

        try (Connection sqliteConn = DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath())) {
            WriteResult multiRes = jdbcWriter.exportQueryToChunkedParquet(
                    sqliteConn,
                    StreamingQueryConfig.forDialect(DatabaseDialect.SQLITE),
                    "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders",
                    List.of(),
                    multiPartDir,
                    chunkOpts,
                    false
            );
            assertEquals(totalSeedRows, multiRes.rowCount());
            assertEquals(5, multiRes.partFiles().size());

            PreviewPage<Map<String, Object>> multiPage = reader.previewPage(
                    multiPartDir,
                    List.of("id", "customer_name"),
                    FilterGroup.empty(),
                    List.of(SortSpec.asc("id")),
                    PageRequest.firstPage(3),
                    true,
                    false
            );
            assertEquals(totalSeedRows, multiPage.totalFilteredRows());
            assertEquals(1L, ((Number) multiPage.rows().get(0).get("id")).longValue());
        }

        // Now test Path 3B: merged single sorted file + zero leftover scratch dirs
        Path mergedOut = tempDir.resolve("path3_merged_sorted.parquet");
        try (Connection sqliteConn = DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath())) {
            WriteResult mergedRes = jdbcWriter.exportQueryToChunkedParquet(
                    sqliteConn,
                    StreamingQueryConfig.forDialect(DatabaseDialect.SQLITE),
                    "SELECT id, tenant_id, status, customer_name, amount, created_at FROM orders",
                    List.of(),
                    mergedOut,
                    chunkOpts,
                    true
            );
            assertEquals(totalSeedRows, mergedRes.rowCount());
            assertEquals(totalSeedRows, inspector.fastTotalRowCount(mergedOut));

            PreviewPage<Map<String, Object>> sortedCheck = reader.previewPage(
                    mergedOut,
                    List.of("id", "created_at"),
                    FilterGroup.empty(),
                    List.of(),
                    PageRequest.firstPage(100)
            );
            String prevTs = null;
            for (Map<String, Object> row : sortedCheck.rows()) {
                String ts = row.get("created_at").toString();
                if (prevTs != null) {
                    assertTrue(LocalDateTime.parse(ts).compareTo(LocalDateTime.parse(prevTs)) >= 0,
                            "Merged file must be globally sorted by created_at");
                }
                prevTs = ts;
            }
        }

        try (Stream<Path> leftover = Files.list(tempDir)) {
            assertTrue(leftover.noneMatch(p -> p.getFileName().toString().startsWith(".jdbc-chunk-scratch-")));
        }
    }

    @Test
    void path1PostgresAndMysqlInputValidation() {
        Path out = tempDir.resolve("unused.parquet");
        assertThrows(IllegalArgumentException.class, () ->
                directWriter.writeFromPostgres(" ", "SELECT 1", out));
        assertThrows(IllegalArgumentException.class, () ->
                directWriter.writeFromPostgres("host=localhost dbname=app", "", out));
        assertThrows(IllegalArgumentException.class, () ->
                directWriter.writeFromMysql(null, "SELECT 1", out));
        assertThrows(IllegalArgumentException.class, () ->
                directWriter.writeFromMysql("host=localhost database=app", "  ", out));
    }
}
