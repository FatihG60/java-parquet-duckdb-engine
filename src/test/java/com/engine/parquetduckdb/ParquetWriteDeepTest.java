package com.engine.parquetduckdb;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.model.SnapshotManifest;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.ChunkedMultiFileParquetWriter;
import com.engine.parquetduckdb.write.DirectSqlParquetWriter;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.SnapshotLifecycleManager;
import com.engine.parquetduckdb.write.WriteResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetWriteDeepTest {

    @TempDir
    Path tempDir;

    private DuckDbConnectionManager connMgr;
    private DuckDbAppenderParquetWriter appenderWriter;
    private ChunkedMultiFileParquetWriter chunkedWriter;
    private DirectSqlParquetWriter directSqlWriter;
    private ParquetMetadataInspector inspector;
    private ParquetPreviewReader reader;

    @BeforeEach
    void setUp() throws SQLException {
        DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
                .threads(4)
                .memoryLimit("1GB")
                .tempDirectory(tempDir.resolve("duckdb-spill"))
                .build();
        connMgr = new DuckDbConnectionManager(cfg);
        appenderWriter = new DuckDbAppenderParquetWriter(connMgr);
        chunkedWriter = new ChunkedMultiFileParquetWriter(connMgr);
        directSqlWriter = new DirectSqlParquetWriter(connMgr);
        inspector = new ParquetMetadataInspector(connMgr);
        reader = new ParquetPreviewReader(connMgr, inspector);
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connMgr != null) {
            connMgr.close();
        }
    }

    @Test
    void appenderStreamsAllTypesNullsAndTurkishUtf8SortedRoundTrip() throws Exception {
        List<OrderRecord> input = List.of(
                new OrderRecord(
                        3L, UUID.fromString("33333333-3333-4333-8333-333333333333"),
                        "tenant-beta", "SHIPPED", "tr-istanbul", "İbrahim Gündoğdu",
                        new BigDecimal("1999.955"), null, 4, true,
                        LocalDateTime.of(2025, 3, 15, 14, 30, 5), LocalDate.of(2025, 3, 15), null),
                new OrderRecord(
                        1L, UUID.fromString("11111111-1111-4111-8111-111111111111"),
                        "tenant-alpha", "PAID", "tr-istanbul", "Çağrı Yılmaz",
                        new BigDecimal("125.5"), 0.125d, 2, false,
                        LocalDateTime.of(2024, 11, 20, 9, 10, 0), LocalDate.of(2024, 11, 20), "{\"lang\":\"tr\"}"),
                new OrderRecord(
                        2L, UUID.fromString("22222222-2222-4222-8222-222222222222"),
                        "tenant-alpha", "DELIVERED", "eu-central", "Şebnem Öztürk",
                        new BigDecimal("42.0000"), 0.0d, 1, true,
                        LocalDateTime.of(2025, 3, 15, 14, 30, 5), LocalDate.of(2025, 3, 15), "{\"tier\":\"vip\"}"),
                new OrderRecord(
                        4L, UUID.fromString("44444444-4444-4444-8444-444444444444"),
                        "tenant-gamma", "PENDING", "us-east", null,
                        new BigDecimal("0.0001"), 0.25d, 10, false,
                        LocalDateTime.of(2025, 1, 1, 0, 0, 0), LocalDate.of(2025, 1, 1), "{\"note\":\"O'Brien\"}")
        );

        Path outFile = tempDir.resolve("sub'dir").resolve("orders_all_types.parquet");
        ParquetWriteOptions opts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .zstdLevel(3)
                .rowGroupSize(250_000)
                .chunkFlushSize(2) // force multiple flushes
                .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID)
                .overwrite(true)
                .build();

        WriteResult wr = appenderWriter.writeStream(input.stream(), outFile, opts);
        assertEquals(4L, wr.rowCount());
        assertTrue(Files.exists(outFile));
        assertTrue(wr.totalBytes() > 0);
        assertEquals(List.of(outFile), wr.partFiles());
        assertNoTempFiles(outFile.getParent());

        PreviewPage<OrderRecord> readBack = reader.previewOrderRecords(
                outFile, FilterGroup.empty(), List.of(), PageRequest.firstPage(10));
        assertEquals(4, readBack.size());
        // Physical file order was sorted by (created_at, tenant_id): id=1 (2024-11-20), id=4 (2025-01-01),
        // id=2 (2025-03-15, tenant-alpha), id=3 (2025-03-15, tenant-beta)
        List<OrderRecord> rows = readBack.rows();
        assertEquals(1L, rows.get(0).id());
        assertEquals("Çağrı Yılmaz", rows.get(0).customerName());
        assertEquals(new BigDecimal("125.5000"), rows.get(0).amount());
        assertEquals(0.125d, rows.get(0).discountRate());
        assertEquals("{\"lang\":\"tr\"}", rows.get(0).metadataJson());

        assertEquals(4L, rows.get(1).id());
        assertNull(rows.get(1).customerName());
        assertEquals(new BigDecimal("0.0001"), rows.get(1).amount());
        assertEquals("{\"note\":\"O'Brien\"}", rows.get(1).metadataJson());

        assertEquals(2L, rows.get(2).id());
        assertEquals("Şebnem Öztürk", rows.get(2).customerName());
        assertTrue(rows.get(2).priority());

        assertEquals(3L, rows.get(3).id());
        assertEquals("İbrahim Gündoğdu", rows.get(3).customerName());
        assertEquals(new BigDecimal("1999.9550"), rows.get(3).amount());
        assertNull(rows.get(3).discountRate());
        assertNull(rows.get(3).metadataJson());
    }

    @Test
    void appenderEmptyStreamProducesSchemaValidEmptyParquet() throws Exception {
        Path outFile = tempDir.resolve("empty.parquet");
        WriteResult wr = appenderWriter.writeStream(Stream.<OrderRecord>empty(), outFile);
        assertEquals(0L, wr.rowCount());
        assertTrue(Files.exists(outFile));
        assertEquals(0L, inspector.fastTotalRowCount(outFile));
        assertEquals(OrderRecord.COLUMN_NAMES.size(), inspector.readSchema(outFile).size());
    }

    @Test
    void atomicCommitRejectsExistingTargetWhenOverwriteFalse() throws Exception {
        Path outFile = tempDir.resolve("atomic.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(10), outFile);
        long firstSize = Files.size(outFile);

        ParquetWriteOptions noOverwrite = ParquetWriteOptions.builder().overwrite(false).build();
        assertThrows(UncheckedIOException.class, () ->
                appenderWriter.writeStream(SyntheticOrderGenerator.iterator(20), outFile, noOverwrite));

        assertEquals(10L, inspector.fastTotalRowCount(outFile));
        assertEquals(firstSize, Files.size(outFile));
        assertNoTempFiles(tempDir);
    }

    @Test
    void jdbcResultSetFromSqliteStreamsToParquetWithNullsAndTurkishUtf8() throws Exception {
        Path sqliteFile = tempDir.resolve("orders_jdbc.sqlite");
        Path parquetOut = tempDir.resolve("from_sqlite_rs.parquet");

        try (Connection sqliteConn = DriverManager.getConnection("jdbc:sqlite:" + sqliteFile.toAbsolutePath());
             Statement st = sqliteConn.createStatement()) {
            st.execute("""
                    CREATE TABLE demo_orders (
                        id INTEGER PRIMARY KEY,
                        tenant_id TEXT NOT NULL,
                        customer_name TEXT,
                        amount REAL NOT NULL,
                        payload BLOB
                    )
                    """);
            try (PreparedStatement ps = sqliteConn.prepareStatement(
                    "INSERT INTO demo_orders (id, tenant_id, customer_name, amount, payload) VALUES (?, ?, ?, ?, ?)")) {
                ps.setLong(1, 101L);
                ps.setString(2, "tenant-tr");
                ps.setString(3, "Çağrı Yılmaz");
                ps.setDouble(4, 345.67);
                ps.setBytes(5, "veri-ığüşöç".getBytes(StandardCharsets.UTF_8));
                ps.addBatch();

                ps.setLong(1, 102L);
                ps.setString(2, "tenant-tr");
                ps.setString(3, "Şebnem Öztürk");
                ps.setDouble(4, 999.0);
                ps.setNull(5, java.sql.Types.BLOB);
                ps.addBatch();

                ps.setLong(1, 103L);
                ps.setString(2, "tenant-eu");
                ps.setNull(3, java.sql.Types.VARCHAR);
                ps.setDouble(4, 12.5);
                ps.setBytes(5, new byte[]{1, 2, 3});
                ps.addBatch();

                ps.executeBatch();
            }

            ParquetWriteOptions opts = ParquetWriteOptions.builder()
                    .chunkFlushSize(2)
                    .sortByColumns("id")
                    .build();

            try (ResultSet rs = st.executeQuery(
                    "SELECT id, tenant_id, customer_name, amount, payload FROM demo_orders ORDER BY id DESC")) {
                WriteResult wr = appenderWriter.writeFromJdbcResultSet(rs, parquetOut, opts);
                assertEquals(3L, wr.rowCount());
            }
        }

        PreviewPage<Map<String, Object>> page = reader.previewPage(
                parquetOut, List.of(), FilterGroup.empty(), List.of(SortSpec.asc("id")),
                PageRequest.firstPage(10), false, false);
        assertEquals(3, page.size());
        assertEquals("Çağrı Yılmaz", page.rows().get(0).get("customer_name"));
        assertEquals("Şebnem Öztürk", page.rows().get(1).get("customer_name"));
        assertNull(page.rows().get(2).get("customer_name"));
        assertNull(page.rows().get(1).get("payload"));
    }

    @Test
    void chunkedMultiFilePartsAndOutOfCoreSortedWorkCleanly() throws Exception {
        Path partsDir = tempDir.resolve("chunked_parts");
        ParquetWriteOptions chunkOpts = ParquetWriteOptions.builder()
                .chunkFlushSize(100)
                .rowGroupSize(50)
                .sortByColumns(OrderRecord.COL_ID)
                .build();

        WriteResult partsResult = chunkedWriter.writeChunkedParts(
                SyntheticOrderGenerator.iterator(350), partsDir, chunkOpts);
        assertEquals(350L, partsResult.rowCount());
        assertEquals(4, partsResult.partFiles().size());
        assertEquals(350L, inspector.fastTotalRowCount(partsDir));
        assertNoTempFiles(tempDir);

        Path mergedFile = tempDir.resolve("out_of_core_sorted.parquet");
        ParquetWriteOptions mergeOpts = ParquetWriteOptions.builder()
                .chunkFlushSize(100)
                .rowGroupSize(120)
                .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_ID)
                .build();
        WriteResult mergedResult = chunkedWriter.writeOutOfCoreSorted(
                SyntheticOrderGenerator.iterator(350), mergedFile, mergeOpts);
        assertEquals(350L, mergedResult.rowCount());
        assertEquals(350L, inspector.fastTotalRowCount(mergedFile));

        List<OrderRecord> all = new ArrayList<>();
        reader.streamFilteredOrderRecords(mergedFile, FilterGroup.empty(), List.of(), false, all::add);
        assertEquals(350, all.size());
        for (int i = 1; i < all.size(); i++) {
            OrderRecord prev = all.get(i - 1);
            OrderRecord curr = all.get(i);
            int cmp = prev.createdAt().compareTo(curr.createdAt());
            if (cmp == 0) {
                cmp = Long.compare(prev.id(), curr.id());
            }
            assertTrue(cmp <= 0, "Expected global sort order across merged chunks at index " + i);
        }
    }

    @Test
    void chunkedHivePartitionedWriterAndReaderIntegration() throws Exception {
        Path hiveDir = tempDir.resolve("hive_orders");
        ParquetWriteOptions emptyPartOpts = ParquetWriteOptions.builder().build();
        assertThrows(IllegalArgumentException.class, () ->
                chunkedWriter.writeHivePartitioned(SyntheticOrderGenerator.iterator(10), hiveDir, emptyPartOpts));

        ParquetWriteOptions hiveOpts = ParquetWriteOptions.builder()
                .chunkFlushSize(120)
                .partitionByColumns(OrderRecord.COL_TENANT_ID)
                .sortByColumns(OrderRecord.COL_CREATED_AT)
                .build();

        WriteResult wr = chunkedWriter.writeHivePartitioned(
                SyntheticOrderGenerator.iterator(300), hiveDir, hiveOpts);
        assertEquals(300L, wr.rowCount());
        assertTrue(wr.partFiles().size() >= 2);
        assertEquals(300L, inspector.fastTotalRowCount(hiveDir));

        PreviewPage<Map<String, Object>> alphaPage = reader.previewPage(
                hiveDir,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_CUSTOMER_NAME),
                FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                PageRequest.firstPage(500),
                true,
                true
        );
        assertTrue(alphaPage.size() > 0);
        assertEquals(alphaPage.size(), alphaPage.totalFilteredRows());
        assertTrue(alphaPage.rows().stream().allMatch(r -> "tenant-alpha".equals(r.get(OrderRecord.COL_TENANT_ID))));
    }

    @Test
    void directSqlWriterCoversSqlParamsCsvJsonParquetAndSqlite() throws Exception {
        Path baseParquet = tempDir.resolve("base.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(200), baseParquet);

        // 1. Parameterized SQL -> Parquet
        Path filteredParquet = tempDir.resolve("direct_filtered.parquet");
        ParquetWriteOptions zstdOpts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .sortByColumns(OrderRecord.COL_ID)
                .build();
        WriteResult sqlRes = directSqlWriter.writeFromSql(
                "SELECT id, tenant_id, customer_name, amount FROM read_parquet(?) WHERE tenant_id = ? AND amount >= ?",
                List.of(DuckDbEngineConfig.toDuckDbSqlPath(baseParquet), "tenant-alpha", new BigDecimal("500.0000")),
                filteredParquet,
                zstdOpts
        );
        assertTrue(sqlRes.rowCount() > 0);
        assertEquals(sqlRes.rowCount(), inspector.fastTotalRowCount(filteredParquet));

        // 2. CSV -> Parquet
        Path csvFile = tempDir.resolve("sample.csv");
        Files.writeString(csvFile,
                "id,customer_name,amount\n1,Çağrı Yılmaz,100.50\n2,İbrahim Gündoğdu,250.75\n",
                StandardCharsets.UTF_8);
        Path csvParquet = tempDir.resolve("from_csv.parquet");
        WriteResult csvRes = directSqlWriter.writeFromCsv(csvFile, csvParquet);
        assertEquals(2L, csvRes.rowCount());

        // 3. NDJSON -> Parquet
        Path jsonFile = tempDir.resolve("sample.ndjson");
        Files.writeString(jsonFile,
                "{\"id\":1,\"name\":\"Şebnem Öztürk\"}\n{\"id\":2,\"name\":\"Gökhan Çelik\"}\n",
                StandardCharsets.UTF_8);
        Path jsonParquet = tempDir.resolve("from_json.parquet");
        WriteResult jsonRes = directSqlWriter.writeFromJson(jsonFile, jsonParquet);
        assertEquals(2L, jsonRes.rowCount());

        // 4. Parquet -> Parquet re-compression
        Path snappyOut = tempDir.resolve("recompressed_snappy.parquet");
        ParquetWriteOptions snappyOpts = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.SNAPPY)
                .sortByColumns(OrderRecord.COL_ID)
                .build();
        WriteResult reRes = directSqlWriter.writeFromParquet(baseParquet, snappyOut, snappyOpts);
        assertEquals(200L, reRes.rowCount());
        ParquetFileOverview ov = inspector.inspect(snappyOut);
        assertTrue(ov.rowGroupStats().stream().allMatch(s -> "SNAPPY".equalsIgnoreCase(s.compression())));

        // 5. SQLite direct ATTACH -> Parquet
        Path sqliteDb = tempDir.resolve("direct_attach.sqlite");
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + sqliteDb.toAbsolutePath());
             Statement st = c.createStatement()) {
            st.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, price REAL)");
            st.execute("INSERT INTO items VALUES (1, 'Çağrı', 150.0), (2, 'Şebnem', 50.0)");
        }
        Path sqliteOut1 = tempDir.resolve("sqlite_table.parquet");
        WriteResult sq1 = directSqlWriter.writeFromSqlite(sqliteDb, "items", sqliteOut1);
        assertEquals(2L, sq1.rowCount());

        Path sqliteOut2 = tempDir.resolve("sqlite_query.parquet");
        WriteResult sq2 = directSqlWriter.writeFromSqlite(
                sqliteDb, "SELECT id, label, price FROM src.items WHERE price > 100", sqliteOut2);
        assertEquals(1L, sq2.rowCount());
    }

    @Test
    void snapshotLifecycleManagerSingleFlightAndTtlEviction() throws Exception {
        Path baseParquet = tempDir.resolve("snapshot_source.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(150), baseParquet);

        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T10:00:00Z"));
        Path snapshotDir = tempDir.resolve("snapshots");
        SnapshotLifecycleManager mgr = new SnapshotLifecycleManager(connMgr, snapshotDir, clock);

        String sql = "SELECT * FROM read_parquet(" + DuckDbEngineConfig.toDuckDbSqlPathLiteral(baseParquet)
                + ") WHERE tenant_id = ?";
        List<Object> params = List.of("tenant-alpha");
        ParquetWriteOptions opts = ParquetWriteOptions.defaults();
        String cacheKey = SnapshotLifecycleManager.computeCacheKey(sql, params, opts);
        assertEquals(cacheKey, SnapshotLifecycleManager.computeCacheKey(sql, params, opts));

        AtomicInteger producerCalls = new AtomicInteger(0);
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Callable<SnapshotManifest>> tasks = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            tasks.add(() -> {
                ready.countDown();
                go.await();
                return mgr.getOrCreateSnapshot(
                        cacheKey,
                        SnapshotManifest.sha256Hex(sql),
                        opts,
                        Duration.ofSeconds(60),
                        Map.of("env", "test"),
                        targetPath -> {
                            producerCalls.incrementAndGet();
                            try {
                                Thread.sleep(50);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                            }
                            return directSqlWriter.writeFromSql(sql, params, targetPath, opts);
                        }
                );
            });
        }

        List<Future<SnapshotManifest>> futures = new ArrayList<>();
        for (Callable<SnapshotManifest> t : tasks) {
            futures.add(pool.submit(t));
        }
        ready.await();
        go.countDown();

        List<SnapshotManifest> manifests = new ArrayList<>();
        for (Future<SnapshotManifest> f : futures) {
            manifests.add(f.get());
        }
        pool.shutdown();

        assertEquals(1, producerCalls.get(), "Single-flight must invoke producer exactly once");
        assertEquals(0, mgr.inFlightCount());
        SnapshotManifest first = manifests.get(0);
        for (SnapshotManifest m : manifests) {
            assertEquals(first, m);
        }
        assertEquals(SnapshotManifest.sha256File(first.parquetFilePath()), first.sha256Checksum());
        assertTrue(mgr.findValidManifest(cacheKey).isPresent());
        assertEquals(1, mgr.listManifests().size());
        assertNoTempFiles(snapshotDir);

        // Advance clock past TTL (60s)
        clock.set(Instant.parse("2026-12-02T10:01:05Z"));
        assertEquals(Optional.empty(), mgr.findValidManifest(cacheKey));
        int evicted = mgr.evictExpired();
        assertEquals(1, evicted);
        assertFalse(Files.exists(first.parquetFilePath()));
        assertEquals(0, mgr.listManifests().size());

        // Re-create via direct SQL overload and verify invalidate()
        SnapshotManifest recreated = mgr.getOrCreateSnapshot(sql, params, opts, Duration.ofMinutes(5), Map.of());
        assertTrue(Files.exists(recreated.parquetFilePath()));
        assertTrue(mgr.invalidate(recreated.cacheKey()));
        assertFalse(Files.exists(recreated.parquetFilePath()));
        assertArrayEquals(new Object[0], mgr.listManifests().toArray());
    }

    private static void assertNoTempFiles(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> s = Files.list(dir)) {
            List<Path> leftovers = s.filter(p -> {
                String name = p.getFileName().toString();
                return name.contains(".tmp") || name.contains("-stage-");
            }).toList();
            assertTrue(leftovers.isEmpty(), "Found leftover temp files: " + leftovers);
        }
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> now;

        MutableClock(Instant initial) {
            this.now = new AtomicReference<>(initial);
        }

        void set(Instant next) {
            now.set(next);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }
}
