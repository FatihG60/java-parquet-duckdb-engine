package com.engine.parquetduckdb.demo;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.export.ExportOptions;
import com.engine.parquetduckdb.export.ExportResult;
import com.engine.parquetduckdb.export.StreamingParquetExporter;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.model.RowGroupStats;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.WriteResult;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

/**
 * End-to-end CLI benchmark and feature showcase for the Java Parquet + DuckDB Engine.
 *
 * <p>Usage: {@code ParquetDuckDbDeepDemo [rowCount]} (defaults to {@code 1_000_000} rows).
 */
public final class ParquetDuckDbDeepDemo {

    private static final long DEFAULT_ROW_COUNT = 1_000_000L;
    private static final long ROW_GROUP_SIZE = 250_000L;

    private ParquetDuckDbDeepDemo() {
    }

    public static void main(String[] args) throws Exception {
        long rowCount = DEFAULT_ROW_COUNT;
        if (args != null && args.length > 0 && !args[0].isBlank()) {
            rowCount = Long.parseLong(args[0].replace("_", "").trim());
            if (rowCount < 1) {
                throw new IllegalArgumentException("rowCount must be >= 1, got: " + rowCount);
            }
        }

        Path workDir = Files.createTempDirectory("parquet-duckdb-deep-demo-");
        Path spillDir = workDir.resolve("duckdb-spill");
        try {
            runDemo(rowCount, workDir, spillDir);
        } finally {
            deleteRecursivelyQuietly(workDir);
        }
    }

    private static void runDemo(long rowCount, Path workDir, Path spillDir) throws Exception {
        System.out.println("=========================================================================");
        System.out.printf(Locale.ROOT, " Java Parquet + DuckDB Deep Demo (rows=%,d, rowGroupSize=%,d)%n",
                rowCount, ROW_GROUP_SIZE);
        System.out.println("=========================================================================");

        String memoryLimit = rowCount >= 5_000_000L ? "4GB" : "2GB";
        String maxSpillSize = rowCount >= 5_000_000L ? "16GB" : "4GB";
        DuckDbEngineConfig config = DuckDbEngineConfig.builder()
                .threads(Math.max(2, Runtime.getRuntime().availableProcessors()))
                .memoryLimit(memoryLimit)
                .tempDirectory(spillDir)
                .maxTempDirectorySize(maxSpillSize)
                .preserveInsertionOrder(false)
                .enableObjectCache(true)
                .parquetMetadataCache(true)
                .build();

        try (DuckDbConnectionManager connMgr = new DuckDbConnectionManager(config)) {
            DuckDbAppenderParquetWriter appenderWriter = new DuckDbAppenderParquetWriter(connMgr);
            ParquetMetadataInspector inspector = new ParquetMetadataInspector(connMgr);
            ParquetPreviewReader reader = new ParquetPreviewReader(connMgr, inspector);
            StreamingParquetExporter exporter = new StreamingParquetExporter(connMgr, inspector);

            Path sortedFile = workDir.resolve("orders_sorted.parquet");
            Path unsortedFile = workDir.resolve("orders_unsorted.parquet");

            // 1. Write sorted (created_at, tenant_id) + unsorted baseline
            System.out.println("\n[1] WRITE BENCHMARK: ZSTD + ROW_GROUP_SIZE=" + ROW_GROUP_SIZE);
            ParquetWriteOptions sortedOpts = ParquetWriteOptions.builder()
                    .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                    .zstdLevel(3)
                    .rowGroupSize(ROW_GROUP_SIZE)
                    .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID)
                    .chunkFlushSize(100_000)
                    .overwrite(true)
                    .build();

            ParquetWriteOptions unsortedOpts = ParquetWriteOptions.builder()
                    .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                    .zstdLevel(3)
                    .rowGroupSize(ROW_GROUP_SIZE)
                    .chunkFlushSize(100_000)
                    .overwrite(true)
                    .build();

            WriteResult sortedWrite = appenderWriter.writeStream(
                    SyntheticOrderGenerator.iterator(rowCount), sortedFile, sortedOpts);
            WriteResult unsortedWrite = appenderWriter.writeStream(
                    SyntheticOrderGenerator.iterator(rowCount), unsortedFile, unsortedOpts);

            ParquetFileOverview sortedOverview = inspector.inspect(sortedFile);
            ParquetFileOverview unsortedOverview = inspector.inspect(unsortedFile);

            printWriteSummary("Sorted (created_at, tenant_id)", sortedWrite, sortedOverview);
            printWriteSummary("Unsorted Baseline             ", unsortedWrite, unsortedOverview);
            printHeapUsage("after write");

            // 2. Per-row-group zone-map min/max ranges
            System.out.println("\n[2] PER-ROW-GROUP ZONE-MAP MIN/MAX RANGES (created_at & tenant_id)");
            printZoneMaps("Sorted", sortedOverview.rowGroupStats());
            printZoneMaps("Unsorted", unsortedOverview.rowGroupStats());

            // 3. Fast footer row count (<1 ms)
            System.out.println("\n[3] FAST FOOTER ROW COUNT (parquet_file_metadata)");
            long warmCount = inspector.fastTotalRowCount(sortedFile);
            inspector.fastTotalRowCount(sortedFile);
            inspector.fastTotalRowCount(sortedFile);
            long minFooterNs = Long.MAX_VALUE;
            long sumFooterNs = 0L;
            long footerCount = 0L;
            for (int i = 0; i < 5; i++) {
                long t0 = System.nanoTime();
                footerCount = inspector.fastTotalRowCount(sortedFile);
                long dt = System.nanoTime() - t0;
                minFooterNs = Math.min(minFooterNs, dt);
                sumFooterNs += dt;
            }
            System.out.printf(Locale.ROOT,
                    "  Footer rows: %,d (min: %.3f ms, avg: %.3f ms, cold count=%,d)%n",
                    footerCount, minFooterNs / 1_000_000.0, (sumFooterNs / 5.0) / 1_000_000.0, warmCount);

            // 4. Filtered + Sorted Top-N Preview (Offset vs Keyset)
            System.out.println("\n[4] FILTERED + SORTED TOP-N PREVIEW (OFFSET vs KEYSET CURSOR)");
            FilterNode previewFilter = FilterGroup.and(
                    FilterCondition.in(OrderRecord.COL_STATUS, "PAID", "DELIVERED"),
                    FilterCondition.gte(OrderRecord.COL_AMOUNT, new BigDecimal("500.0000"))
            );
            List<SortSpec> previewSort = List.of(
                    SortSpec.asc(OrderRecord.COL_CREATED_AT),
                    SortSpec.asc(OrderRecord.COL_TENANT_ID)
            );
            List<String> previewCols = List.of(
                    OrderRecord.COL_ID,
                    OrderRecord.COL_TENANT_ID,
                    OrderRecord.COL_STATUS,
                    OrderRecord.COL_CUSTOMER_NAME,
                    OrderRecord.COL_AMOUNT,
                    OrderRecord.COL_CREATED_AT
            );

            PreviewPage<Map<String, Object>> page1 = reader.previewPage(
                    sortedFile, previewCols, previewFilter, previewSort,
                    PageRequest.keysetFirst(10), true, false);
            System.out.printf(Locale.ROOT, "  Page 1 (keysetFirst): rows=%d, filteredTotal=%,d, unfiltered=%,d, elapsed=%d ms%n",
                    page1.size(), page1.totalFilteredRows(), page1.totalUnfilteredRows(), page1.elapsedMs());
            if (!page1.isEmpty()) {
                System.out.println("  Sample row[0]: " + page1.rows().get(0));
            }

            long filteredTotal = page1.totalFilteredRows() != null ? page1.totalFilteredRows() : 0L;
            long deepOffset = Math.min(Math.max(200_000L, filteredTotal / 2L), Math.max(0L, filteredTotal - 10L));
            PreviewPage<Map<String, Object>> deepOffsetPage = reader.previewPage(
                    sortedFile, previewCols, previewFilter, previewSort,
                    PageRequest.offset(10, deepOffset, OrderRecord.COL_ID), false, false);

            // Deep keyset seek: seek near the same position using cursor from deepOffset - 10 or page 2 equivalence
            PageRequest.KeysetCursor deepCursor = null;
            if (!deepOffsetPage.isEmpty()) {
                Map<String, Object> anchor = deepOffsetPage.rows().get(0);
                deepCursor = PageRequest.KeysetCursor.ofValues(
                        anchor.get(OrderRecord.COL_CREATED_AT),
                        anchor.get(OrderRecord.COL_TENANT_ID),
                        anchor.get(OrderRecord.COL_ID)
                );
            }
            PreviewPage<Map<String, Object>> deepKeysetPage = deepCursor != null
                    ? reader.previewPage(sortedFile, previewCols, previewFilter, previewSort,
                    PageRequest.keyset(10, deepCursor, OrderRecord.COL_ID), false, false)
                    : deepOffsetPage;

            PageRequest.KeysetCursor cursor = page1.nextCursor();
            PreviewPage<Map<String, Object>> keysetPage2 = cursor != null
                    ? reader.previewPage(sortedFile, previewCols, previewFilter, previewSort,
                    PageRequest.keyset(10, cursor, OrderRecord.COL_ID), false, false)
                    : page1;
            PreviewPage<Map<String, Object>> offsetPage2 = reader.previewPage(
                    sortedFile, previewCols, previewFilter, previewSort,
                    PageRequest.offset(10, 10, OrderRecord.COL_ID), false, false);
            boolean exactMatch = offsetPage2.rows().equals(keysetPage2.rows());
            System.out.printf(Locale.ROOT,
                    "  Page 2 Offset vs Keyset exact match: %s (offsetMs=%d, keysetMs=%d) | Deep seek@%,d: offsetMs=%d, keysetMs=%d (rows=%d)%n",
                    exactMatch, offsetPage2.elapsedMs(), keysetPage2.elapsedMs(),
                    deepOffset, deepOffsetPage.elapsedMs(), deepKeysetPage.elapsedMs(), deepKeysetPage.size());

            // 5. Column Facets
            System.out.println("\n[5] COLUMN FACETS");
            List<ParquetPreviewReader.FacetBucket> statusFacets = reader.computeColumnFacets(
                    sortedFile, OrderRecord.COL_STATUS, FilterGroup.empty(), 10);
            System.out.println("  status facets: " + statusFacets);
            List<ParquetPreviewReader.FacetBucket> regionFacets = reader.computeColumnFacets(
                    sortedFile, OrderRecord.COL_REGION,
                    FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"), 10);
            System.out.println("  region facets (tenant-alpha): " + regionFacets);

            // 6. EXPLAIN Pruning Comparison (Sorted vs Unsorted)
            System.out.println("\n[6] EXPLAIN & ZONE-MAP PRUNING COMPARISON (SORTED vs UNSORTED)");
            FilterNode narrowRangeFilter = FilterGroup.and(
                    FilterCondition.between(OrderRecord.COL_CREATED_AT,
                            LocalDateTime.of(2025, 6, 15, 0, 0, 0),
                            LocalDateTime.of(2025, 6, 18, 0, 0, 0)),
                    FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha")
            );
            SafeQueryBuilder qb = inspector.createQueryBuilder(sortedFile, false);
            String sortedExplain = inspector.explainPlan(
                    qb, SafeQueryBuilder.readParquetSource(sortedFile, false),
                    previewCols, narrowRangeFilter, previewSort, PageRequest.firstPage(20));
            String unsortedExplain = inspector.explainPlan(
                    qb, SafeQueryBuilder.readParquetSource(unsortedFile, false),
                    previewCols, narrowRangeFilter, previewSort, PageRequest.firstPage(20));

            long sStart = System.nanoTime();
            PreviewPage<Map<String, Object>> sortedRangeRes = reader.previewPage(
                    sortedFile, previewCols, narrowRangeFilter, previewSort,
                    PageRequest.firstPage(20), true, false);
            long sElapsedMs = (System.nanoTime() - sStart) / 1_000_000L;

            long uStart = System.nanoTime();
            PreviewPage<Map<String, Object>> unsortedRangeRes = reader.previewPage(
                    unsortedFile, previewCols, narrowRangeFilter, previewSort,
                    PageRequest.firstPage(20), true, false);
            long uElapsedMs = (System.nanoTime() - uStart) / 1_000_000L;

            System.out.printf(Locale.ROOT, "  Narrow 3-day window matched %,d rows | Sorted query: %d ms | Unsorted query: %d ms%n",
                    sortedRangeRes.totalFilteredRows(), sElapsedMs, uElapsedMs);
            System.out.println("  --- EXPLAIN (Sorted) ---");
            System.out.println(indent(sortedExplain, "    "));
            System.out.println("  --- EXPLAIN (Unsorted) ---");
            System.out.println(indent(unsortedExplain, "    "));

            // 7. Concurrent 8-thread read benchmark via duplicate()
            System.out.println("\n[7] CONCURRENT 8-THREAD READ BENCHMARK (via DuckDBConnection.duplicate())");
            runConcurrentReadBenchmark(reader, sortedFile);

            // 8. Streaming Exports (.parquet, .csv.gz, .ndjson, .xlsx fastexcel vs .xlsx DuckDB native)
            System.out.println("\n[8] STREAMING EXPORTS (FILTERED + SORTED SLICE)");
            FilterNode exportFilter = FilterGroup.and(
                    FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                    FilterCondition.eq(OrderRecord.COL_PRIORITY, true)
            );
            List<SortSpec> exportSort = List.of(SortSpec.desc(OrderRecord.COL_CREATED_AT));
            List<String> exportCols = List.of(
                    OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_STATUS,
                    OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT, OrderRecord.COL_CREATED_AT
            );

            ExportResult parquetExport = exporter.exportToFile(
                    sortedFile, exportCols, exportFilter, exportSort,
                    ExportOptions.parquetZstd(), workDir.resolve("export_slice.parquet"));
            ExportResult csvGzExport = exporter.exportToFile(
                    sortedFile, exportCols, exportFilter, exportSort,
                    ExportOptions.csvGzip(), workDir.resolve("export_slice.csv.gz"));
            ExportResult ndjsonExport = exporter.exportToFile(
                    sortedFile, exportCols, exportFilter, exportSort,
                    ExportOptions.ndjson(), workDir.resolve("export_slice.ndjson"));
            ExportResult fastExcelExport = exporter.exportToFile(
                    sortedFile, exportCols, exportFilter, exportSort,
                    ExportOptions.xlsx("Siparisler"), workDir.resolve("export_slice_fastexcel.xlsx"));
            ExportResult duckDbExcelExport = exporter.exportToFile(
                    sortedFile, exportCols, exportFilter, exportSort,
                    ExportOptions.xlsxDuckDbNative("Siparisler"), workDir.resolve("export_slice_duckdb.xlsx"));

            printExportResult(parquetExport);
            printExportResult(csvGzExport);
            printExportResult(ndjsonExport);
            printExportResult(fastExcelExport);
            printExportResult(duckDbExcelExport);
            printHeapUsage("after exports");

            // 9. JDBC SQLite ResultSet -> Parquet Streaming Demo
            System.out.println("\n[9] JDBC SQLITE ResultSet -> PARQUET STREAMING DEMO");
            runSqliteJdbcDemo(workDir, appenderWriter, reader);
        }

        System.out.println("\n=========================================================================");
        System.out.println(" Demo completed cleanly.");
        System.out.println("=========================================================================");
    }

    private static void printWriteSummary(String label, WriteResult wr, ParquetFileOverview ov) {
        double mb = wr.totalBytes() / (1024.0 * 1024.0);
        System.out.printf(Locale.ROOT,
                "  %s -> rows=%,d | time=%d ms | throughput=%,.0f rows/sec | size=%.2f MB (%,d bytes) | rowGroups=%d | compressionRatio=%.2fx%n",
                label, wr.rowCount(), wr.elapsedMs(), wr.rowsPerSecond(), mb, wr.totalBytes(),
                ov.numRowGroups(), ov.compressionRatio());
    }

    private static void printZoneMaps(String label, List<RowGroupStats> stats) {
        System.out.println("  " + label + " RowGroup zone-maps:");
        List<RowGroupStats> filtered = new ArrayList<>();
        long maxRgId = -1L;
        for (RowGroupStats s : stats) {
            if (OrderRecord.COL_CREATED_AT.equals(s.pathInSchema())
                    || OrderRecord.COL_TENANT_ID.equals(s.pathInSchema())) {
                filtered.add(s);
                maxRgId = Math.max(maxRgId, s.rowGroupId());
            }
        }
        long totalGroups = maxRgId + 1L;
        boolean summarize = totalGroups > 8L;
        boolean ellipsisPrinted = false;
        for (RowGroupStats s : filtered) {
            long rg = s.rowGroupId();
            if (!summarize || rg < 3L || rg >= totalGroups - 2L) {
                System.out.printf(Locale.ROOT, "    RG#%d %-10s rows=%,7d | min=%-26s | max=%s%n",
                        rg, s.pathInSchema(), s.rowGroupNumRows(), s.minValue(), s.maxValue());
            } else if (!ellipsisPrinted) {
                System.out.printf(Locale.ROOT, "    ... (%d middle row groups RG#3..RG#%d omitted) ...%n",
                        totalGroups - 5L, totalGroups - 3L);
                ellipsisPrinted = true;
            }
        }
    }

    private static void printHeapUsage(String stage) {
        Runtime rt = Runtime.getRuntime();
        long usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L);
        long totalMb = rt.totalMemory() / (1024L * 1024L);
        long maxMb = rt.maxMemory() / (1024L * 1024L);
        System.out.printf(Locale.ROOT, "  JVM Heap (%s): used=%d MB / committed=%d MB / max=%d MB%n",
                stage, usedMb, totalMb, maxMb);
    }

    private static void runConcurrentReadBenchmark(ParquetPreviewReader reader, Path sortedFile) throws Exception {
        final int threads = 8;
        final int queriesPerThread = 5;
        final String[] tenants = {"tenant-alpha", "tenant-beta", "tenant-gamma", "tenant-delta"};

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Callable<Long>> tasks = new ArrayList<>(threads);

        for (int t = 0; t < threads; t++) {
            final int tid = t;
            tasks.add(() -> {
                ready.countDown();
                go.await();
                long rowsObserved = 0L;
                for (int q = 0; q < queriesPerThread; q++) {
                    String tenant = tenants[(tid + q) % tenants.length];
                    FilterNode filter = FilterGroup.and(
                            FilterCondition.eq(OrderRecord.COL_TENANT_ID, tenant),
                            FilterCondition.gte(OrderRecord.COL_AMOUNT, new BigDecimal("100.0000"))
                    );
                    PreviewPage<Map<String, Object>> page = reader.previewPage(
                            sortedFile,
                            List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT),
                            filter,
                            List.of(SortSpec.desc(OrderRecord.COL_AMOUNT)),
                            PageRequest.firstPage(25),
                            false,
                            false
                    );
                    rowsObserved += page.size();
                }
                return rowsObserved;
            });
        }

        List<Future<Long>> futures = new ArrayList<>(threads);
        for (Callable<Long> task : tasks) {
            futures.add(pool.submit(task));
        }
        ready.await();
        long startNs = System.nanoTime();
        go.countDown();

        long totalRowsFetched = 0L;
        for (Future<Long> f : futures) {
            totalRowsFetched += f.get();
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
        pool.shutdown();

        int totalQueries = threads * queriesPerThread;
        double qps = (totalQueries * 1000.0) / elapsedMs;
        System.out.printf(Locale.ROOT,
                "  8 threads x %d queries = %d concurrent queries in %d ms (%.1f queries/sec, %d rows returned)%n",
                queriesPerThread, totalQueries, elapsedMs, qps, totalRowsFetched);
    }

    private static void printExportResult(ExportResult res) {
        System.out.printf(Locale.ROOT, "  Export %-12s -> file=%s | rows=%,d | bytes=%,d | time=%d ms%n",
                res.format(), res.outputFile().getFileName(), res.rowCount(), res.bytesWritten(), res.elapsedMs());
    }

    private static void runSqliteJdbcDemo(
            Path workDir,
            DuckDbAppenderParquetWriter appenderWriter,
            ParquetPreviewReader reader
    ) throws Exception {
        Path sqliteDb = workDir.resolve("demo_orders.sqlite");
        Path sqliteOut = workDir.resolve("from_sqlite_jdbc.parquet");
        String sqliteUrl = "jdbc:sqlite:" + sqliteDb.toAbsolutePath();

        boolean sqliteJdbcAvailable;
        try {
            Class.forName("org.sqlite.JDBC");
            sqliteJdbcAvailable = true;
        } catch (ClassNotFoundException ignored) {
            sqliteJdbcAvailable = false;
        }

        if (sqliteJdbcAvailable) {
            try (Connection sqliteConn = DriverManager.getConnection(sqliteUrl);
                 Statement st = sqliteConn.createStatement()) {
                st.execute("""
                        CREATE TABLE demo_orders (
                            id INTEGER PRIMARY KEY,
                            tenant_id TEXT NOT NULL,
                            customer_name TEXT,
                            amount REAL NOT NULL,
                            created_at TEXT NOT NULL
                        )
                        """);
                try (PreparedStatement ps = sqliteConn.prepareStatement(
                        "INSERT INTO demo_orders (id, tenant_id, customer_name, amount, created_at) VALUES (?, ?, ?, ?, ?)")) {
                    Object[][] rows = {
                            {1L, "tenant-alpha", "Çağrı Yılmaz", 1250.75, "2025-05-10T10:15:30"},
                            {2L, "tenant-beta", "Şebnem Öztürk", 499.90, "2025-05-11T14:20:00"},
                            {3L, "tenant-gamma", "İbrahim Gündoğdu", 3400.00, "2025-05-12T08:05:45"},
                            {4L, "tenant-alpha", null, 89.50, "2025-05-13T19:45:10"}
                    };
                    for (Object[] r : rows) {
                        ps.setLong(1, (Long) r[0]);
                        ps.setString(2, (String) r[1]);
                        if (r[2] == null) {
                            ps.setNull(3, java.sql.Types.VARCHAR);
                        } else {
                            ps.setString(3, (String) r[2]);
                        }
                        ps.setDouble(4, (Double) r[3]);
                        ps.setString(5, (String) r[4]);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                try (ResultSet rs = st.executeQuery(
                        "SELECT id, tenant_id, customer_name, amount, created_at FROM demo_orders ORDER BY id")) {
                    WriteResult res = appenderWriter.writeFromJdbcResultSet(rs, sqliteOut);
                    PreviewPage<Map<String, Object>> check = reader.previewPage(
                            sqliteOut, List.of(), FilterGroup.empty(), List.of(SortSpec.asc("id")),
                            PageRequest.firstPage(10), false, false);
                    System.out.printf(Locale.ROOT,
                            "  SQLite JDBC ResultSet -> Parquet: rows=%d, bytes=%d, time=%d ms, verifiedRows=%d (sample=%s)%n",
                            res.rowCount(), res.totalBytes(), res.elapsedMs(), check.size(), check.rows().get(0));
                }
            }
        } else {
            // sqlite-jdbc is test-scoped in pom.xml when invoked via default compile classpath `mvn exec:java`;
            // create the SQLite file via DuckDB's SQLite connector and stream its JDBC ResultSet -> Parquet.
            try (Connection duckConn = DriverManager.getConnection("jdbc:duckdb:");
                 Statement st = duckConn.createStatement()) {
                st.execute("ATTACH " + DuckDbEngineConfig.toDuckDbSqlPathLiteral(sqliteDb) + " AS sq_demo (TYPE SQLITE)");
                st.execute("""
                        CREATE TABLE sq_demo.demo_orders (
                            id BIGINT,
                            tenant_id VARCHAR,
                            customer_name VARCHAR,
                            amount DECIMAL(18,4),
                            created_at TIMESTAMP
                        )
                        """);
                st.execute("""
                        INSERT INTO sq_demo.demo_orders VALUES
                        (1, 'tenant-alpha', 'Çağrı Yılmaz', 1250.7500, TIMESTAMP '2025-05-10 10:15:30'),
                        (2, 'tenant-beta', 'Şebnem Öztürk', 499.9000, TIMESTAMP '2025-05-11 14:20:00'),
                        (3, 'tenant-gamma', 'İbrahim Gündoğdu', 3400.0000, TIMESTAMP '2025-05-12 08:05:45'),
                        (4, 'tenant-alpha', NULL, 89.5000, TIMESTAMP '2025-05-13 19:45:10')
                        """);
                try (ResultSet rs = st.executeQuery(
                        "SELECT id, tenant_id, customer_name, amount, created_at FROM sq_demo.demo_orders ORDER BY id")) {
                    WriteResult res = appenderWriter.writeFromJdbcResultSet(rs, sqliteOut);
                    PreviewPage<Map<String, Object>> check = reader.previewPage(
                            sqliteOut, List.of(), FilterGroup.empty(), List.of(SortSpec.asc("id")),
                            PageRequest.firstPage(10), false, false);
                    System.out.printf(Locale.ROOT,
                            "  SQLite (DuckDB ATTACH) ResultSet -> Parquet: rows=%d, bytes=%d, time=%d ms, verifiedRows=%d (sample=%s)%n",
                            res.rowCount(), res.totalBytes(), res.elapsedMs(), check.size(), check.rows().get(0));
                }
            }
        }
    }

    private static String indent(String text, String prefix) {
        StringBuilder sb = new StringBuilder();
        for (String line : text.split("\\R")) {
            sb.append(prefix).append(line).append('\n');
        }
        return sb.toString().stripTrailing();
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
