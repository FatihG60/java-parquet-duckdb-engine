package com.engine.parquetduckdb;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.model.RowGroupStats;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.FilterOp;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetReadFilterPreviewTest {

    @TempDir
    Path tempDir;

    private DuckDbConnectionManager connMgr;
    private DuckDbAppenderParquetWriter writer;
    private ParquetMetadataInspector inspector;
    private ParquetPreviewReader reader;

    private Path sortedFile;
    private Path unsortedFile;
    private List<OrderRecord> dataset;

    @BeforeEach
    void setUp() throws SQLException {
        DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
                .threads(4)
                .memoryLimit("1GB")
                .tempDirectory(tempDir.resolve("duckdb-spill"))
                .build();
        connMgr = new DuckDbConnectionManager(cfg);
        writer = new DuckDbAppenderParquetWriter(connMgr);
        inspector = new ParquetMetadataInspector(connMgr);
        reader = new ParquetPreviewReader(connMgr, inspector);

        dataset = new ArrayList<>(500);
        SyntheticOrderGenerator gen = SyntheticOrderGenerator.iterator(500, 42L);
        while (gen.hasNext()) {
            dataset.add(gen.next());
        }

        sortedFile = tempDir.resolve("sorted_500.parquet");
        unsortedFile = tempDir.resolve("unsorted_500.parquet");

        writer.writeStream(dataset.iterator(), sortedFile, ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .rowGroupSize(125)
                .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID)
                .build());

        writer.writeStream(dataset.iterator(), unsortedFile, ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .rowGroupSize(125)
                .build());
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connMgr != null) {
            connMgr.close();
        }
    }

    @Test
    void sqliRejectionOnColumnNamesAndSafeFilterValues() throws Exception {
        SafeQueryBuilder qb = SafeQueryBuilder.forOrderRecord();
        String from = SafeQueryBuilder.readParquetSource(sortedFile, false);

        // Column injection attempts must be rejected immediately
        List<String> maliciousCols = List.of(
                "id; DROP TABLE orders; --",
                "amount OR 1=1",
                "id\" FROM read_parquet('x') --",
                "unknown_column"
        );
        for (String badCol : maliciousCols) {
            assertThrows(IllegalArgumentException.class, () -> qb.quoteIdentifier(badCol));
            assertThrows(IllegalArgumentException.class, () ->
                    qb.buildSelect(from, List.of(badCol), FilterGroup.empty(), List.of(), PageRequest.firstPage(10)));
            assertThrows(IllegalArgumentException.class, () ->
                    reader.previewPage(sortedFile, List.of(OrderRecord.COL_ID),
                            FilterCondition.eq(badCol, "x"), List.of(), PageRequest.firstPage(10)));
            assertThrows(IllegalArgumentException.class, () ->
                    reader.previewPage(sortedFile, List.of(OrderRecord.COL_ID),
                            FilterGroup.empty(), List.of(SortSpec.asc(badCol)), PageRequest.firstPage(10)));
            assertThrows(IllegalArgumentException.class, () ->
                    reader.previewPage(sortedFile, List.of(OrderRecord.COL_ID),
                            FilterGroup.empty(), List.of(SortSpec.asc(OrderRecord.COL_ID)),
                            PageRequest.offset(10, 0, badCol)));
            assertThrows(IllegalArgumentException.class, () ->
                    reader.computeColumnFacets(sortedFile, badCol, FilterGroup.empty(), 10));
        }

        // Malicious SQL payloads inside filter VALUES must be safely parameterized / escaped
        Path specialFile = tempDir.resolve("special_chars.parquet");
        OrderRecord specialRow = new OrderRecord(
                1L, UUID.randomUUID(), "tenant-sec", "PAID", "tr-istanbul",
                "100%_'\\; DROP TABLE orders; --",
                new BigDecimal("10.0000"), null, 1, false,
                LocalDateTime.of(2025, 1, 1, 12, 0), LocalDate.of(2025, 1, 1), null);
        writer.writeStream(Stream.of(specialRow), specialFile);

        PreviewPage<OrderRecord> eqMatch = reader.previewOrderRecords(
                specialFile,
                FilterCondition.eq(OrderRecord.COL_CUSTOMER_NAME, "100%_'\\; DROP TABLE orders; --"),
                List.of(),
                PageRequest.firstPage(10));
        assertEquals(1, eqMatch.size());

        PreviewPage<OrderRecord> likeEscapedMatch = reader.previewOrderRecords(
                specialFile,
                FilterCondition.contains(OrderRecord.COL_CUSTOMER_NAME, "%_'\\"),
                List.of(),
                PageRequest.firstPage(10));
        assertEquals(1, likeEscapedMatch.size());

        // Non-matching LIKE wildcard injection must NOT match because % and _ are escaped
        PreviewPage<OrderRecord> wildcardBypassAttempt = reader.previewOrderRecords(
                specialFile,
                FilterCondition.startsWith(OrderRecord.COL_CUSTOMER_NAME, "999%"),
                List.of(),
                PageRequest.firstPage(10));
        assertEquals(0, wildcardBypassAttempt.size());
    }

    @Test
    void everyFilterOpAndNestedAndOrWorkAccurately() throws Exception {
        // EQ
        long expectedEq = dataset.stream().filter(r -> "tenant-alpha".equals(r.tenantId())).count();
        assertFilteredCount(FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"), expectedEq);

        // NEQ
        long expectedNeq = dataset.stream().filter(r -> !"PAID".equals(r.status())).count();
        assertFilteredCount(FilterCondition.neq(OrderRecord.COL_STATUS, "PAID"), expectedNeq);

        // GT / GTE / LT / LTE
        BigDecimal threshold = new BigDecimal("1500.0000");
        assertFilteredCount(FilterCondition.gt(OrderRecord.COL_AMOUNT, threshold),
                dataset.stream().filter(r -> r.amount().compareTo(threshold) > 0).count());
        assertFilteredCount(FilterCondition.gte(OrderRecord.COL_AMOUNT, threshold),
                dataset.stream().filter(r -> r.amount().compareTo(threshold) >= 0).count());
        assertFilteredCount(FilterCondition.lt(OrderRecord.COL_AMOUNT, threshold),
                dataset.stream().filter(r -> r.amount().compareTo(threshold) < 0).count());
        assertFilteredCount(FilterCondition.lte(OrderRecord.COL_AMOUNT, threshold),
                dataset.stream().filter(r -> r.amount().compareTo(threshold) <= 0).count());

        // BETWEEN
        LocalDate d1 = LocalDate.of(2024, 6, 1);
        LocalDate d2 = LocalDate.of(2025, 3, 31);
        assertFilteredCount(FilterCondition.between(OrderRecord.COL_ORDER_DATE, d1, d2),
                dataset.stream().filter(r -> !r.orderDate().isBefore(d1) && !r.orderDate().isAfter(d2)).count());

        // IN & NOT_IN (non-empty and empty)
        assertFilteredCount(FilterCondition.in(OrderRecord.COL_REGION, "tr-istanbul", "eu-central"),
                dataset.stream().filter(r -> r.region().equals("tr-istanbul") || r.region().equals("eu-central")).count());
        assertFilteredCount(FilterCondition.notIn(OrderRecord.COL_STATUS, "CANCELLED", "REFUNDED"),
                dataset.stream().filter(r -> !r.status().equals("CANCELLED") && !r.status().equals("REFUNDED")).count());
        assertFilteredCount(FilterCondition.in(OrderRecord.COL_STATUS, List.of()), 0L);
        assertFilteredCount(FilterCondition.notIn(OrderRecord.COL_STATUS, List.of()), dataset.size());

        // CONTAINS & STARTS_WITH with Turkish UTF-8
        assertFilteredCount(FilterCondition.contains(OrderRecord.COL_CUSTOMER_NAME, "ğr"),
                dataset.stream().filter(r -> r.customerName() != null && r.customerName().contains("ğr")).count());
        assertFilteredCount(FilterCondition.startsWith(OrderRecord.COL_CUSTOMER_NAME, "Şebnem"),
                dataset.stream().filter(r -> r.customerName() != null && r.customerName().startsWith("Şebnem")).count());

        // IS_NULL & IS_NOT_NULL
        assertFilteredCount(FilterCondition.isNull(OrderRecord.COL_DISCOUNT_RATE),
                dataset.stream().filter(r -> r.discountRate() == null).count());
        assertFilteredCount(FilterCondition.isNotNull(OrderRecord.COL_DISCOUNT_RATE),
                dataset.stream().filter(r -> r.discountRate() != null).count());

        // Nested AND / OR
        FilterNode complex = FilterGroup.or(
                FilterGroup.and(
                        FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                        FilterCondition.of(OrderRecord.COL_PRIORITY, FilterOp.EQ, true)
                ),
                FilterGroup.and(
                        FilterCondition.eq(OrderRecord.COL_REGION, "tr-istanbul"),
                        FilterCondition.isNull(OrderRecord.COL_DISCOUNT_RATE),
                        FilterCondition.gte(OrderRecord.COL_ITEM_COUNT, 10)
                )
        );
        long expectedComplex = dataset.stream().filter(r ->
                ("tenant-alpha".equals(r.tenantId()) && r.priority())
                        || ("tr-istanbul".equals(r.region()) && r.discountRate() == null && r.itemCount() >= 10)
        ).count();
        assertFilteredCount(complex, expectedComplex);

        // Empty OR group must evaluate to false (0 rows)
        assertFilteredCount(FilterGroup.or(List.of()), 0L);
    }

    @Test
    void multiColumnSortWithNullsFirstAndNullsLast() throws Exception {
        // NULLS_FIRST on nullable discount_rate
        PreviewPage<OrderRecord> nullsFirst = reader.previewOrderRecords(
                sortedFile,
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_DISCOUNT_RATE, SortSpec.NullsOrder.NULLS_FIRST),
                        SortSpec.asc(OrderRecord.COL_ID)),
                PageRequest.firstPage(10));
        assertNull(nullsFirst.rows().get(0).discountRate());

        // NULLS_LAST on nullable discount_rate
        PreviewPage<OrderRecord> nullsLast = reader.previewOrderRecords(
                sortedFile,
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_DISCOUNT_RATE, SortSpec.NullsOrder.NULLS_LAST),
                        SortSpec.asc(OrderRecord.COL_ID)),
                PageRequest.firstPage(10));
        assertNotNull(nullsLast.rows().get(0).discountRate());

        // Verify trailing rows with NULLS_LAST are indeed null
        long nonNullCount = dataset.stream().filter(r -> r.discountRate() != null).count();
        PreviewPage<OrderRecord> tail = reader.previewOrderRecords(
                sortedFile,
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_DISCOUNT_RATE, SortSpec.NullsOrder.NULLS_LAST),
                        SortSpec.asc(OrderRecord.COL_ID)),
                PageRequest.offset(20, nonNullCount));
        assertFalse(tail.isEmpty());
        assertTrue(tail.rows().stream().allMatch(r -> r.discountRate() == null));
    }

    @Test
    void offsetAndKeysetPaginationAreExactlyEquivalent() throws Exception {
        FilterNode filter = FilterGroup.and(
                FilterCondition.in(OrderRecord.COL_STATUS, "PAID", "DELIVERED", "SHIPPED"),
                FilterCondition.gte(OrderRecord.COL_AMOUNT, new BigDecimal("100.0000"))
        );

        // Case 1: Non-null multi-column sort (uses fast row-tuple keyset comparison)
        List<SortSpec> tupleSorts = List.of(
                SortSpec.asc(OrderRecord.COL_CREATED_AT),
                SortSpec.asc(OrderRecord.COL_TENANT_ID)
        );
        verifyOffsetVsKeysetEquivalence(filter, tupleSorts, 37);

        // Case 2: Mixed direction + nullable column with NULLS_FIRST (uses lexicographic expansion)
        List<SortSpec> nullableNullsFirstSorts = List.of(
                SortSpec.desc(OrderRecord.COL_DISCOUNT_RATE, SortSpec.NullsOrder.NULLS_FIRST),
                SortSpec.asc(OrderRecord.COL_AMOUNT)
        );
        verifyOffsetVsKeysetEquivalence(filter, nullableNullsFirstSorts, 41);

        // Case 3: Nullable column with NULLS_LAST (exercises OR col IS NULL branch in keyset)
        List<SortSpec> nullableNullsLastSorts = List.of(
                SortSpec.asc(OrderRecord.COL_DISCOUNT_RATE, SortSpec.NullsOrder.NULLS_LAST),
                SortSpec.desc(OrderRecord.COL_CREATED_AT)
        );
        verifyOffsetVsKeysetEquivalence(filter, nullableNullsLastSorts, 43);
    }

    @Test
    void projectionPushdownReturnsOnlyRequestedColumns() throws Exception {
        List<String> requested = List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME);
        PreviewPage<Map<String, Object>> page = reader.previewPage(
                sortedFile,
                requested,
                FilterCondition.isNotNull(OrderRecord.COL_CUSTOMER_NAME),
                List.of(SortSpec.desc(OrderRecord.COL_CREATED_AT), SortSpec.asc(OrderRecord.COL_TENANT_ID)),
                PageRequest.keysetFirst(15),
                false,
                false
        );
        assertEquals(15, page.size());
        assertEquals(requested, page.columns());
        assertNotNull(page.nextCursor());
        assertEquals(3, page.nextCursor().values().size()); // created_at, tenant_id, id
        for (Map<String, Object> row : page.rows()) {
            assertEquals(new LinkedHashSet<>(requested), row.keySet());
        }
    }

    @Test
    void metadataInspectorRowGroupStatsAndExplainVerifySortingPruning() throws Exception {
        assertEquals(500L, inspector.fastTotalRowCount(sortedFile));

        List<ColumnMeta> schema = inspector.readSchema(sortedFile);
        assertEquals(OrderRecord.COLUMN_NAMES.size(), schema.size());
        assertEquals(OrderRecord.ALLOWED_COLUMNS, inspector.readAllowedColumns(sortedFile));

        // DuckDB clamps Parquet ROW_GROUP_SIZE to vector-aligned blocks (~2048+ rows); write 10,000 rows with rowGroupSize=2500
        Path multiRgSorted = tempDir.resolve("multi_rg_sorted.parquet");
        Path multiRgUnsorted = tempDir.resolve("multi_rg_unsorted.parquet");
        writer.writeStream(SyntheticOrderGenerator.iterator(10_000L, 42L), multiRgSorted,
                ParquetWriteOptions.builder()
                        .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                        .rowGroupSize(2_500L)
                        .sortByColumns(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID)
                        .build());
        writer.writeStream(SyntheticOrderGenerator.iterator(10_000L, 42L), multiRgUnsorted,
                ParquetWriteOptions.builder()
                        .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                        .rowGroupSize(2_500L)
                        .build());

        ParquetFileOverview sortedOverview = inspector.inspect(multiRgSorted);
        ParquetFileOverview unsortedOverview = inspector.inspect(multiRgUnsorted);
        assertTrue(sortedOverview.numRowGroups() >= 2,
                "Expected >= 2 row groups for 10,000 rows at rowGroupSize=2500, got: " + sortedOverview.numRowGroups());
        assertEquals(sortedOverview.numRowGroups(), unsortedOverview.numRowGroups());

        // Verify sorted created_at row-group min/max intervals are monotonic
        List<RowGroupStats> sortedCreatedAtStats = sortedOverview.rowGroupStats().stream()
                .filter(s -> OrderRecord.COL_CREATED_AT.equals(s.pathInSchema()))
                .toList();
        assertEquals(sortedOverview.numRowGroups(), sortedCreatedAtStats.size());
        for (int i = 1; i < sortedCreatedAtStats.size(); i++) {
            LocalDateTime prevMax = LocalDateTime.parse(sortedCreatedAtStats.get(i - 1).maxValue().replace(' ', 'T'));
            LocalDateTime currMin = LocalDateTime.parse(sortedCreatedAtStats.get(i).minValue().replace(' ', 'T'));
            assertFalse(currMin.isBefore(prevMax),
                    "Expected monotonic created_at row group zone maps: prevMax=" + prevMax + ", currMin=" + currMin);
        }

        SafeQueryBuilder qb = inspector.createQueryBuilder(multiRgSorted, false);
        String explain = inspector.explainPlan(
                qb,
                SafeQueryBuilder.readParquetSource(multiRgSorted, false),
                List.of(OrderRecord.COL_ID, OrderRecord.COL_AMOUNT),
                FilterCondition.between(OrderRecord.COL_CREATED_AT,
                        LocalDateTime.of(2025, 1, 1, 0, 0),
                        LocalDateTime.of(2025, 1, 15, 0, 0)),
                List.of(SortSpec.asc(OrderRecord.COL_CREATED_AT)),
                PageRequest.firstPage(10)
        );
        assertTrue(explain.contains("READ_PARQUET") && explain.contains("Filters:"),
                "Expected READ_PARQUET with pushed-down Filters in EXPLAIN plan:\n" + explain);

        String explainAnalyze = inspector.explainAnalyze(
                qb,
                SafeQueryBuilder.readParquetSource(multiRgSorted, false),
                List.of(OrderRecord.COL_ID),
                FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                List.of(),
                PageRequest.firstPage(5)
        );
        assertFalse(explainAnalyze.isBlank());
    }

    @Test
    void eightThreadConcurrentReadsViaDuplicate() throws Exception {
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Callable<Integer>> tasks = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final int idx = i;
            tasks.add(() -> {
                ready.countDown();
                go.await();
                int total = 0;
                PreviewPage<OrderRecord> page = reader.previewOrderRecords(
                        sortedFile,
                        FilterCondition.eq(OrderRecord.COL_TENANT_ID, idx % 2 == 0 ? "tenant-alpha" : "tenant-beta"),
                        List.of(SortSpec.desc(OrderRecord.COL_AMOUNT)),
                        PageRequest.firstPage(20));
                total += page.size();

                List<ParquetPreviewReader.FacetBucket> facets = reader.computeColumnFacets(
                        sortedFile, OrderRecord.COL_STATUS, FilterGroup.empty(), 10);
                assertFalse(facets.isEmpty());

                try (Stream<Map<String, Object>> s = reader.openRowStream(
                        sortedFile,
                        List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID),
                        FilterCondition.eq(OrderRecord.COL_PRIORITY, true),
                        List.of(SortSpec.asc(OrderRecord.COL_ID)),
                        false)) {
                    total += (int) s.count();
                }
                return total;
            });
        }

        List<Future<Integer>> futures = new ArrayList<>();
        for (Callable<Integer> t : tasks) {
            futures.add(pool.submit(t));
        }
        ready.await();
        go.countDown();

        for (Future<Integer> f : futures) {
            assertTrue(f.get() > 0);
        }
        pool.shutdown();
    }

    private void assertFilteredCount(FilterNode filter, long expectedCount) throws SQLException {
        PreviewPage<Map<String, Object>> page = reader.previewPage(
                sortedFile,
                List.of(OrderRecord.COL_ID),
                filter,
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                PageRequest.firstPage(10),
                true,
                false
        );
        assertEquals(expectedCount, page.totalFilteredRows(), "Mismatch for filter: " + filter);
    }

    private void verifyOffsetVsKeysetEquivalence(FilterNode filter, List<SortSpec> sorts, int pageSize) throws SQLException {
        List<OrderRecord> offsetAll = new ArrayList<>();
        List<OrderRecord> keysetAll = new ArrayList<>();

        long offset = 0L;
        while (true) {
            PreviewPage<OrderRecord> p = reader.previewOrderRecords(
                    sortedFile, filter, sorts, PageRequest.offset(pageSize, offset, OrderRecord.COL_ID));
            offsetAll.addAll(p.rows());
            if (!p.hasNext()) {
                break;
            }
            offset += p.size();
        }

        PageRequest.KeysetCursor cursor = null;
        while (true) {
            PageRequest req = cursor == null
                    ? PageRequest.keysetFirst(pageSize)
                    : PageRequest.keyset(pageSize, cursor, OrderRecord.COL_ID);
            PreviewPage<OrderRecord> p = reader.previewOrderRecords(sortedFile, filter, sorts, req);
            keysetAll.addAll(p.rows());
            if (!p.hasNext()) {
                break;
            }
            cursor = p.nextCursor();
        }

        assertFalse(offsetAll.isEmpty());
        assertEquals(offsetAll.size(), keysetAll.size(), "Total row counts differ for sorts=" + sorts);
        assertEquals(offsetAll, keysetAll, "Offset and Keyset pagination results diverged for sorts=" + sorts);
    }
}
