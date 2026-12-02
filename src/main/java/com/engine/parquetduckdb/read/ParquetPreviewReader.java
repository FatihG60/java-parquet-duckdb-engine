package com.engine.parquetduckdb.read;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SortSpec;
import org.duckdb.DuckDBConnection;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Thread-safe Parquet reader providing Top-N preview pagination (Offset &amp; Keyset cursor),
 * projection pushdown, column facet aggregation, and O(1)-RAM row streaming over
 * single Parquet files, glob patterns, and Hive-partitioned directories.
 *
 * <p>Every operation acquires an isolated session via {@link DuckDbConnectionManager#openSession()}
 * ({@code DuckDBConnection.duplicate()}).
 */
public final class ParquetPreviewReader {

    /**
     * Value/frequency bucket returned by {@link #computeColumnFacets}.
     */
    public record FacetBucket(Object value, long count) {
    }

    /**
     * Functional mapper for converting a {@link ResultSet} row into a domain object.
     */
    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    private final DuckDbConnectionManager connectionManager;
    private final ParquetMetadataInspector inspector;

    public ParquetPreviewReader(DuckDbConnectionManager connectionManager) {
        this(connectionManager, new ParquetMetadataInspector(connectionManager));
    }

    public ParquetPreviewReader(DuckDbConnectionManager connectionManager, ParquetMetadataInspector inspector) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.inspector = Objects.requireNonNull(inspector, "inspector must not be null");
    }

    /**
     * Executes a Top-N preview query over a Parquet file or directory (auto-enabling Hive partitioning
     * when {@code parquetPath} is a directory).
     */
    public PreviewPage<Map<String, Object>> previewPage(
            Path parquetPath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        boolean isDir = Files.isDirectory(parquetPath);
        return previewPage(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                selectColumns,
                filter,
                sorts,
                page,
                false,
                isDir
        );
    }

    /**
     * Executes a Top-N preview query over a Parquet file or directory with explicit filtered-count
     * and Hive-partitioning controls.
     */
    public PreviewPage<Map<String, Object>> previewPage(
            Path parquetPath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page,
            boolean includeFilteredCount,
            boolean hivePartitioning
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        return previewPage(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                selectColumns,
                filter,
                sorts,
                page,
                includeFilteredCount,
                hivePartitioning
        );
    }

    /**
     * Executes a Top-N preview query over a Parquet file path or glob expression.
     */
    public PreviewPage<Map<String, Object>> previewPage(
            String pathOrGlob,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page,
            boolean includeFilteredCount,
            boolean hivePartitioning
    ) throws SQLException {
        Objects.requireNonNull(page, "page must not be null");
        long startNs = System.nanoTime();
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);

        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            long totalUnfiltered = inspector.fastTotalRowCount(conn, pathOrGlob);
            Long totalFiltered = includeFilteredCount ? countFiltered(conn, qb, fromExpression, filter) : null;

            int requestedLimit = page.limit();
            int fetchLimit = requestedLimit == Integer.MAX_VALUE ? Integer.MAX_VALUE : requestedLimit + 1;
            PageRequest fetchPage = page.isOffset()
                    ? PageRequest.offset(fetchLimit, page.offset(), page.tieBreakerColumn())
                    : PageRequest.keyset(fetchLimit, page.cursor(), page.tieBreakerColumn());

            List<SortSpec> effectiveSorts = qb.effectiveSortSpecs(sorts, fetchPage);
            List<String> requestedCols = qb.validateColumns(selectColumns);
            List<String> fetchCols = computeFetchColumns(requestedCols, effectiveSorts);

            SafeQueryBuilder.BuiltQuery query = qb.buildSelect(fromExpression, fetchCols, filter, sorts, fetchPage);

            List<Map<String, Object>> rows = new ArrayList<>(Math.min(requestedLimit, 256));
            Map<String, Object> lastFullRow = null;
            List<String> resultColumns = requestedCols;
            boolean hasMore = false;

            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    int colCount = meta.getColumnCount();
                    List<String> fetchedNames = new ArrayList<>(colCount);
                    for (int i = 1; i <= colCount; i++) {
                        fetchedNames.add(meta.getColumnLabel(i));
                    }
                    if (resultColumns.isEmpty()) {
                        resultColumns = List.copyOf(fetchedNames);
                    }

                    while (rs.next()) {
                        if (rows.size() >= requestedLimit) {
                            hasMore = true;
                            break;
                        }
                        Map<String, Object> fullRow = readRowAsMap(rs, fetchedNames);
                        lastFullRow = fullRow;
                        if (requestedCols.isEmpty() || fetchedNames.size() == requestedCols.size()) {
                            rows.add(fullRow);
                        } else {
                            Map<String, Object> projected = new LinkedHashMap<>(requestedCols.size());
                            for (String col : requestedCols) {
                                projected.put(col, fullRow.get(col));
                            }
                            rows.add(Collections.unmodifiableMap(projected));
                        }
                    }
                }
            }

            PageRequest.KeysetCursor nextCursor = null;
            if (hasMore && lastFullRow != null && !effectiveSorts.isEmpty()) {
                List<Object> cursorValues = new ArrayList<>(effectiveSorts.size());
                for (SortSpec spec : effectiveSorts) {
                    cursorValues.add(lastFullRow.get(spec.column()));
                }
                nextCursor = PageRequest.KeysetCursor.ofValues(cursorValues);
            }

            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new PreviewPage<>(rows, nextCursor, totalUnfiltered, totalFiltered, elapsedMs, resultColumns);
        }
    }

    /**
     * Executes a strongly-typed {@link OrderRecord} Top-N preview query.
     */
    public PreviewPage<OrderRecord> previewOrderRecords(
            Path parquetPath,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        boolean isDir = Files.isDirectory(parquetPath);
        return previewOrderRecords(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                filter,
                sorts,
                page,
                false,
                isDir
        );
    }

    /**
     * Executes a strongly-typed {@link OrderRecord} Top-N preview query with full options.
     */
    public PreviewPage<OrderRecord> previewOrderRecords(
            String pathOrGlob,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page,
            boolean includeFilteredCount,
            boolean hivePartitioning
    ) throws SQLException {
        Objects.requireNonNull(page, "page must not be null");
        long startNs = System.nanoTime();
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);

        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            long totalUnfiltered = inspector.fastTotalRowCount(conn, pathOrGlob);
            Long totalFiltered = includeFilteredCount ? countFiltered(conn, qb, fromExpression, filter) : null;

            int requestedLimit = page.limit();
            int fetchLimit = requestedLimit == Integer.MAX_VALUE ? Integer.MAX_VALUE : requestedLimit + 1;
            PageRequest fetchPage = page.isOffset()
                    ? PageRequest.offset(fetchLimit, page.offset(), page.tieBreakerColumn())
                    : PageRequest.keyset(fetchLimit, page.cursor(), page.tieBreakerColumn());

            List<SortSpec> effectiveSorts = qb.effectiveSortSpecs(sorts, fetchPage);
            SafeQueryBuilder.BuiltQuery query = qb.buildSelect(
                    fromExpression,
                    OrderRecord.COLUMN_NAMES,
                    filter,
                    sorts,
                    fetchPage
            );

            List<OrderRecord> rows = new ArrayList<>(Math.min(requestedLimit, 256));
            OrderRecord lastRecord = null;
            boolean hasMore = false;

            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        if (rows.size() >= requestedLimit) {
                            hasMore = true;
                            break;
                        }
                        OrderRecord record = mapOrderRecord(rs);
                        rows.add(record);
                        lastRecord = record;
                    }
                }
            }

            PageRequest.KeysetCursor nextCursor = null;
            if (hasMore && lastRecord != null && !effectiveSorts.isEmpty()) {
                List<Object> cursorValues = new ArrayList<>(effectiveSorts.size());
                for (SortSpec spec : effectiveSorts) {
                    cursorValues.add(extractOrderRecordColumn(lastRecord, spec.column()));
                }
                nextCursor = PageRequest.KeysetCursor.ofValues(cursorValues);
            }

            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new PreviewPage<>(
                    rows,
                    nextCursor,
                    totalUnfiltered,
                    totalFiltered,
                    elapsedMs,
                    OrderRecord.COLUMN_NAMES
            );
        }
    }

    /**
     * Computes top-{@code limit} value frequency facets for {@code column} under an optional filter.
     */
    public List<FacetBucket> computeColumnFacets(
            Path parquetPath,
            String column,
            FilterNode filter,
            int limit
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        boolean isDir = Files.isDirectory(parquetPath);
        return computeColumnFacets(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                column,
                filter,
                limit,
                isDir
        );
    }

    /**
     * Computes top-{@code limit} value frequency facets for {@code column} under an optional filter.
     */
    public List<FacetBucket> computeColumnFacets(
            String pathOrGlob,
            String column,
            FilterNode filter,
            int limit,
            boolean hivePartitioning
    ) throws SQLException {
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            SafeQueryBuilder.BuiltQuery query = qb.buildFacetQuery(fromExpression, column, filter, limit);
            List<FacetBucket> buckets = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Object val = normalizeJdbcValue(rs.getObject(1));
                        long count = rs.getLong(2);
                        buckets.add(new FacetBucket(val, count));
                    }
                }
            }
            return List.copyOf(buckets);
        }
    }

    /**
     * Streams filtered and sorted rows in O(1) Java RAM to {@code rowConsumer}, returning the
     * total number of streamed rows.
     */
    public long streamFilteredRows(
            Path parquetPath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            Consumer<Map<String, Object>> rowConsumer
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        boolean isDir = Files.isDirectory(parquetPath);
        return streamFilteredRows(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                selectColumns,
                filter,
                sorts,
                isDir,
                rowConsumer
        );
    }

    /**
     * Streams filtered and sorted rows in O(1) Java RAM to {@code rowConsumer}, returning the
     * total number of streamed rows.
     */
    public long streamFilteredRows(
            String pathOrGlob,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            Consumer<Map<String, Object>> rowConsumer
    ) throws SQLException {
        Objects.requireNonNull(rowConsumer, "rowConsumer must not be null");
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            SafeQueryBuilder.BuiltQuery query = qb.buildSelectUnbounded(fromExpression, selectColumns, filter, sorts);
            long count = 0L;
            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    int colCount = meta.getColumnCount();
                    List<String> colNames = new ArrayList<>(colCount);
                    for (int i = 1; i <= colCount; i++) {
                        colNames.add(meta.getColumnLabel(i));
                    }
                    while (rs.next()) {
                        rowConsumer.accept(readRowAsMap(rs, colNames));
                        count++;
                    }
                }
            }
            return count;
        }
    }

    /**
     * Streams filtered and sorted {@link OrderRecord} rows in O(1) Java RAM to {@code rowConsumer}.
     */
    public long streamFilteredOrderRecords(
            Path parquetPath,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            Consumer<OrderRecord> rowConsumer
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        return streamFilteredOrderRecords(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                filter,
                sorts,
                hivePartitioning,
                rowConsumer
        );
    }

    /**
     * Streams filtered and sorted {@link OrderRecord} rows in O(1) Java RAM to {@code rowConsumer}.
     */
    public long streamFilteredOrderRecords(
            String pathOrGlob,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            Consumer<OrderRecord> rowConsumer
    ) throws SQLException {
        Objects.requireNonNull(rowConsumer, "rowConsumer must not be null");
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            SafeQueryBuilder.BuiltQuery query = qb.buildSelectUnbounded(
                    fromExpression,
                    OrderRecord.COLUMN_NAMES,
                    filter,
                    sorts
            );
            long count = 0L;
            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rowConsumer.accept(mapOrderRecord(rs));
                        count++;
                    }
                }
            }
            return count;
        }
    }

    /**
     * Opens a lazy {@link Stream} of filtered rows backed by an isolated DuckDB session.
     * Callers MUST close the returned {@link Stream} (for example with {@code try (var s = ...)}).
     */
    public Stream<Map<String, Object>> openRowStream(
            Path parquetPath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning
    ) throws SQLException {
        String pathOrGlob = ParquetMetadataInspector.resolvePathOrGlob(parquetPath);
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        DuckDBConnection conn = connectionManager.openSession();
        PreparedStatement ps = null;
        ResultSet rs = null;
        try {
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            SafeQueryBuilder.BuiltQuery query = qb.buildSelectUnbounded(fromExpression, selectColumns, filter, sorts);
            ps = conn.prepareStatement(query.sql());
            query.bind(ps);
            rs = ps.executeQuery();

            ResultSetMetaData meta = rs.getMetaData();
            int colCount = meta.getColumnCount();
            List<String> colNames = new ArrayList<>(colCount);
            for (int i = 1; i <= colCount; i++) {
                colNames.add(meta.getColumnLabel(i));
            }

            final ResultSet finalRs = rs;
            final PreparedStatement finalPs = ps;
            Spliterator<Map<String, Object>> spliterator = new Spliterators.AbstractSpliterator<>(
                    Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL) {
                @Override
                public boolean tryAdvance(Consumer<? super Map<String, Object>> action) {
                    try {
                        if (!finalRs.next()) {
                            return false;
                        }
                        action.accept(readRowAsMap(finalRs, colNames));
                        return true;
                    } catch (SQLException e) {
                        throw new IllegalStateException("Failed while streaming Parquet ResultSet", e);
                    }
                }
            };

            return StreamSupport.stream(spliterator, false).onClose(() -> {
                closeQuietly(finalRs);
                closeQuietly(finalPs);
                closeQuietly(conn);
            });
        } catch (SQLException | RuntimeException e) {
            closeQuietly(rs);
            closeQuietly(ps);
            closeQuietly(conn);
            throw e;
        }
    }

    /**
     * Maps the current {@link ResultSet} row (ordered per {@link OrderRecord#COLUMN_NAMES}) into an {@link OrderRecord}.
     */
    public static OrderRecord mapOrderRecord(ResultSet rs) throws SQLException {
        long id = rs.getLong(OrderRecord.COL_ID);
        Object eventObj = rs.getObject(OrderRecord.COL_EVENT_ID);
        UUID eventId = eventObj instanceof UUID u ? u : UUID.fromString(eventObj.toString());
        String tenantId = rs.getString(OrderRecord.COL_TENANT_ID);
        String status = rs.getString(OrderRecord.COL_STATUS);
        String region = rs.getString(OrderRecord.COL_REGION);
        String customerName = rs.getString(OrderRecord.COL_CUSTOMER_NAME);
        BigDecimal amount = rs.getBigDecimal(OrderRecord.COL_AMOUNT);
        Object discountObj = rs.getObject(OrderRecord.COL_DISCOUNT_RATE);
        Double discountRate = discountObj == null ? null : ((Number) discountObj).doubleValue();
        int itemCount = rs.getInt(OrderRecord.COL_ITEM_COUNT);
        boolean priority = rs.getBoolean(OrderRecord.COL_PRIORITY);
        Timestamp createdTs = rs.getTimestamp(OrderRecord.COL_CREATED_AT);
        LocalDateTime createdAt = createdTs != null ? createdTs.toLocalDateTime() : null;
        Date orderDt = rs.getDate(OrderRecord.COL_ORDER_DATE);
        LocalDate orderDate = orderDt != null ? orderDt.toLocalDate() : null;
        String metadataJson = rs.getString(OrderRecord.COL_METADATA_JSON);

        return new OrderRecord(
                id,
                eventId,
                tenantId,
                status,
                region,
                customerName,
                amount,
                discountRate,
                itemCount,
                priority,
                createdAt,
                orderDate,
                metadataJson
        );
    }

    private static long countFiltered(
            DuckDBConnection conn,
            SafeQueryBuilder qb,
            String fromExpression,
            FilterNode filter
    ) throws SQLException {
        SafeQueryBuilder.BuiltQuery countQuery = qb.buildCount(fromExpression, filter);
        try (PreparedStatement ps = conn.prepareStatement(countQuery.sql())) {
            countQuery.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static List<String> computeFetchColumns(List<String> requestedCols, List<SortSpec> effectiveSorts) {
        if (requestedCols.isEmpty()) {
            return List.of();
        }
        Set<String> needed = new LinkedHashSet<>(requestedCols);
        for (SortSpec sort : effectiveSorts) {
            needed.add(sort.column());
        }
        return List.copyOf(needed);
    }

    private static Map<String, Object> readRowAsMap(ResultSet rs, List<String> colNames) throws SQLException {
        Map<String, Object> row = new LinkedHashMap<>(colNames.size());
        for (int i = 0; i < colNames.size(); i++) {
            row.put(colNames.get(i), normalizeJdbcValue(rs.getObject(i + 1)));
        }
        return Collections.unmodifiableMap(row);
    }

    private static Object normalizeJdbcValue(Object raw) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof Timestamp ts) {
            return ts.toLocalDateTime();
        }
        if (raw instanceof Date d) {
            return d.toLocalDate();
        }
        return raw;
    }

    private static Object extractOrderRecordColumn(OrderRecord record, String column) {
        return switch (column) {
            case OrderRecord.COL_ID -> record.id();
            case OrderRecord.COL_EVENT_ID -> record.eventId();
            case OrderRecord.COL_TENANT_ID -> record.tenantId();
            case OrderRecord.COL_STATUS -> record.status();
            case OrderRecord.COL_REGION -> record.region();
            case OrderRecord.COL_CUSTOMER_NAME -> record.customerName();
            case OrderRecord.COL_AMOUNT -> record.amount();
            case OrderRecord.COL_DISCOUNT_RATE -> record.discountRate();
            case OrderRecord.COL_ITEM_COUNT -> record.itemCount();
            case OrderRecord.COL_PRIORITY -> record.priority();
            case OrderRecord.COL_CREATED_AT -> record.createdAt();
            case OrderRecord.COL_ORDER_DATE -> record.orderDate();
            case OrderRecord.COL_METADATA_JSON -> record.metadataJson();
            default -> throw new IllegalArgumentException("Unknown OrderRecord column: " + column);
        };
    }

    private static void closeQuietly(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception ignored) {
            }
        }
    }
}
