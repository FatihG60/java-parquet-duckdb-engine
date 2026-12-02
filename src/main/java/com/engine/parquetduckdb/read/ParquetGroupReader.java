package com.engine.parquetduckdb.read;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.GroupSpec;
import com.engine.parquetduckdb.query.MetricSpec;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SearchSpec;
import org.duckdb.DuckDBConnection;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thread-safe Parquet {@code GROUP BY} aggregation reader backed by DuckDB JDBC sessions.
 */
public final class ParquetGroupReader {

    /**
     * Resolved metric definition in a {@link GroupPage} response.
     */
    public record ResolvedMetric(String column, MetricSpec.AggOp agg, String alias) {
    }

    /**
     * Immutable result of a {@code GROUP BY} aggregation query.
     */
    public record GroupPage(
            List<Map<String, Object>> buckets,
            List<String> groupBy,
            List<ResolvedMetric> metrics,
            long totalGroups,
            long elapsedMs
    ) {
        public GroupPage {
            buckets = buckets == null ? List.of() : List.copyOf(buckets);
            groupBy = groupBy == null ? List.of() : List.copyOf(groupBy);
            metrics = metrics == null ? List.of() : List.copyOf(metrics);
        }
    }

    private final DuckDbConnectionManager connectionManager;
    private final ParquetMetadataInspector inspector;

    public ParquetGroupReader(DuckDbConnectionManager connectionManager) {
        this(connectionManager, new ParquetMetadataInspector(connectionManager));
    }

    public ParquetGroupReader(DuckDbConnectionManager connectionManager, ParquetMetadataInspector inspector) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.inspector = Objects.requireNonNull(inspector, "inspector must not be null");
    }

    public GroupPage groupAggregate(
            Path parquetPath,
            SearchSpec search,
            FilterNode filter,
            GroupSpec groupSpec
    ) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        boolean isDir = Files.isDirectory(parquetPath);
        return groupAggregate(
                ParquetMetadataInspector.resolvePathOrGlob(parquetPath),
                search,
                filter,
                groupSpec,
                isDir
        );
    }

    public GroupPage groupAggregate(
            String pathOrGlob,
            SearchSpec search,
            FilterNode filter,
            GroupSpec groupSpec,
            boolean hivePartitioning
    ) throws SQLException {
        Objects.requireNonNull(groupSpec, "groupSpec must not be null");
        long startNs = System.nanoTime();
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);

        try (DuckDBConnection conn = connectionManager.openSession()) {
            List<ColumnMeta> schema = inspector.readSchema(conn, pathOrGlob);
            SafeQueryBuilder qb = inspector.createQueryBuilder(conn, pathOrGlob, hivePartitioning);
            FilterNode effectiveFilter = qb.combineFilterAndSearch(filter, search, schema);
            SafeQueryBuilder.BuiltQuery query = qb.buildGroupQuery(fromExpression, effectiveFilter, groupSpec);

            List<Map<String, Object>> buckets = new ArrayList<>();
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
                        Map<String, Object> row = new LinkedHashMap<>(colCount);
                        for (int i = 0; i < colCount; i++) {
                            row.put(colNames.get(i), normalizeJdbcValue(rs.getObject(i + 1)));
                        }
                        buckets.add(Collections.unmodifiableMap(row));
                    }
                }
            }

            long totalGroups;
            if (groupSpec.groupBy().isEmpty() || buckets.size() < groupSpec.effectiveLimit()) {
                totalGroups = buckets.size();
            } else {
                SafeQueryBuilder.BuiltQuery countQuery =
                        qb.buildGroupCountQuery(fromExpression, effectiveFilter, groupSpec);
                try (PreparedStatement ps = conn.prepareStatement(countQuery.sql())) {
                    countQuery.bind(ps);
                    try (ResultSet rs = ps.executeQuery()) {
                        totalGroups = rs.next() ? rs.getLong(1) : buckets.size();
                    }
                }
            }

            List<ResolvedMetric> resolvedMetrics = groupSpec.metrics().stream()
                    .map(m -> new ResolvedMetric(m.column(), m.agg(), m.effectiveAlias()))
                    .toList();

            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new GroupPage(buckets, groupSpec.groupBy(), resolvedMetrics, totalGroups, elapsedMs);
        }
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
}
