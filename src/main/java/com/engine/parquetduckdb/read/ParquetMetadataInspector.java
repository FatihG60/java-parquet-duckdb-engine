package com.engine.parquetduckdb.read;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.model.RowGroupStats;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SortSpec;
import org.duckdb.DuckDBConnection;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Inspects Parquet file footers, schemas, per-row-group zone-map statistics,
 * and DuckDB query execution plans using {@code parquet_file_metadata},
 * {@code parquet_schema}, {@code parquet_metadata}, and {@code EXPLAIN [ANALYZE]}.
 */
public final class ParquetMetadataInspector {

    private final DuckDbConnectionManager connectionManager;

    public ParquetMetadataInspector(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
    }

    /**
     * Resolves a {@link Path} into an unescaped forward-slash path or recursive glob
     * if it points to a directory. SQL single-quote escaping is applied downstream by
     * {@link #toPathLiteral(String)} and {@link SafeQueryBuilder#readParquetSource(String, boolean)}.
     */
    public static String resolvePathOrGlob(Path path) {
        Objects.requireNonNull(path, "path must not be null");
        Path abs = path.toAbsolutePath().normalize();
        String forwardSlash = abs.toString().replace('\\', '/');
        if (forwardSlash.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("SQL path cannot contain NUL byte");
        }
        if (Files.isDirectory(abs)) {
            return forwardSlash + "/**/*.parquet";
        }
        return forwardSlash;
    }

    /**
     * Reads total row count directly from the Parquet footer in sub-millisecond time
     * without decompressing or scanning any data pages.
     */
    public long fastTotalRowCount(Path parquetPath) throws SQLException {
        return fastTotalRowCount(resolvePathOrGlob(parquetPath));
    }

    /**
     * Reads total row count directly from Parquet footers matching {@code pathOrGlob}.
     */
    public long fastTotalRowCount(String pathOrGlob) throws SQLException {
        try (DuckDBConnection conn = connectionManager.openSession()) {
            return fastTotalRowCount(conn, pathOrGlob);
        }
    }

    long fastTotalRowCount(DuckDBConnection conn, String pathOrGlob) throws SQLException {
        String literal = toPathLiteral(pathOrGlob);
        String sql = "SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata(" + literal + ")";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    /**
     * Reads Parquet column schema entries from {@code parquet_schema(...)}.
     */
    public List<ColumnMeta> readSchema(Path parquetPath) throws SQLException {
        return readSchema(resolvePathOrGlob(parquetPath));
    }

    /**
     * Reads Parquet column schema entries from {@code parquet_schema(...)} for a path or glob.
     * For multi-file globs, distinct leaf column definitions are deduplicated by name while preserving order.
     */
    public List<ColumnMeta> readSchema(String pathOrGlob) throws SQLException {
        try (DuckDBConnection conn = connectionManager.openSession()) {
            return readSchema(conn, pathOrGlob);
        }
    }

    List<ColumnMeta> readSchema(DuckDBConnection conn, String pathOrGlob) throws SQLException {
        String literal = toPathLiteral(pathOrGlob);
        String sql = "SELECT file_name, name, type, repetition_type, num_children, "
                + "converted_type, logical_type, duckdb_type, scale, precision, field_id, column_id "
                + "FROM parquet_schema(" + literal + ")";
        Map<String, ColumnMeta> deduplicated = new LinkedHashMap<>();
        List<ColumnMeta> raw = new ArrayList<>();

        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                ColumnMeta meta = new ColumnMeta(
                        rs.getString("file_name"),
                        rs.getString("name"),
                        rs.getString("type"),
                        rs.getString("repetition_type"),
                        rs.getLong("num_children"),
                        rs.getString("converted_type"),
                        rs.getString("logical_type"),
                        rs.getString("duckdb_type"),
                        getNullableLong(rs, "scale"),
                        getNullableLong(rs, "precision"),
                        getNullableLong(rs, "field_id"),
                        getNullableLong(rs, "column_id")
                );
                raw.add(meta);
                if (!meta.isRootSchema()) {
                    deduplicated.putIfAbsent(meta.name(), meta);
                }
            }
        }

        if (deduplicated.isEmpty()) {
            return List.copyOf(raw);
        }
        return List.copyOf(deduplicated.values());
    }

    /**
     * Discovers the allow-listed queryable column names for a Parquet file or directory.
     */
    public Set<String> readAllowedColumns(Path parquetPath) throws SQLException {
        boolean isDir = Files.isDirectory(Objects.requireNonNull(parquetPath, "parquetPath must not be null"));
        return readAllowedColumns(resolvePathOrGlob(parquetPath), isDir);
    }

    /**
     * Discovers queryable column names from {@code parquet_schema(...)}, also including
     * synthesized Hive partition columns when {@code hivePartitioning} is {@code true}.
     */
    public Set<String> readAllowedColumns(String pathOrGlob, boolean hivePartitioning) throws SQLException {
        Set<String> allowed = new LinkedHashSet<>();
        for (ColumnMeta meta : readSchema(pathOrGlob)) {
            if (!meta.isRootSchema()) {
                allowed.add(meta.name());
            }
        }
        if (hivePartitioning) {
            String source = SafeQueryBuilder.readParquetSource(pathOrGlob, true);
            String describeSql = "DESCRIBE SELECT * FROM " + source;
            try (DuckDBConnection conn = connectionManager.openSession();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(describeSql)) {
                while (rs.next()) {
                    String colName = rs.getString("column_name");
                    if (colName != null && !colName.isBlank()) {
                        allowed.add(colName);
                    }
                }
            }
        }
        return Set.copyOf(allowed);
    }

    /**
     * Builds a {@link SafeQueryBuilder} initialized from the Parquet file's schema
     * (including non-null column hints for optimal keyset tuple predicates).
     */
    public SafeQueryBuilder createQueryBuilder(Path parquetPath, boolean hivePartitioning) throws SQLException {
        return createQueryBuilder(resolvePathOrGlob(parquetPath), hivePartitioning);
    }

    /**
     * Builds a {@link SafeQueryBuilder} initialized from {@code parquet_schema(...)} and optional Hive partition columns.
     */
    public SafeQueryBuilder createQueryBuilder(String pathOrGlob, boolean hivePartitioning) throws SQLException {
        try (DuckDBConnection conn = connectionManager.openSession()) {
            return createQueryBuilder(conn, pathOrGlob, hivePartitioning);
        }
    }

    SafeQueryBuilder createQueryBuilder(DuckDBConnection conn, String pathOrGlob, boolean hivePartitioning) throws SQLException {
        List<ColumnMeta> schema = readSchema(conn, pathOrGlob);
        Set<String> allowed = new LinkedHashSet<>();
        Set<String> nonNull = new LinkedHashSet<>();
        for (ColumnMeta meta : schema) {
            if (!meta.isRootSchema()) {
                allowed.add(meta.name());
                if (!meta.isNullable()) {
                    nonNull.add(meta.name());
                }
            }
        }
        if (hivePartitioning) {
            String source = SafeQueryBuilder.readParquetSource(pathOrGlob, true);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("DESCRIBE SELECT * FROM " + source)) {
                while (rs.next()) {
                    String colName = rs.getString("column_name");
                    if (colName != null && !colName.isBlank()) {
                        allowed.add(colName);
                    }
                }
            }
        }
        return new SafeQueryBuilder(allowed, nonNull);
    }

    /**
     * Reads per-row-group, per-column zone-map statistics from {@code parquet_metadata(...)}.
     */
    public List<RowGroupStats> readRowGroupStats(Path parquetPath) throws SQLException {
        return readRowGroupStats(resolvePathOrGlob(parquetPath));
    }

    /**
     * Reads per-row-group, per-column zone-map statistics from {@code parquet_metadata(...)}.
     */
    public List<RowGroupStats> readRowGroupStats(String pathOrGlob) throws SQLException {
        String literal = toPathLiteral(pathOrGlob);
        String sql = "SELECT file_name, row_group_id, row_group_num_rows, row_group_num_columns, row_group_bytes, "
                + "column_id, path_in_schema, type, compression, encodings, num_values, "
                + "total_compressed_size, total_uncompressed_size, stats_null_count, stats_distinct_count, "
                + "COALESCE(stats_min_value, stats_min) AS min_val, "
                + "COALESCE(stats_max_value, stats_max) AS max_val, "
                + "min_is_exact, max_is_exact "
                + "FROM parquet_metadata(" + literal + ") "
                + "ORDER BY file_name, row_group_id, column_id";

        List<RowGroupStats> stats = new ArrayList<>();
        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                stats.add(new RowGroupStats(
                        rs.getString("file_name"),
                        rs.getLong("row_group_id"),
                        rs.getLong("row_group_num_rows"),
                        rs.getLong("row_group_num_columns"),
                        rs.getLong("row_group_bytes"),
                        rs.getLong("column_id"),
                        rs.getString("path_in_schema"),
                        rs.getString("type"),
                        rs.getString("compression"),
                        rs.getString("encodings"),
                        rs.getLong("num_values"),
                        rs.getLong("total_compressed_size"),
                        rs.getLong("total_uncompressed_size"),
                        getNullableLong(rs, "stats_null_count"),
                        getNullableLong(rs, "stats_distinct_count"),
                        rs.getString("min_val"),
                        rs.getString("max_val"),
                        getNullableBoolean(rs, "min_is_exact"),
                        getNullableBoolean(rs, "max_is_exact")
                ));
            }
        }
        return List.copyOf(stats);
    }

    /**
     * Collects a complete {@link ParquetFileOverview} combining file metadata, schema, and row-group statistics.
     */
    public ParquetFileOverview inspect(Path parquetPath) throws SQLException {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        return inspectInternal(parquetPath.toAbsolutePath().normalize(), resolvePathOrGlob(parquetPath));
    }

    /**
     * Collects a complete {@link ParquetFileOverview} for a path or glob expression.
     */
    public ParquetFileOverview inspect(String pathOrGlob) throws SQLException {
        if (pathOrGlob == null || pathOrGlob.isBlank()) {
            throw new IllegalArgumentException("pathOrGlob must not be null or blank");
        }
        return inspectInternal(Path.of(pathOrGlob.replace('*', '_')), pathOrGlob);
    }

    private ParquetFileOverview inspectInternal(Path displayPath, String pathOrGlob) throws SQLException {
        String literal = toPathLiteral(pathOrGlob);
        String fileMetaSql = "SELECT created_by, num_rows, num_row_groups, format_version, file_size_bytes "
                + "FROM parquet_file_metadata(" + literal + ")";

        long fileSizeBytes = 0L;
        long numRows = 0L;
        long numRowGroups = 0L;
        long formatVersion = 0L;
        String createdBy = null;

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(fileMetaSql)) {
            while (rs.next()) {
                if (createdBy == null) {
                    createdBy = rs.getString("created_by");
                    formatVersion = rs.getLong("format_version");
                }
                numRows += rs.getLong("num_rows");
                numRowGroups += rs.getLong("num_row_groups");
                fileSizeBytes += rs.getLong("file_size_bytes");
            }
        }

        List<ColumnMeta> columns = readSchema(pathOrGlob);
        List<RowGroupStats> rowGroupStats = readRowGroupStats(pathOrGlob);

        long totalCompressed = 0L;
        long totalUncompressed = 0L;
        for (RowGroupStats rgs : rowGroupStats) {
            totalCompressed += rgs.totalCompressedSize();
            totalUncompressed += rgs.totalUncompressedSize();
        }

        return new ParquetFileOverview(
                displayPath,
                fileSizeBytes,
                numRows,
                numRowGroups,
                columns.size(),
                createdBy,
                formatVersion,
                totalCompressed,
                totalUncompressed,
                columns,
                rowGroupStats
        );
    }

    /**
     * Executes {@code EXPLAIN <literalSelectSql>} and returns DuckDB's physical execution plan.
     */
    public String explainPlan(String literalSelectSql) throws SQLException {
        return runExplain("EXPLAIN ", literalSelectSql);
    }

    /**
     * Executes {@code EXPLAIN ANALYZE <literalSelectSql>} and returns DuckDB's profiled execution plan.
     */
    public String explainAnalyze(String literalSelectSql) throws SQLException {
        return runExplain("EXPLAIN ANALYZE ", literalSelectSql);
    }

    /**
     * Builds a safe literal {@code SELECT} via {@link SafeQueryBuilder} and returns its {@code EXPLAIN} plan.
     */
    public String explainPlan(
            SafeQueryBuilder queryBuilder,
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) throws SQLException {
        Objects.requireNonNull(queryBuilder, "queryBuilder must not be null");
        String sql = queryBuilder.buildLiteralSelect(fromExpression, selectColumns, filter, sorts, page);
        return explainPlan(sql);
    }

    /**
     * Builds a safe literal {@code SELECT} via {@link SafeQueryBuilder} and returns its {@code EXPLAIN ANALYZE} plan.
     */
    public String explainAnalyze(
            SafeQueryBuilder queryBuilder,
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) throws SQLException {
        Objects.requireNonNull(queryBuilder, "queryBuilder must not be null");
        String sql = queryBuilder.buildLiteralSelect(fromExpression, selectColumns, filter, sorts, page);
        return explainAnalyze(sql);
    }

    private String runExplain(String prefix, String literalSelectSql) throws SQLException {
        if (literalSelectSql == null || literalSelectSql.isBlank()) {
            throw new IllegalArgumentException("literalSelectSql must not be null or blank");
        }
        StringBuilder out = new StringBuilder();
        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(prefix + literalSelectSql)) {
            while (rs.next()) {
                String key = rs.getString(1);
                String val = rs.getString(2);
                if (!out.isEmpty()) {
                    out.append('\n');
                }
                if (key != null && !key.isBlank()) {
                    out.append(key).append(":\n");
                }
                if (val != null) {
                    out.append(val);
                }
            }
        }
        return out.toString();
    }

    private static String toPathLiteral(String pathOrGlob) {
        return "'" + DuckDbEngineConfig.toDuckDbSqlPath(pathOrGlob) + "'";
    }

    private static Long getNullableLong(ResultSet rs, String col) throws SQLException {
        Object val = rs.getObject(col);
        if (val == null) {
            return null;
        }
        if (val instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(val.toString());
    }

    private static Boolean getNullableBoolean(ResultSet rs, String col) throws SQLException {
        Object val = rs.getObject(col);
        if (val == null) {
            return null;
        }
        if (val instanceof Boolean b) {
            return b;
        }
        return Boolean.parseBoolean(val.toString());
    }
}
