package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Production-grade JDBC Database -> Parquet streaming writer covering:
 * <ul>
 *   <li><b>Path 2 (Universal Streaming JDBC):</b> Configures driver-specific server-side cursors
 *       ({@code autoCommit=false} for PostgreSQL, {@code setFetchSize(10_000)} / MySQL streaming)
 *       and streams {@link ResultSet} rows directly through {@link DuckDbAppenderParquetWriter}.</li>
 *   <li><b>Path 3 (50M+ Bounded Chunked / Out-of-Core):</b> Flushes independent {@code part-00000.parquet}
 *       chunks every {@code chunkFlushSize} rows, dropping the DuckDB {@code TEMP TABLE} after every chunk
 *       so both JVM and DuckDB memory remain strictly O(chunk), with optional out-of-core merge-sort
 *       into a single sorted ZSTD Parquet file.</li>
 * </ul>
 */
public final class JdbcDatabaseStreamingWriter {

    private static final Logger log = LoggerFactory.getLogger(JdbcDatabaseStreamingWriter.class);
    public static final int DEFAULT_FETCH_SIZE = 10_000;

    /**
     * Source RDBMS dialect controlling mandatory JDBC cursor-streaming configuration.
     */
    public enum DatabaseDialect {
        /** Requires {@code conn.setAutoCommit(false)} + {@code fetchSize > 0} for server-side cursor streaming. */
        POSTGRESQL,
        /** Uses {@code fetchSize} (defaults to 10 in ojdbc unless overridden). */
        ORACLE,
        /** Requires {@code useCursorFetch=true} in JDBC URL with positive {@code fetchSize}, or {@code Integer.MIN_VALUE}. */
        MYSQL,
        /** Uses {@code fetchSize} (combine with {@code responseBuffering=adaptive} in mssql-jdbc URL). */
        MSSQL,
        /** Forward-only sequential cursor. */
        SQLITE,
        /** Any standard JDBC 4.x driver. */
        GENERIC
    }

    /**
     * Immutable streaming configuration for source JDBC query execution.
     */
    public record StreamingQueryConfig(
            DatabaseDialect dialect,
            int fetchSize,
            boolean useMysqlCursorFetch,
            boolean readOnly
    ) {
        public StreamingQueryConfig {
            Objects.requireNonNull(dialect, "dialect must not be null");
            if (fetchSize < 1) {
                throw new IllegalArgumentException("fetchSize must be >= 1, got: " + fetchSize);
            }
        }

        public static StreamingQueryConfig forDialect(DatabaseDialect dialect) {
            return new StreamingQueryConfig(dialect, DEFAULT_FETCH_SIZE, true, true);
        }
    }

    private final DuckDbConnectionManager connectionManager;
    private final DuckDbAppenderParquetWriter appenderWriter;

    public JdbcDatabaseStreamingWriter(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.appenderWriter = new DuckDbAppenderParquetWriter(connectionManager);
    }

    /**
     * Path 2: Executes a parameterized SQL query on {@code sourceConn} with server-side cursor streaming
     * enabled and writes the sorted/compressed Parquet file atomically.
     */
    public WriteResult exportQueryToParquet(
            Connection sourceConn,
            StreamingQueryConfig queryConfig,
            String sql,
            List<?> params,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        return executeStreamingQuery(sourceConn, queryConfig, sql, params, rs ->
                appenderWriter.writeFromJdbcResultSet(rs, outputPath, options));
    }

    /**
     * Path 3: Executes a parameterized SQL query on {@code sourceConn} with server-side cursor streaming
     * and writes bounded-RAM {@code part-00000.parquet}, {@code part-00001.parquet}, ... chunks.
     *
     * @param mergeToSingleSortedFile when {@code false}, commits the multi-part directory atomically;
     *                                when {@code true}, runs an out-of-core DuckDB merge-sort across all parts
     *                                into a single globally sorted ZSTD Parquet file at {@code outputPath}
     */
    public WriteResult exportQueryToChunkedParquet(
            Connection sourceConn,
            StreamingQueryConfig queryConfig,
            String sql,
            List<?> params,
            Path outputPath,
            ParquetWriteOptions options,
            boolean mergeToSingleSortedFile
    ) throws SQLException {
        return executeStreamingQuery(sourceConn, queryConfig, sql, params, rs ->
                writeChunkedFromJdbcResultSet(rs, outputPath, options, mergeToSingleSortedFile));
    }

    /**
     * Streams an already-opened JDBC {@link ResultSet} in bounded {@code chunkFlushSize} chunks,
     * dropping the session {@code TEMP TABLE} after each chunk to guarantee O(chunk) memory usage.
     */
    public WriteResult writeChunkedFromJdbcResultSet(
            ResultSet resultSet,
            Path outputPath,
            ParquetWriteOptions options,
            boolean mergeToSingleSortedFile
    ) throws SQLException {
        Objects.requireNonNull(resultSet, "resultSet must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        if (!mergeToSingleSortedFile && !options.partitionByColumns().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionByColumns is only supported when mergeToSingleSortedFile=true");
        }

        ResultSetMetaData meta = resultSet.getMetaData();
        int colCount = meta.getColumnCount();
        if (colCount < 1) {
            throw new IllegalArgumentException("ResultSet contains no columns");
        }
        List<DuckDbAppenderParquetWriter.JdbcColumnSpec> columns =
                DuckDbAppenderParquetWriter.inspectResultSetColumns(meta, colCount);
        Set<String> columnNames = columns.stream()
                .map(DuckDbAppenderParquetWriter.JdbcColumnSpec::name)
                .collect(Collectors.toSet());
        DuckDbAppenderParquetWriter.validateColumnsExist(options.sortByColumns(), columnNames, "sortByColumns");
        DuckDbAppenderParquetWriter.validateColumnsExist(options.partitionByColumns(), columnNames, "partitionByColumns");

        long startNanos = System.nanoTime();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = mergeToSingleSortedFile && !options.partitionByColumns().isEmpty();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output path: " + normalizedOutput, e);
        }

        Path stagingPartsDir = null;
        Path finalStage = null;
        boolean committed = false;

        try {
            stagingPartsDir = mergeToSingleSortedFile
                    ? createTempScratchDir(normalizedOutput)
                    : ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "jdbc-parts-stage");

            long totalRows = writeJdbcChunksToDirectory(resultSet, columns, stagingPartsDir, options, !mergeToSingleSortedFile);

            if (!mergeToSingleSortedFile) {
                ParquetWriteSupport.commitDirectory(stagingPartsDir, normalizedOutput, options.overwrite());
                committed = true;
                List<Path> finalParts = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.debug("JDBC chunked writer committed {} rows across {} parts in {} ({} bytes) in {} ms",
                        totalRows, finalParts.size(), normalizedOutput, totalBytes, elapsedMs);
                return new WriteResult(normalizedOutput, finalParts, totalRows, totalBytes, elapsedMs, options.compression());
            }

            String partsGlob = DuckDbEngineConfig.toDuckDbSqlPath(stagingPartsDir) + "/part-*.parquet";
            String mergeSelect = "SELECT * FROM read_parquet('" + partsGlob + "')";

            try (DuckDBConnection conn = connectionManager.openSession();
                 Statement st = conn.createStatement()) {
                if (partitioned) {
                    finalStage = ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "jdbc-hive-merge");
                    String copySql = ParquetWriteSupport.buildCopySql(mergeSelect, finalStage, options, true);
                    st.execute(copySql);
                    ParquetWriteSupport.commitDirectory(finalStage, normalizedOutput, options.overwrite());
                    committed = true;

                    List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                    long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    return new WriteResult(normalizedOutput, partFiles, totalRows, totalBytes, elapsedMs, options.compression());
                } else {
                    finalStage = ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
                    String copySql = ParquetWriteSupport.buildCopySql(mergeSelect, finalStage, options, false);
                    st.execute(copySql);
                    ParquetWriteSupport.atomicMove(finalStage, normalizedOutput, options.overwrite());
                    committed = true;

                    long totalBytes = Files.size(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    log.debug("JDBC out-of-core merge-sort wrote {} rows to {} ({} bytes) in {} ms",
                            totalRows, normalizedOutput, totalBytes, elapsedMs);
                    return new WriteResult(normalizedOutput, List.of(normalizedOutput), totalRows, totalBytes, elapsedMs, options.compression());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed during JDBC chunked Parquet write: " + normalizedOutput, e);
        } finally {
            if (mergeToSingleSortedFile || !committed) {
                ParquetWriteSupport.deleteRecursivelyQuietly(stagingPartsDir);
            }
            if (!committed && finalStage != null) {
                if (partitioned) {
                    ParquetWriteSupport.deleteRecursivelyQuietly(finalStage);
                } else {
                    ParquetWriteSupport.deleteIfExistsQuietly(finalStage);
                }
            }
        }
    }

    private long writeJdbcChunksToDirectory(
            ResultSet rs,
            List<DuckDbAppenderParquetWriter.JdbcColumnSpec> columns,
            Path targetDir,
            ParquetWriteOptions options,
            boolean sortWithinPart
    ) throws SQLException {
        int chunkSize = options.chunkFlushSize();
        long totalRows = 0L;
        int partIndex = 0;

        ParquetWriteOptions partOpts = sortWithinPart
                ? options
                : ParquetWriteOptions.builder()
                .compression(options.compression())
                .zstdLevel(options.zstdLevel())
                .rowGroupSize(options.rowGroupSize())
                .chunkFlushSize(options.chunkFlushSize())
                .overwrite(true)
                .build();

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {
            boolean hasNext = rs.next();
            if (!hasNext) {
                // Emit a valid 0-row schema file
                Path partFile = targetDir.resolve(String.format("part-%05d.parquet", partIndex));
                String tempTable = ParquetWriteSupport.newTempTableName("tmp_jdbc_empty");
                st.execute(DuckDbAppenderParquetWriter.buildTempTableDdl(tempTable, columns));
                try {
                    st.execute(ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, partFile, partOpts, false));
                } finally {
                    ParquetWriteSupport.dropTempTableQuietly(st, tempTable);
                }
                return 0L;
            }

            while (hasNext) {
                String tempTable = ParquetWriteSupport.newTempTableName("tmp_jdbc_chunk");
                st.execute(DuckDbAppenderParquetWriter.buildTempTableDdl(tempTable, columns));
                long rowsInChunk = 0L;
                try {
                    try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, tempTable)) {
                        while (hasNext && rowsInChunk < chunkSize) {
                            appender.beginRow();
                            for (DuckDbAppenderParquetWriter.JdbcColumnSpec col : columns) {
                                DuckDbAppenderParquetWriter.appendJdbcColumn(appender, rs, col);
                            }
                            appender.endRow();
                            rowsInChunk++;
                            totalRows++;
                            if (rowsInChunk < chunkSize) {
                                hasNext = rs.next();
                            }
                        }
                        appender.flush();
                    }

                    Path partFile = targetDir.resolve(String.format("part-%05d.parquet", partIndex++));
                    String copySql = ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, partFile, partOpts, false);
                    st.execute(copySql);
                } finally {
                    ParquetWriteSupport.dropTempTableQuietly(st, tempTable);
                }

                if (rowsInChunk == chunkSize) {
                    hasNext = rs.next();
                } else {
                    hasNext = false;
                }
            }
        }
        return totalRows;
    }

    @FunctionalInterface
    private interface ResultSetConsumer {
        WriteResult accept(ResultSet rs) throws SQLException;
    }

    private WriteResult executeStreamingQuery(
            Connection sourceConn,
            StreamingQueryConfig queryConfig,
            String sql,
            List<?> params,
            ResultSetConsumer consumer
    ) throws SQLException {
        Objects.requireNonNull(sourceConn, "sourceConn must not be null");
        Objects.requireNonNull(queryConfig, "queryConfig must not be null");
        if (sql == null || sql.isBlank()) {
            throw new IllegalArgumentException("sql must not be null or blank");
        }

        boolean originalAutoCommit = sourceConn.getAutoCommit();
        boolean originalReadOnly = safeIsReadOnly(sourceConn);
        boolean changedAutoCommit = false;
        boolean changedReadOnly = false;

        try {
            if (queryConfig.readOnly() && !originalReadOnly) {
                changedReadOnly = safeSetReadOnly(sourceConn, true);
            }
            if (queryConfig.dialect() == DatabaseDialect.POSTGRESQL && originalAutoCommit) {
                sourceConn.setAutoCommit(false);
                changedAutoCommit = true;
            }

            try (PreparedStatement ps = sourceConn.prepareStatement(
                    sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                int effectiveFetch = queryConfig.dialect() == DatabaseDialect.MYSQL && !queryConfig.useMysqlCursorFetch()
                        ? Integer.MIN_VALUE
                        : queryConfig.fetchSize();
                safeSetFetchSize(ps, effectiveFetch);
                bindParameters(ps, params == null ? List.of() : params);

                try (ResultSet rs = ps.executeQuery()) {
                    return consumer.accept(rs);
                }
            }
        } finally {
            if (changedAutoCommit) {
                try {
                    sourceConn.rollback();
                } catch (SQLException ignored) {
                    // Best-effort read-only cursor cleanup
                }
                try {
                    sourceConn.setAutoCommit(true);
                } catch (SQLException ignored) {
                    // Best-effort restore
                }
            }
            if (changedReadOnly) {
                safeSetReadOnly(sourceConn, originalReadOnly);
            }
        }
    }

    private static void bindParameters(PreparedStatement ps, List<?> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            int idx = i + 1;
            Object val = params.get(i);
            switch (val) {
                case null -> ps.setObject(idx, null);
                case LocalDate ld -> ps.setDate(idx, Date.valueOf(ld));
                case LocalDateTime ldt -> ps.setTimestamp(idx, Timestamp.valueOf(ldt));
                case Instant inst -> ps.setTimestamp(idx, Timestamp.from(inst));
                case BigDecimal bd -> ps.setBigDecimal(idx, bd);
                case UUID uuid -> ps.setObject(idx, uuid);
                default -> ps.setObject(idx, val);
            }
        }
    }

    private static boolean safeIsReadOnly(Connection conn) {
        try {
            return conn.isReadOnly();
        } catch (SQLException e) {
            return false;
        }
    }

    private static boolean safeSetReadOnly(Connection conn, boolean readOnly) {
        try {
            conn.setReadOnly(readOnly);
            return true;
        } catch (SQLException e) {
            // Drivers such as sqlite-jdbc ignore or disallow setReadOnly after open
            return false;
        }
    }

    private static void safeSetFetchSize(PreparedStatement ps, int fetchSize) {
        try {
            ps.setFetchSize(fetchSize);
        } catch (SQLException ignored) {
            // Some embedded drivers ignore custom fetch sizes
        }
    }

    private static Path createTempScratchDir(Path targetOutput) throws IOException {
        Path parent = targetOutput.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
            return Files.createTempDirectory(parent, ".jdbc-chunk-scratch-");
        }
        return Files.createTempDirectory("jdbc-chunk-scratch-");
    }
}
