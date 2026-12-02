package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Path C: Zero-JVM-hop direct DuckDB SQL -> Parquet writer.
 *
 * <p>Executes native {@code COPY (<query>) TO '<tmp>' (FORMAT PARQUET, ...)} directly inside
 * DuckDB's C++ vectorized engine without allocating Java row objects, supporting SQL queries
 * (with optional {@link PreparedStatement} parameters), CSV, JSON, Parquet re-compression/sorting,
 * and direct SQLite file attachment ({@code ATTACH ... (TYPE SQLITE, READ_ONLY)}).
 */
public final class DirectSqlParquetWriter {

    private static final Logger log = LoggerFactory.getLogger(DirectSqlParquetWriter.class);
    private static final Pattern SIMPLE_TABLE_IDENTIFIER = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
    private static final Object SQLITE_FIXED_ALIAS_LOCK = new Object();

    private final DuckDbConnectionManager connectionManager;

    public DirectSqlParquetWriter(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
    }

    /**
     * Executes a SQL SELECT/WITH query directly inside DuckDB and writes the result to Parquet.
     */
    public WriteResult writeFromSql(String selectSql, Path outputPath) throws SQLException {
        return writeFromSql(selectSql, List.of(), outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Executes a SQL SELECT/WITH query directly inside DuckDB and writes the result to Parquet.
     */
    public WriteResult writeFromSql(String selectSql, Path outputPath, ParquetWriteOptions options) throws SQLException {
        return writeFromSql(selectSql, List.of(), outputPath, options);
    }

    /**
     * Executes a parameterized SQL SELECT/WITH query directly inside DuckDB via {@link PreparedStatement}
     * and writes sorted/compressed Parquet with atomic commit.
     */
    public WriteResult writeFromSql(String selectSql, List<?> params, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        if (selectSql == null || selectSql.isBlank()) {
            throw new IllegalArgumentException("selectSql must not be null or blank");
        }
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        try (DuckDBConnection conn = connectionManager.openSession()) {
            return executeCopyOnSession(conn, selectSql, params == null ? List.of() : params, outputPath, options);
        }
    }

    /**
     * Zero-JVM-hop CSV -> Parquet conversion via {@code read_csv_auto(...)}.
     */
    public WriteResult writeFromCsv(Path csvPath, Path outputPath) throws SQLException {
        return writeFromCsv(csvPath, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop CSV -> sorted/compressed Parquet conversion via {@code read_csv_auto(...)}.
     */
    public WriteResult writeFromCsv(Path csvPath, Path outputPath, ParquetWriteOptions options) throws SQLException {
        Objects.requireNonNull(csvPath, "csvPath must not be null");
        String sql = "SELECT * FROM read_csv_auto(" + DuckDbEngineConfig.toDuckDbSqlPathLiteral(csvPath) + ")";
        return writeFromSql(sql, List.of(), outputPath, options);
    }

    /**
     * Zero-JVM-hop JSON/NDJSON -> Parquet conversion via {@code read_json_auto(...)}.
     */
    public WriteResult writeFromJson(Path jsonPath, Path outputPath) throws SQLException {
        return writeFromJson(jsonPath, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop JSON/NDJSON -> sorted/compressed Parquet conversion via {@code read_json_auto(...)}.
     */
    public WriteResult writeFromJson(Path jsonPath, Path outputPath, ParquetWriteOptions options) throws SQLException {
        Objects.requireNonNull(jsonPath, "jsonPath must not be null");
        String sql = "SELECT * FROM read_json_auto(" + DuckDbEngineConfig.toDuckDbSqlPathLiteral(jsonPath) + ")";
        return writeFromSql(sql, List.of(), outputPath, options);
    }

    /**
     * Zero-JVM-hop Excel (.xlsx) -> Parquet conversion via DuckDB's native {@code read_xlsx(...)}.
     * Automatically loads (or installs and loads) DuckDB's {@code excel} extension.
     */
    public WriteResult writeFromXlsxNative(Path xlsxPath, Path outputPath) throws SQLException {
        return writeFromXlsxNative(xlsxPath, null, true, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop Excel (.xlsx) -> sorted/compressed Parquet conversion via DuckDB's native
     * {@code read_xlsx(...)}. Automatically loads (or installs and loads) DuckDB's {@code excel} extension.
     *
     * @param xlsxPath   path to the source {@code .xlsx} workbook
     * @param sheetName  optional worksheet name ({@code null} or blank reads the first sheet)
     * @param header     whether the first row is a header row
     * @param outputPath destination Parquet file or Hive directory
     * @param options    Parquet write options (compression, row group size, sort/partition columns)
     */
    public WriteResult writeFromXlsxNative(
            Path xlsxPath,
            String sheetName,
            boolean header,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        Objects.requireNonNull(xlsxPath, "xlsxPath must not be null");
        connectionManager.ensureExcelExtensionLoaded();
        StringBuilder sql = new StringBuilder("SELECT * FROM read_xlsx(")
                .append(DuckDbEngineConfig.toDuckDbSqlPathLiteral(xlsxPath))
                .append(", header=").append(header);
        if (sheetName != null && !sheetName.isBlank()) {
            sql.append(", sheet=").append(DuckDbEngineConfig.toDuckDbSqlLiteral(sheetName.trim()));
        }
        sql.append(")");
        return writeFromSql(sql.toString(), List.of(), outputPath, options);
    }

    /**
     * Zero-JVM-hop Parquet -> Parquet re-sort/re-compression via {@code read_parquet(...)}.
     */
    public WriteResult writeFromParquet(Path inputParquetOrDir, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(inputParquetOrDir, "inputParquetOrDir must not be null");
        Path normalizedInput = inputParquetOrDir.toAbsolutePath().normalize();
        String sql;
        if (Files.isDirectory(normalizedInput)) {
            String glob = DuckDbEngineConfig.toDuckDbSqlPath(normalizedInput) + "/**/*.parquet";
            sql = "SELECT * FROM read_parquet('" + glob + "', hive_partitioning=true)";
        } else {
            sql = "SELECT * FROM read_parquet(" + DuckDbEngineConfig.toDuckDbSqlPathLiteral(normalizedInput) + ")";
        }
        return writeFromSql(sql, List.of(), outputPath, options);
    }

    /**
     * Zero-JVM-hop SQLite -> Parquet conversion via DuckDB's native {@code ATTACH '<path>' AS src (TYPE SQLITE, READ_ONLY)}.
     *
     * @param sqlitePath        path to the SQLite database file
     * @param tableOrSelectSql  either a SQLite table name (e.g. {@code "orders"}) or a SELECT query against
     *                          tables in {@code src} (e.g. {@code "SELECT * FROM src.orders WHERE amount > 10"})
     * @param outputPath        destination Parquet file or Hive directory
     */
    public WriteResult writeFromSqlite(Path sqlitePath, String tableOrSelectSql, Path outputPath) throws SQLException {
        return writeFromSqlite(sqlitePath, tableOrSelectSql, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop SQLite -> Parquet conversion via DuckDB's native {@code ATTACH '<path>' AS ... (TYPE SQLITE, READ_ONLY)}.
     */
    public WriteResult writeFromSqlite(
            Path sqlitePath,
            String tableOrSelectSql,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        Objects.requireNonNull(sqlitePath, "sqlitePath must not be null");
        if (tableOrSelectSql == null || tableOrSelectSql.isBlank()) {
            throw new IllegalArgumentException("tableOrSelectSql must not be null or blank");
        }
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        String trimmed = tableOrSelectSql.trim();
        boolean isSimpleTable = SIMPLE_TABLE_IDENTIFIER.matcher(trimmed).matches();
        boolean usesFixedSrcAlias = !isSimpleTable && trimmed.contains("src.");

        if (usesFixedSrcAlias) {
            // DuckDB ATTACH catalog names are database-wide; serialize only when caller explicitly references 'src.'
            synchronized (SQLITE_FIXED_ALIAS_LOCK) {
                return attachAndCopyFromSqlite(sqlitePath, trimmed, "src", false, outputPath, options);
            }
        }
        String uniqueAlias = "sqlite_src_" + UUID.randomUUID().toString().replace("-", "");
        return attachAndCopyFromSqlite(sqlitePath, trimmed, uniqueAlias, isSimpleTable, outputPath, options);
    }

    /**
     * Zero-JVM-hop PostgreSQL -> Parquet conversion via DuckDB's {@code postgres} scanner extension
     * ({@code ATTACH '<connInfo>' AS ... (TYPE POSTGRES, READ_ONLY)} + {@code postgres_query(...)}).
     *
     * <p>Data streams directly from PostgreSQL's binary protocol inside DuckDB C++ without allocating
     * Java row objects on the JVM heap.
     */
    public WriteResult writeFromPostgres(String connectionInfo, String querySql, Path outputPath) throws SQLException {
        return writeFromPostgres(connectionInfo, querySql, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop PostgreSQL -> sorted/compressed Parquet conversion via DuckDB's {@code postgres} extension.
     *
     * @param connectionInfo libpq connection string (e.g. {@code "host=localhost port=5432 dbname=app user=ro password=secret"})
     * @param querySql       SELECT query executed inside PostgreSQL via {@code postgres_query(alias, sql)}
     * @param outputPath     destination Parquet file or Hive directory
     * @param options        Parquet compression/sorting/partitioning options
     */
    public WriteResult writeFromPostgres(
            String connectionInfo,
            String querySql,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        return attachExternalDatabaseAndCopy(
                "postgres", "POSTGRES", "postgres_query", "pg_src_",
                connectionInfo, querySql, outputPath, options);
    }

    /**
     * Zero-JVM-hop MySQL/MariaDB -> Parquet conversion via DuckDB's {@code mysql} scanner extension
     * ({@code ATTACH '<connInfo>' AS ... (TYPE MYSQL, READ_ONLY)} + {@code mysql_query(...)}).
     */
    public WriteResult writeFromMysql(String connectionInfo, String querySql, Path outputPath) throws SQLException {
        return writeFromMysql(connectionInfo, querySql, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Zero-JVM-hop MySQL/MariaDB -> sorted/compressed Parquet conversion via DuckDB's {@code mysql} extension.
     *
     * @param connectionInfo MySQL connection string (e.g. {@code "host=localhost port=3306 database=app user=ro password=secret"})
     * @param querySql       SELECT query executed inside MySQL via {@code mysql_query(alias, sql)}
     * @param outputPath     destination Parquet file or Hive directory
     * @param options        Parquet compression/sorting/partitioning options
     */
    public WriteResult writeFromMysql(
            String connectionInfo,
            String querySql,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        return attachExternalDatabaseAndCopy(
                "mysql", "MYSQL", "mysql_query", "mysql_src_",
                connectionInfo, querySql, outputPath, options);
    }

    private WriteResult attachExternalDatabaseAndCopy(
            String extensionName,
            String attachType,
            String queryFunction,
            String aliasPrefix,
            String connectionInfo,
            String querySql,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        if (connectionInfo == null || connectionInfo.isBlank()) {
            throw new IllegalArgumentException("connectionInfo must not be null or blank");
        }
        if (querySql == null || querySql.isBlank()) {
            throw new IllegalArgumentException("querySql must not be null or blank");
        }
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        String alias = aliasPrefix + UUID.randomUUID().toString().replace("-", "");
        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {
            ensureExtensionLoaded(st, extensionName);
            String attachSql = "ATTACH " + DuckDbEngineConfig.toDuckDbSqlLiteral(connectionInfo.trim())
                    + " AS " + alias + " (TYPE " + attachType + ", READ_ONLY)";
            st.execute(attachSql);
            try {
                String selectSql = "SELECT * FROM " + queryFunction + "("
                        + DuckDbEngineConfig.toDuckDbSqlLiteral(alias) + ", "
                        + DuckDbEngineConfig.toDuckDbSqlLiteral(querySql.trim()) + ")";
                return executeCopyOnSession(conn, selectSql, List.of(), outputPath, options);
            } finally {
                try {
                    st.execute("DETACH IF EXISTS " + alias);
                } catch (SQLException ignored) {
                    // Best-effort cleanup
                }
            }
        }
    }

    private static void ensureExtensionLoaded(Statement st, String extensionName) throws SQLException {
        try {
            st.execute("LOAD " + extensionName);
        } catch (SQLException loadErr) {
            log.debug("DuckDB extension '{}' not yet installed locally; installing: {}", extensionName, loadErr.getMessage());
            st.execute("INSTALL " + extensionName);
            st.execute("LOAD " + extensionName);
        }
    }

    private WriteResult attachAndCopyFromSqlite(
            Path sqlitePath,
            String tableOrSelectSql,
            String catalogAlias,
            boolean isSimpleTable,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {
            String attachSql = "ATTACH " + DuckDbEngineConfig.toDuckDbSqlPathLiteral(sqlitePath)
                    + " AS " + catalogAlias + " (TYPE SQLITE, READ_ONLY)";
            st.execute(attachSql);
            try {
                String selectSql;
                if (isSimpleTable) {
                    selectSql = "SELECT * FROM " + catalogAlias + "." + ParquetWriteSupport.quoteIdentifier(tableOrSelectSql);
                } else {
                    if (!"src".equals(catalogAlias)) {
                        st.execute("USE " + catalogAlias);
                    }
                    selectSql = tableOrSelectSql;
                }
                return executeCopyOnSession(conn, selectSql, List.of(), outputPath, options);
            } finally {
                try {
                    if (!"src".equals(catalogAlias)) {
                        st.execute("USE memory");
                    }
                } catch (SQLException ignored) {
                    // Best-effort reset before DETACH
                }
                try {
                    st.execute("DETACH IF EXISTS " + catalogAlias);
                } catch (SQLException ignored) {
                    // Best-effort cleanup
                }
            }
        }
    }

    private WriteResult executeCopyOnSession(
            DuckDBConnection conn,
            String selectSql,
            List<?> params,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException {
        long startNanos = System.nanoTime();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = !options.partitionByColumns().isEmpty();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output path: " + normalizedOutput, e);
        }

        Path stagingPath = null;
        boolean committed = false;

        try {
            if (partitioned) {
                stagingPath = ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "hive-direct-stage");
            } else {
                stagingPath = ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
            }

            String copySql = ParquetWriteSupport.buildCopySql(selectSql.trim(), stagingPath, options, partitioned);
            if (params.isEmpty()) {
                try (Statement st = conn.createStatement()) {
                    st.execute(copySql);
                }
            } else {
                try (PreparedStatement ps = conn.prepareStatement(copySql)) {
                    bindParameters(ps, params);
                    ps.execute();
                }
            }

            if (partitioned) {
                ParquetWriteSupport.commitDirectory(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                long rowCount = readFooterRowCount(conn, normalizedOutput, true);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.debug("Direct SQL wrote {} rows to Hive dir {} ({} files, {} bytes) in {} ms",
                        rowCount, normalizedOutput, partFiles.size(), totalBytes, elapsedMs);
                return new WriteResult(normalizedOutput, partFiles, rowCount, totalBytes, elapsedMs, options.compression());
            } else {
                ParquetWriteSupport.atomicMove(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                long totalBytes = Files.size(normalizedOutput);
                long rowCount = readFooterRowCount(conn, normalizedOutput, false);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.debug("Direct SQL wrote {} rows to {} ({} bytes) in {} ms",
                        rowCount, normalizedOutput, totalBytes, elapsedMs);
                return new WriteResult(normalizedOutput, List.of(normalizedOutput), rowCount, totalBytes, elapsedMs, options.compression());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to commit Direct SQL Parquet output: " + normalizedOutput, e);
        } finally {
            if (!committed && stagingPath != null) {
                if (partitioned) {
                    ParquetWriteSupport.deleteRecursivelyQuietly(stagingPath);
                } else {
                    ParquetWriteSupport.deleteIfExistsQuietly(stagingPath);
                }
            }
        }
    }

    private static long readFooterRowCount(DuckDBConnection conn, Path outputPath, boolean partitioned) throws SQLException {
        String pathExpr = partitioned
                ? "'" + DuckDbEngineConfig.toDuckDbSqlPath(outputPath) + "/**/*.parquet'"
                : DuckDbEngineConfig.toDuckDbSqlPathLiteral(outputPath);
        String metaSql = "SELECT COALESCE(SUM(num_rows), 0) FROM parquet_file_metadata(" + pathExpr + ")";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(metaSql)) {
            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0L;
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
                case Instant inst -> ps.setTimestamp(idx, Timestamp.valueOf(LocalDateTime.ofInstant(inst, java.time.ZoneOffset.UTC)));
                case UUID uuid -> ps.setObject(idx, uuid);
                case BigDecimal bd -> ps.setBigDecimal(idx, bd);
                default -> ps.setObject(idx, val);
            }
        }
    }
}
