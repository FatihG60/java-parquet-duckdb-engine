package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.model.OrderRecord;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * High-throughput Parquet writer backed by {@link DuckDBAppender} and session-scoped
 * {@code TEMP TABLE} staging with atomic file/directory commits.
 *
 * <ul>
 *   <li><b>Path A1:</b> Streams {@link OrderRecord} iterators/streams directly into DuckDB via native appender.</li>
 *   <li><b>Path A2:</b> Dynamically inspects {@link ResultSetMetaData} and streams arbitrary JDBC {@link ResultSet}s
 *       without full-result heap buffering.</li>
 * </ul>
 */
public final class DuckDbAppenderParquetWriter {

    private static final Logger log = LoggerFactory.getLogger(DuckDbAppenderParquetWriter.class);
    private static final Pattern DECIMAL_TYPE_PATTERN =
            Pattern.compile("(?:DECIMAL|NUMERIC)\\s*\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)");

    private final DuckDbConnectionManager connectionManager;

    public DuckDbAppenderParquetWriter(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
    }

    /**
     * Path A1: Streams {@link OrderRecord} elements into a Parquet file using default options.
     */
    public WriteResult writeStream(Stream<OrderRecord> records, Path outputPath) throws SQLException {
        return writeStream(records, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Path A1: Streams {@link OrderRecord} elements into a Parquet file (or Hive-partitioned directory)
     * via {@link DuckDBAppender} and atomic rename.
     */
    public WriteResult writeStream(Stream<OrderRecord> records, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        return writeStream(records.iterator(), outputPath, options);
    }

    /**
     * Path A1: Streams an {@link Iterator} of {@link OrderRecord} into a Parquet file using default options.
     */
    public WriteResult writeStream(Iterator<OrderRecord> records, Path outputPath) throws SQLException {
        return writeStream(records, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Path A1: Streams an {@link Iterator} of {@link OrderRecord} into a session-scoped {@code TEMP TABLE}
     * using {@link DuckDBAppender} with periodic chunk flushes, sorts if configured, exports via {@code COPY},
     * and commits atomically to {@code outputPath}.
     */
    public WriteResult writeStream(Iterator<OrderRecord> records, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        validateColumnsExist(options.sortByColumns(), OrderRecord.ALLOWED_COLUMNS, "sortByColumns");
        validateColumnsExist(options.partitionByColumns(), OrderRecord.ALLOWED_COLUMNS, "partitionByColumns");

        long startNanos = System.nanoTime();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = !options.partitionByColumns().isEmpty();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output path: " + normalizedOutput, e);
        }

        String tempTable = ParquetWriteSupport.newTempTableName("tmp_orders");
        Path stagingPath = null;
        boolean committed = false;

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {

            st.execute(OrderRecord.createTempTableDdl(tempTable));

            long rowCount = 0L;
            int batchCount = 0;
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, tempTable)) {
                while (records.hasNext()) {
                    OrderRecord record = Objects.requireNonNull(records.next(), "OrderRecord element must not be null");
                    ParquetWriteSupport.appendOrderRecord(appender, record);
                    rowCount++;
                    batchCount++;
                    if (batchCount >= options.chunkFlushSize()) {
                        appender.flush();
                        batchCount = 0;
                    }
                }
                if (batchCount > 0) {
                    appender.flush();
                }
            }

            if (partitioned) {
                stagingPath = ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "hive-stage");
                String copySql = ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, stagingPath, options, true);
                st.execute(copySql);
                ParquetWriteSupport.commitDirectory(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.debug("Appender wrote {} rows to Hive-partitioned dir {} ({} files, {} bytes) in {} ms",
                        rowCount, normalizedOutput, partFiles.size(), totalBytes, elapsedMs);
                return new WriteResult(normalizedOutput, partFiles, rowCount, totalBytes, elapsedMs, options.compression());
            } else {
                stagingPath = ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
                String copySql = ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, stagingPath, options, false);
                st.execute(copySql);
                ParquetWriteSupport.atomicMove(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                long totalBytes = Files.size(normalizedOutput);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.debug("Appender wrote {} rows to {} ({} bytes) in {} ms",
                        rowCount, normalizedOutput, totalBytes, elapsedMs);
                return new WriteResult(normalizedOutput, List.of(normalizedOutput), rowCount, totalBytes, elapsedMs, options.compression());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write or commit Parquet output: " + normalizedOutput, e);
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

    /**
     * Path A2: Streams a JDBC {@link ResultSet} into a Parquet file using default options.
     */
    public WriteResult writeFromJdbcResultSet(ResultSet resultSet, Path outputPath) throws SQLException {
        return writeFromJdbcResultSet(resultSet, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Path A2: Dynamically inspects {@link ResultSetMetaData}, creates a matching DuckDB {@code TEMP TABLE},
     * streams every row via {@link DuckDBAppender} with bounded O(chunk) memory, runs sorted/compressed {@code COPY},
     * and commits atomically to {@code outputPath}.
     */
    public WriteResult writeFromJdbcResultSet(ResultSet resultSet, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(resultSet, "resultSet must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        ResultSetMetaData meta = resultSet.getMetaData();
        int colCount = meta.getColumnCount();
        if (colCount < 1) {
            throw new IllegalArgumentException("ResultSet contains no columns");
        }

        List<JdbcColumnSpec> columns = inspectResultSetColumns(meta, colCount);
        Set<String> columnNames = columns.stream().map(JdbcColumnSpec::name).collect(Collectors.toSet());
        validateColumnsExist(options.sortByColumns(), columnNames, "sortByColumns");
        validateColumnsExist(options.partitionByColumns(), columnNames, "partitionByColumns");

        long startNanos = System.nanoTime();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = !options.partitionByColumns().isEmpty();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output path: " + normalizedOutput, e);
        }

        String tempTable = ParquetWriteSupport.newTempTableName("tmp_jdbc");
        String ddl = buildTempTableDdl(tempTable, columns);
        Path stagingPath = null;
        boolean committed = false;

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {

            st.execute(ddl);

            long rowCount = 0L;
            int batchCount = 0;
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, tempTable)) {
                while (resultSet.next()) {
                    appender.beginRow();
                    for (JdbcColumnSpec col : columns) {
                        appendJdbcColumn(appender, resultSet, col);
                    }
                    appender.endRow();
                    rowCount++;
                    batchCount++;
                    if (batchCount >= options.chunkFlushSize()) {
                        appender.flush();
                        batchCount = 0;
                    }
                }
                if (batchCount > 0) {
                    appender.flush();
                }
            }

            if (partitioned) {
                stagingPath = ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "hive-stage");
                String copySql = ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, stagingPath, options, true);
                st.execute(copySql);
                ParquetWriteSupport.commitDirectory(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                return new WriteResult(normalizedOutput, partFiles, rowCount, totalBytes, elapsedMs, options.compression());
            } else {
                stagingPath = ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
                String copySql = ParquetWriteSupport.buildCopySql("SELECT * FROM " + tempTable, stagingPath, options, false);
                st.execute(copySql);
                ParquetWriteSupport.atomicMove(stagingPath, normalizedOutput, options.overwrite());
                committed = true;

                long totalBytes = Files.size(normalizedOutput);
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                return new WriteResult(normalizedOutput, List.of(normalizedOutput), rowCount, totalBytes, elapsedMs, options.compression());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to commit JDBC ResultSet Parquet output: " + normalizedOutput, e);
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

    static void validateColumnsExist(List<String> requested, Set<String> available, String field) {
        for (String col : requested) {
            if (!available.contains(col)) {
                throw new IllegalArgumentException(field + " references unknown column '" + col + "', available: " + available);
            }
        }
    }

    static List<JdbcColumnSpec> inspectResultSetColumns(ResultSetMetaData meta, int colCount) throws SQLException {
        List<JdbcColumnSpec> specs = new ArrayList<>(colCount);
        Set<String> seenNames = new HashSet<>();
        for (int i = 1; i <= colCount; i++) {
            String rawLabel = meta.getColumnLabel(i);
            if (rawLabel == null || rawLabel.isBlank()) {
                rawLabel = meta.getColumnName(i);
            }
            if (rawLabel == null || rawLabel.isBlank()) {
                rawLabel = "col_" + i;
            }
            if (rawLabel.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("Column name contains NUL byte");
            }
            String uniqueName = rawLabel;
            int suffix = 1;
            while (!seenNames.add(uniqueName)) {
                uniqueName = rawLabel + "_" + (++suffix);
            }

            int jdbcType = meta.getColumnType(i);
            String typeName = meta.getColumnTypeName(i);
            String upperTypeName = typeName == null ? "" : typeName.toUpperCase(Locale.ROOT);
            int precision = meta.getPrecision(i);
            int scale = meta.getScale(i);

            specs.add(resolveJdbcColumnSpec(i, uniqueName, jdbcType, upperTypeName, precision, scale));
        }
        return specs;
    }

    private static JdbcColumnSpec resolveJdbcColumnSpec(
            int index, String name, int jdbcType, String upperTypeName, int precision, int scale) {
        if (upperTypeName.contains("UUID")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.UUID, "UUID", -1);
        }
        if (upperTypeName.contains("BOOL")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.BOOLEAN, "BOOLEAN", -1);
        }
        if (upperTypeName.contains("BIGINT") || upperTypeName.contains("INT8")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.BIGINT, "BIGINT", -1);
        }
        if (upperTypeName.contains("TIMESTAMP") || upperTypeName.contains("DATETIME")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.TIMESTAMP, "TIMESTAMP", -1);
        }
        if (upperTypeName.equals("DATE")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.DATE, "DATE", -1);
        }
        if (upperTypeName.equals("TIME")) {
            return new JdbcColumnSpec(index, name, DuckTargetType.TIME, "TIME", -1);
        }

        return switch (jdbcType) {
            case Types.BIGINT -> new JdbcColumnSpec(index, name, DuckTargetType.BIGINT, "BIGINT", -1);
            case Types.INTEGER, Types.SMALLINT, Types.TINYINT ->
                    new JdbcColumnSpec(index, name, DuckTargetType.INTEGER, "INTEGER", -1);
            case Types.BOOLEAN, Types.BIT ->
                    new JdbcColumnSpec(index, name, DuckTargetType.BOOLEAN, "BOOLEAN", -1);
            case Types.FLOAT, Types.REAL ->
                    new JdbcColumnSpec(index, name, DuckTargetType.DOUBLE, "DOUBLE", -1);
            case Types.DOUBLE ->
                    new JdbcColumnSpec(index, name, DuckTargetType.DOUBLE, "DOUBLE", -1);
            case Types.DECIMAL, Types.NUMERIC -> {
                if (precision > 0 && precision <= 38 && scale >= 0 && scale <= precision) {
                    yield new JdbcColumnSpec(index, name, DuckTargetType.DECIMAL,
                            "DECIMAL(" + precision + "," + scale + ")", scale);
                }
                Matcher m = DECIMAL_TYPE_PATTERN.matcher(upperTypeName);
                if (m.find()) {
                    int parsedPrecision = Integer.parseInt(m.group(1));
                    int parsedScale = Integer.parseInt(m.group(2));
                    if (parsedPrecision > 0 && parsedPrecision <= 38 && parsedScale >= 0 && parsedScale <= parsedPrecision) {
                        yield new JdbcColumnSpec(index, name, DuckTargetType.DECIMAL,
                                "DECIMAL(" + parsedPrecision + "," + parsedScale + ")", parsedScale);
                    }
                }
                yield new JdbcColumnSpec(index, name, DuckTargetType.DOUBLE, "DOUBLE", -1);
            }
            case Types.DATE -> new JdbcColumnSpec(index, name, DuckTargetType.DATE, "DATE", -1);
            case Types.TIME, Types.TIME_WITH_TIMEZONE ->
                    new JdbcColumnSpec(index, name, DuckTargetType.TIME, "TIME", -1);
            case Types.TIMESTAMP ->
                    new JdbcColumnSpec(index, name, DuckTargetType.TIMESTAMP, "TIMESTAMP", -1);
            case Types.TIMESTAMP_WITH_TIMEZONE ->
                    new JdbcColumnSpec(index, name, DuckTargetType.OFFSET_TIMESTAMP, "TIMESTAMPTZ", -1);
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB ->
                    new JdbcColumnSpec(index, name, DuckTargetType.BLOB, "BLOB", -1);
            default -> new JdbcColumnSpec(index, name, DuckTargetType.VARCHAR, "VARCHAR", -1);
        };
    }

    static String buildTempTableDdl(String tableName, List<JdbcColumnSpec> columns) {
        String colsDdl = columns.stream()
                .map(c -> "\"" + c.name().replace("\"", "\"\"") + "\" " + c.duckDbSqlType())
                .collect(Collectors.joining(", "));
        return "CREATE TEMP TABLE " + tableName + " (" + colsDdl + ")";
    }

    static void appendJdbcColumn(DuckDBAppender appender, ResultSet rs, JdbcColumnSpec col) throws SQLException {
        Object raw = rs.getObject(col.index());
        if (raw == null || rs.wasNull()) {
            appender.appendNull();
            return;
        }

        switch (col.targetType()) {
            case BIGINT -> appender.append(toLong(raw));
            case INTEGER -> appender.append(toInt(raw));
            case BOOLEAN -> appender.append(toBoolean(raw));
            case DOUBLE -> appender.append(toDouble(raw));
            case DECIMAL -> {
                BigDecimal bd = toBigDecimal(raw);
                if (bd.scale() != col.decimalScale()) {
                    bd = bd.setScale(col.decimalScale(), RoundingMode.HALF_UP);
                }
                appender.append(bd);
            }
            case DATE -> appender.append(toLocalDate(raw, rs, col.index()));
            case TIME -> appender.append(toLocalTime(raw, rs, col.index()));
            case TIMESTAMP -> appender.append(toLocalDateTime(raw, rs, col.index()));
            case OFFSET_TIMESTAMP -> appender.append(toOffsetDateTime(raw));
            case UUID -> appender.append(raw instanceof UUID u ? u : UUID.fromString(raw.toString()));
            case BLOB -> appender.append(raw instanceof byte[] bytes ? bytes : rs.getBytes(col.index()));
            case VARCHAR -> appender.append(raw instanceof String s ? s : rs.getString(col.index()));
        }
    }

    private static long toLong(Object raw) {
        if (raw instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(raw.toString().trim());
    }

    private static int toInt(Object raw) {
        if (raw instanceof Number n) {
            return n.intValue();
        }
        return Integer.parseInt(raw.toString().trim());
    }

    private static boolean toBoolean(Object raw) {
        if (raw instanceof Boolean b) {
            return b;
        }
        if (raw instanceof Number n) {
            return n.intValue() != 0;
        }
        String s = raw.toString().trim();
        if ("1".equals(s)) {
            return true;
        }
        if ("0".equals(s)) {
            return false;
        }
        return Boolean.parseBoolean(s);
    }

    private static double toDouble(Object raw) {
        if (raw instanceof Number n) {
            return n.doubleValue();
        }
        return Double.parseDouble(raw.toString().trim());
    }

    private static BigDecimal toBigDecimal(Object raw) {
        if (raw instanceof BigDecimal bd) {
            return bd;
        }
        if (raw instanceof Long l) {
            return BigDecimal.valueOf(l);
        }
        if (raw instanceof Integer i) {
            return BigDecimal.valueOf(i);
        }
        if (raw instanceof Double d) {
            return BigDecimal.valueOf(d);
        }
        return new BigDecimal(raw.toString().trim());
    }

    private static LocalDate toLocalDate(Object raw, ResultSet rs, int index) throws SQLException {
        if (raw instanceof LocalDate ld) {
            return ld;
        }
        if (raw instanceof Date d) {
            return d.toLocalDate();
        }
        if (raw instanceof String s) {
            return LocalDate.parse(s.trim());
        }
        Date sqlDate = rs.getDate(index);
        return sqlDate.toLocalDate();
    }

    private static LocalTime toLocalTime(Object raw, ResultSet rs, int index) throws SQLException {
        if (raw instanceof LocalTime lt) {
            return lt;
        }
        if (raw instanceof Time t) {
            return t.toLocalTime();
        }
        if (raw instanceof String s) {
            return LocalTime.parse(s.trim());
        }
        Time sqlTime = rs.getTime(index);
        return sqlTime.toLocalTime();
    }

    private static LocalDateTime toLocalDateTime(Object raw, ResultSet rs, int index) throws SQLException {
        if (raw instanceof LocalDateTime ldt) {
            return ldt;
        }
        if (raw instanceof Timestamp ts) {
            return ts.toLocalDateTime();
        }
        if (raw instanceof String s) {
            return LocalDateTime.parse(s.trim().replace(' ', 'T'));
        }
        Timestamp ts = rs.getTimestamp(index);
        return ts.toLocalDateTime();
    }

    private static OffsetDateTime toOffsetDateTime(Object raw) {
        if (raw instanceof OffsetDateTime odt) {
            return odt;
        }
        return OffsetDateTime.parse(raw.toString().trim().replace(' ', 'T'));
    }

    enum DuckTargetType {
        BIGINT,
        INTEGER,
        BOOLEAN,
        DOUBLE,
        DECIMAL,
        DATE,
        TIME,
        TIMESTAMP,
        OFFSET_TIMESTAMP,
        UUID,
        BLOB,
        VARCHAR
    }

    record JdbcColumnSpec(
            int index,
            String name,
            DuckTargetType targetType,
            String duckDbSqlType,
            int decimalScale
    ) {
    }
}
