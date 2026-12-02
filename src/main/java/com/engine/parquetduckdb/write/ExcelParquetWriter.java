package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import org.dhatim.fastexcel.reader.Cell;
import org.dhatim.fastexcel.reader.CellType;
import org.dhatim.fastexcel.reader.ReadableWorkbook;
import org.dhatim.fastexcel.reader.Row;
import org.dhatim.fastexcel.reader.Sheet;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

/**
 * 100% offline streaming {@code .xlsx -> Parquet} writer using {@code org.dhatim:fastexcel-reader}
 * and {@link DuckDBAppender}.
 *
 * <p>Requires zero network access and zero DuckDB extension downloads. Lazily streams Excel rows
 * via StAX/SAX, infers column types from a bounded 512-row sample (or uses explicit column types),
 * appends into a session-scoped DuckDB {@code TEMP TABLE} with periodic flushes, and commits
 * sorted ZSTD Parquet atomically.
 */
public final class ExcelParquetWriter {

    private static final Logger log = LoggerFactory.getLogger(ExcelParquetWriter.class);
    private static final int TYPE_SAMPLE_ROWS = 512;

    private final DuckDbConnectionManager connectionManager;

    public ExcelParquetWriter(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
    }

    public WriteResult writeFromXlsxOffline(Path xlsxPath, Path outputPath) throws SQLException, IOException {
        return writeFromXlsxOffline(xlsxPath, null, true, outputPath, ParquetWriteOptions.defaults(), Map.of());
    }

    public WriteResult writeFromXlsxOffline(
            Path xlsxPath,
            String sheetName,
            boolean hasHeader,
            Path outputPath,
            ParquetWriteOptions options
    ) throws SQLException, IOException {
        return writeFromXlsxOffline(xlsxPath, sheetName, hasHeader, outputPath, options, Map.of());
    }

    /**
     * Streams a worksheet from {@code xlsxPath} offline via {@code fastexcel-reader} into a sorted
     * and compressed Parquet file/Hive directory with atomic commit.
     */
    public WriteResult writeFromXlsxOffline(
            Path xlsxPath,
            String sheetName,
            boolean hasHeader,
            Path outputPath,
            ParquetWriteOptions options,
            Map<String, String> explicitColumnTypes
    ) throws SQLException, IOException {
        Objects.requireNonNull(xlsxPath, "xlsxPath must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        long startNanos = System.nanoTime();
        Path normalizedInput = xlsxPath.toAbsolutePath().normalize();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = !options.partitionByColumns().isEmpty();
        ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());

        try (InputStream in = Files.newInputStream(normalizedInput);
             ReadableWorkbook wb = new ReadableWorkbook(in)) {
            Sheet sheet = resolveSheet(wb, sheetName);
            try (Stream<Row> rowStream = sheet.openStream()) {
                Iterator<Row> it = rowStream.iterator();
                if (!it.hasNext()) {
                    throw new IllegalArgumentException("Excel sheet is empty: " + sheet.getName());
                }

                List<Row> sampleBuffer = new ArrayList<>(TYPE_SAMPLE_ROWS);
                Row headerRow = hasHeader ? it.next() : null;
                while (it.hasNext() && sampleBuffer.size() < TYPE_SAMPLE_ROWS) {
                    sampleBuffer.add(it.next());
                }

                int colCount = determineColumnCount(headerRow, sampleBuffer);
                if (colCount <= 0) {
                    throw new IllegalArgumentException("Excel sheet has zero columns: " + sheet.getName());
                }

                List<String> columnNames = buildColumnNames(headerRow, colCount);
                List<InferredType> columnTypes = determineColumnTypes(
                        columnNames, sampleBuffer, colCount, explicitColumnTypes);

                return appendAndCopyToParquet(
                        columnNames, columnTypes, sampleBuffer, it, normalizedOutput, options, partitioned, startNanos);
            }
        }
    }

    private WriteResult appendAndCopyToParquet(
            List<String> columnNames,
            List<InferredType> columnTypes,
            List<Row> sampleBuffer,
            Iterator<Row> remainingRows,
            Path normalizedOutput,
            ParquetWriteOptions options,
            boolean partitioned,
            long startNanos
    ) throws SQLException, IOException {
        String tempTable = ParquetWriteSupport.newTempTableName("tmp_xlsx_ingest");
        Path stagingPath = partitioned
                ? ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "hive-xlsx-stage")
                : ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
        boolean committed = false;

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {
            st.execute(buildCreateTempTableSql(tempTable, columnNames, columnTypes));
            try {
                long rowCount = 0L;
                int flushLimit = options.chunkFlushSize();
                try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, tempTable)) {
                    for (Row row : sampleBuffer) {
                        appendRow(appender, row, columnTypes);
                        rowCount++;
                        if (rowCount % flushLimit == 0) {
                            appender.flush();
                        }
                    }
                    while (remainingRows.hasNext()) {
                        appendRow(appender, remainingRows.next(), columnTypes);
                        rowCount++;
                        if (rowCount % flushLimit == 0) {
                            appender.flush();
                        }
                    }
                }

                String copySql = ParquetWriteSupport.buildCopySql(
                        "SELECT * FROM " + tempTable, stagingPath, options, partitioned);
                st.execute(copySql);

                if (partitioned) {
                    ParquetWriteSupport.commitDirectory(stagingPath, normalizedOutput, options.overwrite());
                    committed = true;
                    List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                    long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    log.debug("Offline fastexcel-reader wrote {} rows to Hive dir {} in {} ms",
                            rowCount, normalizedOutput, elapsedMs);
                    return new WriteResult(normalizedOutput, partFiles, rowCount, totalBytes, elapsedMs, options.compression());
                } else {
                    ParquetWriteSupport.atomicMove(stagingPath, normalizedOutput, options.overwrite());
                    committed = true;
                    long totalBytes = Files.size(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    log.debug("Offline fastexcel-reader wrote {} rows to {} ({} bytes) in {} ms",
                            rowCount, normalizedOutput, totalBytes, elapsedMs);
                    return new WriteResult(normalizedOutput, List.of(normalizedOutput), rowCount, totalBytes, elapsedMs, options.compression());
                }
            } finally {
                ParquetWriteSupport.dropTempTableQuietly(st, tempTable);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write Parquet from Excel: " + normalizedOutput, e);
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

    private static Sheet resolveSheet(ReadableWorkbook wb, String sheetName) {
        if (sheetName == null || sheetName.isBlank()) {
            Sheet first = wb.getFirstSheet();
            if (first == null) {
                throw new IllegalArgumentException("Workbook contains no worksheets");
            }
            return first;
        }
        return wb.findSheet(sheetName.trim())
                .orElseThrow(() -> new IllegalArgumentException("Worksheet not found: " + sheetName));
    }

    private static int determineColumnCount(Row headerRow, List<Row> sampleBuffer) {
        int max = headerRow != null ? headerRow.getCellCount() : 0;
        for (Row r : sampleBuffer) {
            max = Math.max(max, r.getCellCount());
        }
        return max;
    }

    private static List<String> buildColumnNames(Row headerRow, int colCount) {
        List<String> names = new ArrayList<>(colCount);
        Set<String> used = new HashSet<>();
        for (int c = 0; c < colCount; c++) {
            String raw = headerRow != null ? headerRow.getCellText(c) : null;
            String base = sanitizeColumnName(raw, c);
            String candidate = base;
            int suffix = 2;
            while (!used.add(candidate)) {
                candidate = base + "_" + suffix++;
            }
            names.add(candidate);
        }
        return names;
    }

    private static String sanitizeColumnName(String raw, int colIndex) {
        if (raw == null || raw.isBlank()) {
            return "col_" + (colIndex + 1);
        }
        String cleaned = raw.trim().replaceAll("[^A-Za-z0-9_]", "_");
        if (cleaned.isEmpty() || !Character.isLetter(cleaned.charAt(0)) && cleaned.charAt(0) != '_') {
            cleaned = "col_" + cleaned;
        }
        return cleaned;
    }

    private static List<InferredType> determineColumnTypes(
            List<String> columnNames,
            List<Row> sampleBuffer,
            int colCount,
            Map<String, String> explicitColumnTypes
    ) {
        List<InferredType> result = new ArrayList<>(colCount);
        for (int c = 0; c < colCount; c++) {
            String colName = columnNames.get(c);
            String explicit = explicitColumnTypes != null ? explicitColumnTypes.get(colName) : null;
            if (explicit != null && !explicit.isBlank()) {
                result.add(InferredType.fromSqlType(explicit));
            } else {
                result.add(inferColumnType(sampleBuffer, c));
            }
        }
        return result;
    }

    private static InferredType inferColumnType(List<Row> sampleBuffer, int colIdx) {
        boolean sawBoolean = false;
        boolean sawInteger = false;
        boolean sawDouble = false;
        boolean sawDate = false;
        boolean sawString = false;

        for (Row row : sampleBuffer) {
            if (!row.hasCell(colIdx)) {
                continue;
            }
            Cell cell = row.getCell(colIdx);
            if (cell == null || cell.getType() == CellType.EMPTY) {
                continue;
            }
            switch (cell.getType()) {
                case BOOLEAN -> sawBoolean = true;
                case NUMBER -> {
                    if (isDateFormatted(cell)) {
                        sawDate = true;
                    } else {
                        BigDecimal bd = cell.asNumber();
                        if (bd != null && isIntegralLong(bd)) {
                            sawInteger = true;
                        } else {
                            sawDouble = true;
                        }
                    }
                }
                case STRING, FORMULA, ERROR -> sawString = true;
            }
            if (sawString) {
                return InferredType.VARCHAR;
            }
        }

        int kindCount = (sawBoolean ? 1 : 0) + ((sawInteger || sawDouble) ? 1 : 0) + (sawDate ? 1 : 0);
        if (kindCount != 1) {
            return InferredType.VARCHAR;
        }
        if (sawBoolean) {
            return InferredType.BOOLEAN;
        }
        if (sawDate) {
            return InferredType.TIMESTAMP;
        }
        return sawDouble ? InferredType.DOUBLE : InferredType.BIGINT;
    }

    private static boolean isDateFormatted(Cell cell) {
        String fmt = cell.getDataFormatString();
        if (fmt == null || fmt.isBlank()) {
            return false;
        }
        String lower = fmt.toLowerCase();
        return (lower.contains("yy") || lower.contains("dd") || lower.contains("hh:mm"))
                && !lower.contains("0.00")
                && !lower.contains("#,##0");
    }

    private static boolean isIntegralLong(BigDecimal bd) {
        if (bd.stripTrailingZeros().scale() > 0) {
            return false;
        }
        try {
            bd.longValueExact();
            return true;
        } catch (ArithmeticException e) {
            return false;
        }
    }

    private static String buildCreateTempTableSql(
            String tableName,
            List<String> columnNames,
            List<InferredType> columnTypes
    ) {
        StringBuilder sb = new StringBuilder("CREATE TEMP TABLE ").append(tableName).append(" (");
        for (int i = 0; i < columnNames.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(ParquetWriteSupport.quoteIdentifier(columnNames.get(i)))
                    .append(' ')
                    .append(columnTypes.get(i).sqlType());
        }
        sb.append(')');
        return sb.toString();
    }

    private static void appendRow(DuckDBAppender appender, Row row, List<InferredType> columnTypes)
            throws SQLException {
        appender.beginRow();
        for (int c = 0; c < columnTypes.size(); c++) {
            Cell cell = row.hasCell(c) ? row.getCell(c) : null;
            if (cell == null || cell.getType() == CellType.EMPTY) {
                appender.appendNull();
                continue;
            }
            InferredType target = columnTypes.get(c);
            switch (target) {
                case BOOLEAN -> {
                    Boolean b = safeBoolean(cell);
                    if (b == null) {
                        appender.appendNull();
                    } else {
                        appender.append(b.booleanValue());
                    }
                }
                case BIGINT -> {
                    BigDecimal bd = safeNumber(cell);
                    if (bd == null) {
                        appender.appendNull();
                    } else {
                        appender.append(bd.longValue());
                    }
                }
                case DOUBLE -> {
                    BigDecimal bd = safeNumber(cell);
                    if (bd == null) {
                        appender.appendNull();
                    } else {
                        appender.append(bd.doubleValue());
                    }
                }
                case TIMESTAMP -> {
                    LocalDateTime ldt = safeDate(cell);
                    if (ldt == null) {
                        appender.appendNull();
                    } else {
                        appender.append(ldt);
                    }
                }
                case VARCHAR -> {
                    String text = safeText(cell);
                    if (text == null) {
                        appender.appendNull();
                    } else {
                        appender.append(text);
                    }
                }
            }
        }
        appender.endRow();
    }

    private static Boolean safeBoolean(Cell cell) {
        try {
            return cell.asBoolean();
        } catch (RuntimeException e) {
            String raw = cell.getText();
            if ("true".equalsIgnoreCase(raw) || "1".equals(raw)) {
                return Boolean.TRUE;
            }
            if ("false".equalsIgnoreCase(raw) || "0".equals(raw)) {
                return Boolean.FALSE;
            }
            return null;
        }
    }

    private static BigDecimal safeNumber(Cell cell) {
        try {
            return cell.asNumber();
        } catch (RuntimeException e) {
            String text = cell.getText();
            if (text == null || text.isBlank()) {
                return null;
            }
            try {
                return new BigDecimal(text.trim());
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
    }

    private static LocalDateTime safeDate(Cell cell) {
        try {
            return cell.asDate();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String safeText(Cell cell) {
        if (cell.getType() == CellType.NUMBER && isDateFormatted(cell)) {
            LocalDateTime ldt = safeDate(cell);
            if (ldt != null) {
                return ldt.toString();
            }
        }
        if (cell.getType() == CellType.NUMBER) {
            BigDecimal bd = safeNumber(cell);
            if (bd != null) {
                return bd.toPlainString();
            }
        }
        return cell.getText();
    }

    enum InferredType {
        BOOLEAN("BOOLEAN"),
        BIGINT("BIGINT"),
        DOUBLE("DOUBLE"),
        TIMESTAMP("TIMESTAMP"),
        VARCHAR("VARCHAR");

        private final String sqlType;

        InferredType(String sqlType) {
            this.sqlType = sqlType;
        }

        String sqlType() {
            return sqlType;
        }

        static InferredType fromSqlType(String raw) {
            String upper = raw.trim().toUpperCase();
            if (upper.startsWith("BOOL")) {
                return BOOLEAN;
            }
            if (upper.contains("INT")) {
                return BIGINT;
            }
            if (upper.contains("DOUBLE") || upper.contains("FLOAT") || upper.contains("DEC") || upper.contains("NUM")) {
                return DOUBLE;
            }
            if (upper.contains("TIME") || upper.contains("DATE")) {
                return TIMESTAMP;
            }
            return VARCHAR;
        }
    }
}
