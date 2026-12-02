package com.engine.parquetduckdb.export;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.dhatim.fastexcel.Workbook;
import org.dhatim.fastexcel.Worksheet;
import org.duckdb.DuckDBConnection;

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.zip.GZIPOutputStream;

/**
 * Streaming exporter for Parquet datasets supporting:
 * <ul>
 *   <li>Native zero-Java-RAM {@code COPY (<filtered_sorted_query>) TO '<tmp>' (...)} + atomic rename
 *       for {@code .parquet}, {@code .csv}, {@code .csv.gz}, and {@code .ndjson}.</li>
 *   <li>Direct O(1)-RAM streaming to any Java {@link OutputStream} with RFC 4180 CSV escaping,
 *       optional UTF-8 BOM ({@code 0xEF 0xBB 0xBF}), GZIP compression, NDJSON, and Excel
 *       {@code 1,048,576}-row limit enforcement.</li>
 * </ul>
 */
public final class StreamingParquetExporter {

    private static final byte[] UTF8_BOM = new byte[]{(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
    private static final int STREAM_BUFFER_BYTES = 64 * 1024;
    private static final int FASTEXCEL_FLUSH_INTERVAL = 2_000;
    private static final String EXCEL_APP_NAME = "JavaParquetDuckDbEngine";
    private static final String EXCEL_APP_VERSION = "1.0";

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final DuckDbConnectionManager connectionManager;
    private final ParquetMetadataInspector inspector;

    public StreamingParquetExporter(DuckDbConnectionManager connectionManager) {
        this(connectionManager, new ParquetMetadataInspector(connectionManager));
    }

    public StreamingParquetExporter(
            DuckDbConnectionManager connectionManager,
            ParquetMetadataInspector inspector
    ) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.inspector = Objects.requireNonNull(inspector, "inspector must not be null");
    }

    /**
     * Exports a filtered and sorted slice of {@code sourcePath} atomically to {@code targetFile}.
     */
    public ExportResult exportToFile(
            Path sourcePath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            ExportOptions options,
            Path targetFile
    ) throws SQLException, IOException {
        Objects.requireNonNull(sourcePath, "sourcePath must not be null");
        boolean isDir = Files.isDirectory(sourcePath);
        return exportToFile(
                ParquetMetadataInspector.resolvePathOrGlob(sourcePath),
                selectColumns,
                filter,
                sorts,
                isDir,
                options,
                targetFile
        );
    }

    /**
     * Exports a filtered and sorted slice of {@code pathOrGlob} atomically to {@code targetFile}.
     */
    public ExportResult exportToFile(
            String pathOrGlob,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            ExportOptions options,
            Path targetFile
    ) throws SQLException, IOException {
        Objects.requireNonNull(options, "options must not be null");
        Objects.requireNonNull(targetFile, "targetFile must not be null");

        long startNs = System.nanoTime();
        Path absTarget = targetFile.toAbsolutePath().normalize();
        Path parent = absTarget.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        if (!options.overwrite() && Files.exists(absTarget)) {
            throw new FileAlreadyExistsException("Target export file already exists: " + absTarget);
        }

        String tmpSuffix = options.format() == ExportFormat.XLSX_DUCKDB ? ".tmp.xlsx" : ".tmp";
        Path tmpFile = absTarget.resolveSibling(absTarget.getFileName() + "." + UUID.randomUUID() + tmpSuffix);
        try {
            long rowCount;
            if ((options.format().isCsv() && options.includeUtf8Bom()) || options.format() == ExportFormat.XLSX) {
                // Stream through O(1)-RAM Java writer (UTF-8 BOM CSV or fastexcel XLSX)
                try (OutputStream fileOut = new BufferedOutputStream(Files.newOutputStream(tmpFile), STREAM_BUFFER_BYTES)) {
                    ExportResult streamResult = exportToOutputStream(
                            pathOrGlob, selectColumns, filter, sorts, hivePartitioning, options, fileOut);
                    rowCount = streamResult.rowCount();
                }
            } else {
                rowCount = exportViaNativeCopy(
                        pathOrGlob, selectColumns, filter, sorts, hivePartitioning, options, tmpFile);
            }

            moveAtomically(tmpFile, absTarget, options.overwrite());
            long bytesWritten = Files.size(absTarget);
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new ExportResult(absTarget, options.format(), rowCount, bytesWritten, elapsedMs);
        } finally {
            Files.deleteIfExists(tmpFile);
        }
    }

    /**
     * Streams a filtered and sorted slice of {@code sourcePath} directly to {@code outputStream}
     * using O(1) Java heap memory. Does not close {@code outputStream}.
     */
    public ExportResult exportToOutputStream(
            Path sourcePath,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            ExportOptions options,
            OutputStream outputStream
    ) throws SQLException, IOException {
        Objects.requireNonNull(sourcePath, "sourcePath must not be null");
        boolean isDir = Files.isDirectory(sourcePath);
        return exportToOutputStream(
                ParquetMetadataInspector.resolvePathOrGlob(sourcePath),
                selectColumns,
                filter,
                sorts,
                isDir,
                options,
                outputStream
        );
    }

    /**
     * Streams a filtered and sorted slice of {@code pathOrGlob} directly to {@code outputStream}
     * using O(1) Java heap memory. Does not close {@code outputStream}.
     */
    public ExportResult exportToOutputStream(
            String pathOrGlob,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            ExportOptions options,
            OutputStream outputStream
    ) throws SQLException, IOException {
        Objects.requireNonNull(options, "options must not be null");
        Objects.requireNonNull(outputStream, "outputStream must not be null");

        long startNs = System.nanoTime();
        CountingOutputStream countingOut = new CountingOutputStream(outputStream);

        if (options.format() == ExportFormat.PARQUET_ZSTD || options.format() == ExportFormat.XLSX_DUCKDB) {
            Path tempDir = connectionManager.config().tempDirectory();
            String suffix = options.format() == ExportFormat.XLSX_DUCKDB ? ".tmp.xlsx" : ".parquet.tmp";
            Path tmpNative = tempDir != null
                    ? Files.createTempFile(tempDir, "export-", suffix)
                    : Files.createTempFile("export-", suffix);
            try {
                long rowCount = exportViaNativeCopy(
                        pathOrGlob, selectColumns, filter, sorts, hivePartitioning, options, tmpNative);
                Files.copy(tmpNative, countingOut);
                countingOut.flush();
                long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
                return new ExportResult(null, options.format(), rowCount, countingOut.bytesWritten(), elapsedMs);
            } finally {
                Files.deleteIfExists(tmpNative);
            }
        }

        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        Long rowLimit = options.effectiveRowLimit();

        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(pathOrGlob, hivePartitioning);
            SafeQueryBuilder.BuiltQuery query = qb.buildSelectUnbounded(fromExpression, selectColumns, filter, sorts);

            long rowCount;
            try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
                query.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    rowCount = switch (options.format()) {
                        case NDJSON -> writeNdjsonStream(rs, countingOut, rowLimit);
                        case XLSX -> writeFastExcelStream(rs, countingOut, options, rowLimit);
                        case CSV, CSV_GZIP -> writeCsvStream(rs, countingOut, options, rowLimit);
                        case PARQUET_ZSTD, XLSX_DUCKDB ->
                                throw new IllegalStateException("Unexpected native format: " + options.format());
                    };
                }
            }

            countingOut.flush();
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new ExportResult(null, options.format(), rowCount, countingOut.bytesWritten(), elapsedMs);
        }
    }

    private long exportViaNativeCopy(
            String pathOrGlob,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            boolean hivePartitioning,
            ExportOptions options,
            Path tmpFile
    ) throws SQLException {
        if (options.format() == ExportFormat.XLSX_DUCKDB) {
            connectionManager.ensureExcelExtensionLoaded();
        }
        String fromExpression = SafeQueryBuilder.readParquetSource(pathOrGlob, hivePartitioning);
        try (DuckDBConnection conn = connectionManager.openSession()) {
            SafeQueryBuilder qb = inspector.createQueryBuilder(pathOrGlob, hivePartitioning);

            Long rowLimit = options.effectiveRowLimit();
            if (options.format() == ExportFormat.XLSX_DUCKDB) {
                long singleSheetCap = options.includeHeader()
                        ? options.maxRowsPerSheet() - 1L
                        : options.maxRowsPerSheet();
                rowLimit = rowLimit == null ? singleSheetCap : Math.min(rowLimit, singleSheetCap);
            }
            if (rowLimit != null) {
                long count = countFiltered(conn, qb, fromExpression, filter);
                if (count > rowLimit) {
                    throw new IllegalStateException(
                            "Export row count " + count + " exceeds maximum allowed row limit " + rowLimit);
                }
            }

            String copyOptions = buildCopyOptionsClause(options);
            SafeQueryBuilder.BuiltQuery copyQuery = qb.buildCopyTo(
                    fromExpression, selectColumns, filter, sorts, tmpFile, copyOptions);

            long copiedRows = -1L;
            try (PreparedStatement ps = conn.prepareStatement(copyQuery.sql())) {
                copyQuery.bind(ps);
                boolean hasResultSet = ps.execute();
                if (hasResultSet) {
                    try (ResultSet rs = ps.getResultSet()) {
                        if (rs != null && rs.next()) {
                            copiedRows = rs.getLong(1);
                        }
                    }
                } else {
                    int updated = ps.getUpdateCount();
                    if (updated >= 0) {
                        copiedRows = updated;
                    }
                }
            }

            if (copiedRows < 0) {
                copiedRows = countFiltered(conn, qb, fromExpression, filter);
            }
            return copiedRows;
        }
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

    private static String buildCopyOptionsClause(ExportOptions options) {
        return switch (options.format()) {
            case PARQUET_ZSTD -> "FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL "
                    + options.zstdLevel() + ", ROW_GROUP_SIZE " + options.rowGroupSize();
            case CSV -> "FORMAT CSV, HEADER " + options.includeHeader()
                    + ", DELIMITER " + DuckDbEngineConfig.toDuckDbSqlLiteral(String.valueOf(options.delimiter()));
            case CSV_GZIP -> "FORMAT CSV, HEADER " + options.includeHeader()
                    + ", DELIMITER " + DuckDbEngineConfig.toDuckDbSqlLiteral(String.valueOf(options.delimiter()))
                    + ", COMPRESSION GZIP";
            case NDJSON -> "FORMAT JSON, ARRAY false";
            case XLSX_DUCKDB -> "FORMAT xlsx, HEADER " + options.includeHeader()
                    + ", SHEET " + DuckDbEngineConfig.toDuckDbSqlLiteral(options.sheetName());
            case XLSX -> throw new IllegalStateException("XLSX uses fastexcel streaming rather than native COPY");
        };
    }

    private static long writeCsvStream(
            ResultSet rs,
            OutputStream rawOut,
            ExportOptions options,
            Long rowLimit
    ) throws SQLException, IOException {
        boolean isGzip = options.format() == ExportFormat.CSV_GZIP;
        long rowCount = 0L;
        try (GZIPOutputStream gzipOut = isGzip ? new GZIPOutputStream(rawOut, STREAM_BUFFER_BYTES) : null) {
            OutputStream targetOut = gzipOut != null ? gzipOut : rawOut;
            if (options.includeUtf8Bom()) {
                targetOut.write(UTF8_BOM);
            }

            try (BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(targetOut, StandardCharsets.UTF_8), STREAM_BUFFER_BYTES)) {
                ResultSetMetaData meta = rs.getMetaData();
                int colCount = meta.getColumnCount();
                char delimiter = options.delimiter();

                if (options.includeHeader()) {
                    for (int i = 1; i <= colCount; i++) {
                        if (i > 1) {
                            writer.write(delimiter);
                        }
                        writeCsvField(writer, meta.getColumnLabel(i), delimiter);
                    }
                    writer.write("\r\n");
                }

                while (rs.next()) {
                    rowCount++;
                    if (rowLimit != null && rowCount > rowLimit) {
                        throw new IllegalStateException(
                                "Export row count exceeds maximum allowed row limit " + rowLimit);
                    }
                    for (int i = 1; i <= colCount; i++) {
                        if (i > 1) {
                            writer.write(delimiter);
                        }
                        String formatted = formatCsvValue(rs.getObject(i));
                        writeCsvField(writer, formatted, delimiter);
                    }
                    writer.write("\r\n");
                }

                writer.flush();
                if (gzipOut != null) {
                    gzipOut.finish();
                    gzipOut.flush();
                }
            }
        }
        return rowCount;
    }

    private static long writeNdjsonStream(
            ResultSet rs,
            OutputStream rawOut,
            Long rowLimit
    ) throws SQLException, IOException {
        BufferedWriter writer = new BufferedWriter(
                new OutputStreamWriter(rawOut, StandardCharsets.UTF_8), STREAM_BUFFER_BYTES);

        ResultSetMetaData meta = rs.getMetaData();
        int colCount = meta.getColumnCount();
        List<String> colNames = new ArrayList<>(colCount);
        for (int i = 1; i <= colCount; i++) {
            colNames.add(meta.getColumnLabel(i));
        }

        Map<String, Object> row = new LinkedHashMap<>(colCount);
        long rowCount = 0L;
        while (rs.next()) {
            rowCount++;
            if (rowLimit != null && rowCount > rowLimit) {
                throw new IllegalStateException(
                        "Export row count exceeds maximum allowed row limit " + rowLimit);
            }
            row.clear();
            for (int i = 0; i < colCount; i++) {
                row.put(colNames.get(i), normalizeJsonValue(rs.getObject(i + 1)));
            }
            writer.write(JSON_MAPPER.writeValueAsString(row));
            writer.write('\n');
        }
        writer.flush();
        return rowCount;
    }

    private static long writeFastExcelStream(
            ResultSet rs,
            OutputStream rawOut,
            ExportOptions options,
            Long totalRowLimit
    ) throws SQLException, IOException {
        ResultSetMetaData meta = rs.getMetaData();
        int colCount = meta.getColumnCount();
        List<String> headers = new ArrayList<>(colCount);
        for (int i = 1; i <= colCount; i++) {
            headers.add(meta.getColumnLabel(i));
        }

        long maxDataRowsPerSheet = options.includeHeader()
                ? options.maxRowsPerSheet() - 1L
                : options.maxRowsPerSheet();

        long totalRows = 0L;
        int sheetIndex = 1;
        long dataRowsInSheet = 0L;
        int excelRowIdx = 0;

        try (Workbook wb = new Workbook(rawOut, EXCEL_APP_NAME, EXCEL_APP_VERSION)) {
            Worksheet ws = wb.newWorksheet(options.sheetName());
            if (options.includeHeader()) {
                writeExcelHeaderRow(ws, headers);
                excelRowIdx = 1;
            }

            while (rs.next()) {
                totalRows++;
                if (totalRowLimit != null && totalRows > totalRowLimit) {
                    throw new IllegalStateException(
                            "Export row count exceeds maximum allowed row limit " + totalRowLimit);
                }
                if (dataRowsInSheet >= maxDataRowsPerSheet) {
                    if (!options.autoSplitSheets()) {
                        throw new IllegalStateException(
                                "Export row count exceeds single-sheet limit " + options.maxRowsPerSheet());
                    }
                    ws.finish();
                    sheetIndex++;
                    ws = wb.newWorksheet(buildRolloverSheetName(options.sheetName(), sheetIndex));
                    dataRowsInSheet = 0L;
                    excelRowIdx = 0;
                    if (options.includeHeader()) {
                        writeExcelHeaderRow(ws, headers);
                        excelRowIdx = 1;
                    }
                }

                for (int c = 0; c < colCount; c++) {
                    writeExcelCell(ws, excelRowIdx, c, rs.getObject(c + 1));
                }
                excelRowIdx++;
                dataRowsInSheet++;

                if (dataRowsInSheet % FASTEXCEL_FLUSH_INTERVAL == 0) {
                    ws.flush();
                }
            }

            ws.finish();
            wb.finish();
        }
        return totalRows;
    }

    private static void writeExcelHeaderRow(Worksheet ws, List<String> headers) {
        for (int c = 0; c < headers.size(); c++) {
            ws.value(0, c, headers.get(c));
            ws.style(0, c).bold().set();
        }
    }

    private static void writeExcelCell(Worksheet ws, int row, int col, Object val) {
        switch (val) {
            case null -> {
                // Leave cell blank for SQL NULL
            }
            case Boolean b -> ws.value(row, col, b);
            case BigDecimal bd -> ws.value(row, col, bd);
            case Number n -> ws.value(row, col, n);
            case Date d -> {
                ws.value(row, col, d.toLocalDate());
                ws.style(row, col).format("yyyy-mm-dd").set();
            }
            case Timestamp ts -> {
                ws.value(row, col, ts.toLocalDateTime());
                ws.style(row, col).format("yyyy-mm-dd hh:mm:ss").set();
            }
            case LocalDate ld -> {
                ws.value(row, col, ld);
                ws.style(row, col).format("yyyy-mm-dd").set();
            }
            case LocalDateTime ldt -> {
                ws.value(row, col, ldt);
                ws.style(row, col).format("yyyy-mm-dd hh:mm:ss").set();
            }
            default -> ws.value(row, col, val.toString());
        }
    }

    static String buildRolloverSheetName(String baseName, int sheetIndex) {
        String suffix = "_" + sheetIndex;
        int maxBaseLen = ExportOptions.EXCEL_SHEET_NAME_MAX_LEN - suffix.length();
        String prefix = baseName.length() > maxBaseLen ? baseName.substring(0, maxBaseLen) : baseName;
        return prefix + suffix;
    }

    /**
     * Escapes and writes a single field according to RFC 4180.
     */
    static void writeCsvField(BufferedWriter writer, String value, char delimiter) throws IOException {
        if (value == null) {
            return;
        }
        boolean needsQuotes = value.indexOf(delimiter) >= 0
                || value.indexOf('"') >= 0
                || value.indexOf('\r') >= 0
                || value.indexOf('\n') >= 0;
        if (!needsQuotes) {
            writer.write(value);
            return;
        }
        writer.write('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '"') {
                writer.write("\"\"");
            } else {
                writer.write(c);
            }
        }
        writer.write('"');
    }

    private static String formatCsvValue(Object val) {
        if (val == null) {
            return null;
        }
        if (val instanceof BigDecimal bd) {
            return bd.toPlainString();
        }
        if (val instanceof Timestamp ts) {
            return ts.toLocalDateTime().toString();
        }
        if (val instanceof Date d) {
            return d.toLocalDate().toString();
        }
        return val.toString();
    }

    private static Object normalizeJsonValue(Object val) {
        if (val == null) {
            return null;
        }
        if (val instanceof Timestamp ts) {
            return ts.toLocalDateTime();
        }
        if (val instanceof Date d) {
            return d.toLocalDate();
        }
        return val;
    }

    private static void moveAtomically(Path source, Path target, boolean overwrite) throws IOException {
        try {
            if (overwrite) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } else {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        } catch (AtomicMoveNotSupportedException e) {
            if (overwrite) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target);
            }
        }
    }

    private static final class CountingOutputStream extends FilterOutputStream {
        private long count;

        CountingOutputStream(OutputStream out) {
            super(out);
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            count += len;
        }

        @Override
        public void close() throws IOException {
            flush();
            // Intentionally do not close the caller's OutputStream.
        }

        long bytesWritten() {
            return count;
        }
    }
}
