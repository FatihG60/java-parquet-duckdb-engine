package com.engine.parquetduckdb;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.export.ExportFormat;
import com.engine.parquetduckdb.export.ExportOptions;
import com.engine.parquetduckdb.export.ExportResult;
import com.engine.parquetduckdb.export.StreamingParquetExporter;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamingExportTest {

    @TempDir
    Path tempDir;

    private DuckDbConnectionManager connMgr;
    private DuckDbAppenderParquetWriter writer;
    private ParquetMetadataInspector inspector;
    private ParquetPreviewReader reader;
    private StreamingParquetExporter exporter;
    private Path sourceParquet;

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
        exporter = new StreamingParquetExporter(connMgr, inspector);

        sourceParquet = tempDir.resolve("source_orders.parquet");
        writer.writeStream(SyntheticOrderGenerator.iterator(200, 99L), sourceParquet);
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connMgr != null) {
            connMgr.close();
        }
    }

    @Test
    void filteredAndSortedFileExportsForParquetCsvCsvGzipAndNdjson() throws Exception {
        FilterNode filter = FilterGroup.and(
                FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                FilterCondition.isNotNull(OrderRecord.COL_CUSTOMER_NAME)
        );
        List<SortSpec> sorts = List.of(SortSpec.desc(OrderRecord.COL_AMOUNT), SortSpec.asc(OrderRecord.COL_ID));
        List<String> cols = List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT);

        PreviewPage<OrderRecord> expectedPage = reader.previewOrderRecords(
                sourceParquet, filter, sorts, PageRequest.firstPage(1000));
        long expectedRows = expectedPage.size();
        assertTrue(expectedRows > 0);

        // 1. PARQUET_ZSTD
        Path parquetOut = tempDir.resolve("export.parquet");
        ExportResult pqRes = exporter.exportToFile(sourceParquet, cols, filter, sorts, ExportOptions.parquetZstd(), parquetOut);
        assertEquals(expectedRows, pqRes.rowCount());
        assertEquals(expectedRows, inspector.fastTotalRowCount(parquetOut));
        ParquetFileOverview ov = inspector.inspect(parquetOut);
        assertTrue(ov.rowGroupStats().stream().allMatch(s -> "ZSTD".equalsIgnoreCase(s.compression())));

        // Overwrite=false guard
        ExportOptions noOverwrite = ExportOptions.builder().format(ExportFormat.PARQUET_ZSTD).overwrite(false).build();
        assertThrows(FileAlreadyExistsException.class, () ->
                exporter.exportToFile(sourceParquet, cols, filter, sorts, noOverwrite, parquetOut));

        // 2. CSV
        Path csvOut = tempDir.resolve("export.csv");
        ExportResult csvRes = exporter.exportToFile(sourceParquet, cols, filter, sorts, ExportOptions.csv(), csvOut);
        assertEquals(expectedRows, csvRes.rowCount());
        List<String> csvLines = Files.readAllLines(csvOut, StandardCharsets.UTF_8);
        assertEquals(expectedRows + 1, csvLines.size());
        assertEquals("id,tenant_id,customer_name,amount", csvLines.get(0));

        // 3. CSV_GZIP
        Path csvGzOut = tempDir.resolve("export.csv.gz");
        ExportResult gzRes = exporter.exportToFile(sourceParquet, cols, filter, sorts, ExportOptions.csvGzip(), csvGzOut);
        assertEquals(expectedRows, gzRes.rowCount());
        byte[] gzBytes = Files.readAllBytes(csvGzOut);
        String decompressedCsv;
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gzBytes))) {
            decompressedCsv = new String(gis.readAllBytes(), StandardCharsets.UTF_8);
        }
        String[] gzLines = decompressedCsv.split("\\R");
        assertEquals(expectedRows + 1, gzLines.length);

        // 4. NDJSON
        Path ndjsonOut = tempDir.resolve("export.ndjson");
        ExportResult ndRes = exporter.exportToFile(sourceParquet, cols, filter, sorts, ExportOptions.ndjson(), ndjsonOut);
        assertEquals(expectedRows, ndRes.rowCount());
        List<String> jsonLines = Files.readAllLines(ndjsonOut, StandardCharsets.UTF_8);
        assertEquals(expectedRows, jsonLines.size());
        ObjectMapper mapper = new ObjectMapper();
        BigDecimal prevAmt = null;
        for (int i = 0; i < jsonLines.size(); i++) {
            JsonNode node = mapper.readTree(jsonLines.get(i));
            assertEquals("tenant-alpha", node.get("tenant_id").asText());
            BigDecimal amt = node.get("amount").decimalValue();
            if (prevAmt != null) {
                assertTrue(amt.compareTo(prevAmt) <= 0, "Expected descending amount order in NDJSON");
            }
            prevAmt = amt;
        }

        // No leftover .tmp files
        try (Stream<Path> files = Files.list(tempDir)) {
            assertTrue(files.noneMatch(p -> p.getFileName().toString().endsWith(".tmp")));
        }
    }

    @Test
    void turkishExcelCsvIncludesUtf8BomSemicolonDelimiterAndRfc4180Escaping() throws Exception {
        Path specialParquet = tempDir.resolve("turkish_special.parquet");
        List<OrderRecord> rows = List.of(
                new OrderRecord(1L, UUID.randomUUID(), "t1", "PAID", "tr-istanbul",
                        "Çağrı Yılmaz; \"VIP\"\nİstanbul",
                        new BigDecimal("1234.5000"), null, 1, true,
                        LocalDateTime.of(2025, 2, 1, 10, 0), LocalDate.of(2025, 2, 1), null),
                new OrderRecord(2L, UUID.randomUUID(), "t1", "PAID", "tr-istanbul",
                        "Şebnem Öztürk",
                        new BigDecimal("99.9000"), 0.1d, 2, false,
                        LocalDateTime.of(2025, 2, 2, 11, 0), LocalDate.of(2025, 2, 2), null),
                new OrderRecord(3L, UUID.randomUUID(), "t1", "PAID", "tr-istanbul",
                        "İbrahim Gündoğdu",
                        new BigDecimal("500.0000"), null, 3, true,
                        LocalDateTime.of(2025, 2, 3, 12, 0), LocalDate.of(2025, 2, 3), null)
        );
        writer.writeStream(rows.stream(), specialParquet);

        Path excelCsv = tempDir.resolve("turkish_excel.csv");
        ExportResult res = exporter.exportToFile(
                specialParquet,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT, OrderRecord.COL_DISCOUNT_RATE),
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                ExportOptions.csvForTurkishExcel(),
                excelCsv
        );
        assertEquals(3L, res.rowCount());

        byte[] raw = Files.readAllBytes(excelCsv);
        assertTrue(raw.length > 3);
        assertEquals((byte) 0xEF, raw[0]);
        assertEquals((byte) 0xBB, raw[1]);
        assertEquals((byte) 0xBF, raw[2]);

        String content = new String(raw, 3, raw.length - 3, StandardCharsets.UTF_8);
        assertTrue(content.startsWith("id;customer_name;amount;discount_rate\r\n"));
        assertTrue(content.contains("\"Çağrı Yılmaz; \"\"VIP\"\"\nİstanbul\";1234.5000;\r\n"));
        assertTrue(content.contains("2;Şebnem Öztürk;99.9000;0.1\r\n"));
        assertTrue(content.contains("3;İbrahim Gündoğdu;500.0000;\r\n"));
    }

    @Test
    void outputStreamStreamingExportsDoNotCloseCallerStream() throws Exception {
        List<String> cols = List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT);
        FilterNode filter = FilterCondition.isNotNull(OrderRecord.COL_CUSTOMER_NAME);
        List<SortSpec> sorts = List.of(SortSpec.asc(OrderRecord.COL_ID));

        for (ExportOptions opts : List.of(
                ExportOptions.parquetZstd(),
                ExportOptions.csvForTurkishExcel(),
                ExportOptions.csvGzip(),
                ExportOptions.ndjson()
        )) {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            AtomicBoolean callerClosed = new AtomicBoolean(false);
            OutputStream nonClosingProbe = new FilterOutputStream(buffer) {
                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    out.write(b, off, len);
                }

                @Override
                public void close() {
                    callerClosed.set(true);
                }
            };

            ExportResult res = exporter.exportToOutputStream(
                    sourceParquet, cols, filter, sorts, opts, nonClosingProbe);
            assertNull(res.outputFile());
            assertTrue(res.rowCount() > 0);
            assertTrue(res.bytesWritten() > 0);
            assertEquals(buffer.size(), res.bytesWritten());
            assertFalse(callerClosed.get(), "exportToOutputStream must not close caller's OutputStream for " + opts.format());
        }
    }

    @Test
    void excelRowLimitGuardEnforcedAcrossFileAndStreamExports() throws Exception {
        // sourceParquet has 200 rows; setting maxRows=25 with enforceExcelRowLimit=true must fail
        ExportOptions limitedCsv = ExportOptions.builder()
                .format(ExportFormat.CSV)
                .enforceExcelRowLimit(true)
                .maxRows(25L)
                .build();

        ExportOptions limitedCsvWithBom = ExportOptions.builder()
                .format(ExportFormat.CSV)
                .includeUtf8Bom(true)
                .enforceExcelRowLimit(true)
                .maxRows(25L)
                .build();

        ExportOptions limitedNdjson = ExportOptions.builder()
                .format(ExportFormat.NDJSON)
                .enforceExcelRowLimit(true)
                .maxRows(25L)
                .build();

        List<String> cols = List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID);

        // Native COPY path
        assertThrows(IllegalStateException.class, () ->
                exporter.exportToFile(sourceParquet, cols, FilterGroup.empty(), List.of(), limitedCsv, tempDir.resolve("fail1.csv")));

        // File BOM streaming path
        assertThrows(IllegalStateException.class, () ->
                exporter.exportToFile(sourceParquet, cols, FilterGroup.empty(), List.of(), limitedCsvWithBom, tempDir.resolve("fail2.csv")));

        // OutputStream NDJSON path
        assertThrows(IllegalStateException.class, () ->
                exporter.exportToOutputStream(sourceParquet, cols, FilterGroup.empty(), List.of(), limitedNdjson, new ByteArrayOutputStream()));

        // Within limit succeeds cleanly
        ExportOptions exact200 = ExportOptions.builder()
                .format(ExportFormat.CSV)
                .includeUtf8Bom(true)
                .enforceExcelRowLimit(true)
                .maxRows(200L)
                .build();
        ExportResult ok = exporter.exportToFile(
                sourceParquet, cols, FilterGroup.empty(), List.of(), exact200, tempDir.resolve("ok_200.csv"));
        assertEquals(200L, ok.rowCount());
    }
}
