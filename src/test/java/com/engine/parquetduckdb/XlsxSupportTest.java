package com.engine.parquetduckdb;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.export.ExportFormat;
import com.engine.parquetduckdb.export.ExportOptions;
import com.engine.parquetduckdb.export.ExportResult;
import com.engine.parquetduckdb.export.StreamingParquetExporter;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.engine.parquetduckdb.write.DirectSqlParquetWriter;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ExcelParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.WriteResult;
import org.dhatim.fastexcel.reader.ReadableWorkbook;
import org.dhatim.fastexcel.reader.Row;
import org.dhatim.fastexcel.reader.Sheet;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class XlsxSupportTest {

    @TempDir
    Path tempDir;

    private DuckDbConnectionManager connMgr;
    private DuckDbAppenderParquetWriter appenderWriter;
    private DirectSqlParquetWriter directSqlWriter;
    private ExcelParquetWriter excelParquetWriter;
    private ParquetMetadataInspector inspector;
    private ParquetPreviewReader reader;
    private StreamingParquetExporter exporter;

    @BeforeEach
    void setUp() throws SQLException {
        DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
                .threads(4)
                .memoryLimit("1GB")
                .tempDirectory(tempDir.resolve("duckdb-spill"))
                .build();
        connMgr = new DuckDbConnectionManager(cfg);
        appenderWriter = new DuckDbAppenderParquetWriter(connMgr);
        directSqlWriter = new DirectSqlParquetWriter(connMgr);
        excelParquetWriter = new ExcelParquetWriter(connMgr);
        inspector = new ParquetMetadataInspector(connMgr);
        reader = new ParquetPreviewReader(connMgr, inspector);
        exporter = new StreamingParquetExporter(connMgr, inspector);
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connMgr != null) {
            connMgr.close();
        }
    }

    @Test
    void fastExcelStreamingExportPreservesTypesTurkishUtf8AndReadsBack() throws Exception {
        Path parquet = tempDir.resolve("turkish_orders.parquet");
        List<OrderRecord> records = List.of(
                new OrderRecord(1L, UUID.randomUUID(), "tenant-tr", "PAID", "tr-istanbul",
                        "Çağrı Yılmaz", new BigDecimal("1250.7500"), 0.15d, 3, true,
                        LocalDateTime.of(2025, 3, 10, 14, 30, 5), LocalDate.of(2025, 3, 10), null),
                new OrderRecord(2L, UUID.randomUUID(), "tenant-tr", "PAID", "tr-ankara",
                        "Şebnem Öztürk", new BigDecimal("89.9000"), null, 1, false,
                        LocalDateTime.of(2025, 3, 11, 9, 15, 0), LocalDate.of(2025, 3, 11), null),
                new OrderRecord(3L, UUID.randomUUID(), "tenant-tr", "CANCELLED", "tr-izmir",
                        "İbrahim Gündoğdu", new BigDecimal("500.0000"), null, 2, true,
                        LocalDateTime.of(2025, 3, 12, 18, 0, 0), LocalDate.of(2025, 3, 12), null)
        );
        appenderWriter.writeStream(records.stream(), parquet);

        Path xlsxOut = tempDir.resolve("siparisler.xlsx");
        List<String> cols = List.of(
                OrderRecord.COL_ID,
                OrderRecord.COL_CUSTOMER_NAME,
                OrderRecord.COL_AMOUNT,
                OrderRecord.COL_DISCOUNT_RATE,
                OrderRecord.COL_PRIORITY,
                OrderRecord.COL_ORDER_DATE,
                OrderRecord.COL_CREATED_AT
        );
        ExportResult res = exporter.exportToFile(
                parquet,
                cols,
                FilterCondition.eq(OrderRecord.COL_STATUS, "PAID"),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                ExportOptions.xlsx("Siparişler"),
                xlsxOut
        );

        assertEquals(2L, res.rowCount());
        assertEquals(ExportFormat.XLSX, res.format());
        assertTrue(Files.exists(xlsxOut));
        assertTrue(res.bytesWritten() > 0);

        try (ReadableWorkbook wb = new ReadableWorkbook(xlsxOut.toFile())) {
            Sheet sheet = wb.findSheet("Siparişler").orElseThrow();
            List<Row> rows = sheet.read();
            assertEquals(3, rows.size()); // 1 header + 2 PAID rows
            assertEquals("id", rows.get(0).getCellText(0));
            assertEquals("customer_name", rows.get(0).getCellText(1));

            Row r1 = rows.get(1);
            assertEquals(1L, r1.getCellAsNumber(0).orElseThrow().longValue());
            assertEquals("Çağrı Yılmaz", r1.getCellAsString(1).orElseThrow());
            assertEquals(0, new BigDecimal("1250.75").compareTo(r1.getCellAsNumber(2).orElseThrow()));
            assertEquals(0.15d, r1.getCellAsNumber(3).orElseThrow().doubleValue(), 1e-9);
            assertTrue(r1.getCellAsBoolean(4).orElseThrow());
            assertEquals(LocalDate.of(2025, 3, 10), r1.getCellAsDate(5).orElseThrow().toLocalDate());
            assertEquals(LocalDateTime.of(2025, 3, 10, 14, 30, 5), r1.getCellAsDate(6).orElseThrow());

            Row r2 = rows.get(2);
            assertEquals("Şebnem Öztürk", r2.getCellAsString(1).orElseThrow());
            assertFalse(r2.hasCell(3), "NULL discount_rate should leave Excel cell blank");
            assertFalse(r2.getCellAsBoolean(4).orElseThrow());
        }

        // Zero leftover .tmp files
        try (Stream<Path> files = Files.list(tempDir)) {
            assertTrue(files.noneMatch(p -> p.getFileName().toString().contains(".tmp")));
        }
    }

    @Test
    void fastExcelAutoSplitsIntoMultipleSheetsWhenLimitExceeded() throws Exception {
        Path parquet = tempDir.resolve("multi_sheet_src.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(120, 77L), parquet);

        Path xlsxOut = tempDir.resolve("multi_sheet.xlsx");
        ExportOptions opts = ExportOptions.builder()
                .format(ExportFormat.XLSX)
                .sheetName("Rapor")
                .includeHeader(true)
                .autoSplitSheets(true)
                .maxRowsPerSheet(51L) // 1 header + 50 data rows per sheet -> 50 + 50 + 20 = 120
                .build();

        ExportResult res = exporter.exportToFile(
                parquet,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_AMOUNT),
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                opts,
                xlsxOut
        );
        assertEquals(120L, res.rowCount());

        try (ReadableWorkbook wb = new ReadableWorkbook(xlsxOut.toFile())) {
            List<Sheet> sheets = wb.getSheets().toList();
            assertEquals(3, sheets.size());
            assertEquals("Rapor", sheets.get(0).getName());
            assertEquals("Rapor_2", sheets.get(1).getName());
            assertEquals("Rapor_3", sheets.get(2).getName());

            List<Row> s1 = sheets.get(0).read();
            List<Row> s2 = sheets.get(1).read();
            List<Row> s3 = sheets.get(2).read();
            assertEquals(51, s1.size());
            assertEquals(51, s2.size());
            assertEquals(21, s3.size());
            assertEquals("id", s2.get(0).getCellText(0));
            assertEquals("id", s3.get(0).getCellText(0));
            assertEquals(1L, s1.get(1).getCellAsNumber(0).orElseThrow().longValue());
            assertEquals(51L, s2.get(1).getCellAsNumber(0).orElseThrow().longValue());
            assertEquals(120L, s3.get(20).getCellAsNumber(0).orElseThrow().longValue());
        }
    }

    @Test
    void fastExcelStrictSingleSheetEnforcesRowLimit() throws Exception {
        Path parquet = tempDir.resolve("limit_src.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(60, 12L), parquet);

        ExportOptions strictOpts = ExportOptions.builder()
                .format(ExportFormat.XLSX)
                .sheetName("Strict")
                .includeHeader(true)
                .autoSplitSheets(false)
                .enforceExcelRowLimit(true)
                .maxRows(50L)
                .maxRowsPerSheet(51L)
                .build();

        assertThrows(IllegalStateException.class, () ->
                exporter.exportToFile(
                        parquet,
                        List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID),
                        FilterGroup.empty(),
                        List.of(SortSpec.asc(OrderRecord.COL_ID)),
                        strictOpts,
                        tempDir.resolve("should_fail.xlsx")
                ));
    }

    @Test
    void fastExcelOutputStreamDoesNotCloseCallerStream() throws Exception {
        Path parquet = tempDir.resolve("stream_src.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(25, 33L), parquet);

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
                parquet,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT),
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                ExportOptions.xlsx("StreamSheet"),
                nonClosingProbe
        );

        assertNull(res.outputFile());
        assertEquals(25L, res.rowCount());
        assertEquals(buffer.size(), res.bytesWritten());
        assertFalse(callerClosed.get(), "exportToOutputStream must not close caller's OutputStream for XLSX");

        try (ReadableWorkbook wb = new ReadableWorkbook(new ByteArrayInputStream(buffer.toByteArray()))) {
            Sheet sheet = wb.findSheet("StreamSheet").orElseThrow();
            assertEquals(26, sheet.read().size());
        }
    }

    @Test
    void offlineExcelToParquetRoundTripViaFastExcelReader() throws Exception {
        Path srcParquet = tempDir.resolve("roundtrip_src.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(150, 55L), srcParquet);

        Path xlsxPath = tempDir.resolve("offline_roundtrip.xlsx");
        exporter.exportToFile(
                srcParquet,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_CUSTOMER_NAME,
                        OrderRecord.COL_AMOUNT, OrderRecord.COL_PRIORITY, OrderRecord.COL_CREATED_AT),
                FilterGroup.empty(),
                List.of(SortSpec.asc(OrderRecord.COL_ID)),
                ExportOptions.xlsx("Exported"),
                xlsxPath
        );

        Path outParquet = tempDir.resolve("from_excel_offline.parquet");
        WriteResult wr = excelParquetWriter.writeFromXlsxOffline(
                xlsxPath,
                "Exported",
                true,
                outParquet,
                ParquetWriteOptions.builder().sortByColumns(List.of("id")).build(),
                Map.of("amount", "DOUBLE")
        );

        assertEquals(150L, wr.rowCount());
        assertEquals(150L, inspector.fastTotalRowCount(outParquet));

        PreviewPage<Map<String, Object>> page = reader.previewPage(
                outParquet,
                List.of("id", "tenant_id", "customer_name", "amount", "priority"),
                FilterCondition.gt("amount", 0.0d),
                List.of(SortSpec.asc("id")),
                PageRequest.firstPage(10)
        );
        assertEquals(10, page.size());
        assertEquals(1L, ((Number) page.rows().get(0).get("id")).longValue());
    }

    @Test
    void duckDbNativeExcelExportAndReadXlsxRoundTrip() throws Exception {
        Path srcParquet = tempDir.resolve("native_src.parquet");
        appenderWriter.writeStream(SyntheticOrderGenerator.iterator(100, 88L), srcParquet);

        Path xlsxNative = tempDir.resolve("native_export.xlsx");
        ExportResult expRes = exporter.exportToFile(
                srcParquet,
                List.of(OrderRecord.COL_ID, OrderRecord.COL_TENANT_ID, OrderRecord.COL_CUSTOMER_NAME, OrderRecord.COL_AMOUNT),
                FilterCondition.eq(OrderRecord.COL_TENANT_ID, "tenant-alpha"),
                List.of(SortSpec.desc(OrderRecord.COL_AMOUNT)),
                ExportOptions.xlsxDuckDbNative("RaporNative"),
                xlsxNative
        );

        assertEquals(ExportFormat.XLSX_DUCKDB, expRes.format());
        assertTrue(expRes.rowCount() > 0);
        assertTrue(Files.exists(xlsxNative));

        // Verify with fastexcel-reader
        try (ReadableWorkbook wb = new ReadableWorkbook(xlsxNative.toFile())) {
            Sheet sheet = wb.findSheet("RaporNative").orElseThrow();
            assertEquals(expRes.rowCount() + 1L, sheet.read().size());
        }

        // Round-trip back to Parquet using DuckDB native read_xlsx(...)
        Path fromNativeXlsx = tempDir.resolve("from_native_xlsx.parquet");
        WriteResult wr = directSqlWriter.writeFromXlsxNative(
                xlsxNative,
                "RaporNative",
                true,
                fromNativeXlsx,
                ParquetWriteOptions.builder().sortByColumns(List.of("id")).build()
        );
        assertEquals(expRes.rowCount(), wr.rowCount());
        assertEquals(expRes.rowCount(), inspector.fastTotalRowCount(fromNativeXlsx));
    }
}
