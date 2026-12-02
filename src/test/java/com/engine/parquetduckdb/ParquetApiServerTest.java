package com.engine.parquetduckdb;

import com.engine.parquetduckdb.api.ApiDtos;
import com.engine.parquetduckdb.api.ParquetApiServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.dhatim.fastexcel.reader.ReadableWorkbook;
import org.dhatim.fastexcel.reader.Row;
import org.dhatim.fastexcel.reader.Sheet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetApiServerTest {

    @TempDir
    Path tempDir;

    private ParquetApiServer server;
    private HttpClient http;
    private ObjectMapper mapper;
    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        server = new ParquetApiServer(0, 500, tempDir);
        server.start();
        baseUrl = server.baseUrl();
        http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        mapper = ApiDtos.createObjectMapper();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void healthAndCorsPreflightAndExposedHeaders() throws Exception {
        HttpResponse<String> health = get("/api/health");
        assertEquals(200, health.statusCode());
        assertCorsHeaders(health);

        JsonNode json = mapper.readTree(health.body());
        assertEquals("OK", json.get("status").asText());
        assertFalse(json.get("duckDbVersion").asText().isBlank());
        assertFalse(json.get("javaVersion").asText().isBlank());
        assertTrue(json.get("availableProcessors").asInt() >= 1);
        assertEquals(1, json.get("snapshotCount").asInt());

        HttpRequest preflightReq = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/api/snapshots"))
                .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> preflight = http.send(preflightReq, HttpResponse.BodyHandlers.ofString());
        assertEquals(204, preflight.statusCode());
        assertCorsHeaders(preflight);
    }

    @Test
    void snapshotLifecycleListCreateMetadataAndDelete() throws Exception {
        HttpResponse<String> listResp = get("/api/snapshots");
        assertEquals(200, listResp.statusCode());
        JsonNode listJson = mapper.readTree(listResp.body());
        assertEquals(1, listJson.get("snapshots").size());

        JsonNode seeded = listJson.get("snapshots").get(0);
        assertEquals("orders-250k", seeded.get("id").asText());
        assertEquals("orders-250k", seeded.get("name").asText());
        assertEquals(500L, seeded.get("rowCount").asLong());
        assertEquals("ZSTD", seeded.get("compression").asText());
        assertTrue(seeded.get("fileSizeBytes").asLong() > 0);
        assertTrue(seeded.get("numRowGroups").asLong() >= 1);
        assertTrue(seeded.get("compressionRatio").asDouble() > 0.0);
        assertEquals(List.of("created_at", "tenant_id"),
                mapper.convertValue(seeded.get("sortByColumns"), List.class));
        assertEquals(13, seeded.get("columns").size());

        // Create a new SNAPPY snapshot (6000 rows with rowGroupSize=2048 produces multiple row groups in DuckDB)
        String createBody = """
                {
                  "name": "Orders Custom 6000",
                  "rowCount": 6000,
                  "sortBy": ["status", "id"],
                  "rowGroupSize": 2048,
                  "compression": "SNAPPY"
                }
                """;
        HttpResponse<String> createResp = postJson("/api/snapshots", createBody);
        assertEquals(201, createResp.statusCode());
        JsonNode created = mapper.readTree(createResp.body());
        String createdId = created.get("id").asText();
        assertEquals("Orders Custom 6000", created.get("name").asText());
        assertEquals(6000L, created.get("rowCount").asLong());
        assertEquals("SNAPPY", created.get("compression").asText());
        long numRowGroups = created.get("numRowGroups").asLong();
        assertTrue(numRowGroups >= 2, "Expected >= 2 row groups, got " + numRowGroups);
        assertTrue(created.get("writeElapsedMs").asLong() >= 0);
        assertTrue(created.get("rowsPerSecond").asDouble() > 0.0);

        // Metadata endpoint
        HttpResponse<String> metaResp = get("/api/snapshots/" + createdId + "/metadata");
        assertEquals(200, metaResp.statusCode());
        JsonNode metaJson = mapper.readTree(metaResp.body());
        assertEquals(6000L, metaJson.get("overview").get("numRows").asLong());
        assertEquals(numRowGroups, metaJson.get("overview").get("numRowGroups").asLong());
        assertEquals(13, metaJson.get("schema").size());
        assertEquals(numRowGroups * 13, metaJson.get("rowGroups").size());

        // Delete created snapshot -> 204, then 404
        HttpResponse<String> deleteResp = delete("/api/snapshots/" + createdId);
        assertEquals(204, deleteResp.statusCode());

        HttpResponse<String> afterDeleteMeta = get("/api/snapshots/" + createdId + "/metadata");
        assertEquals(404, afterDeleteMeta.statusCode());
        assertEquals("NOT_FOUND", mapper.readTree(afterDeleteMeta.body()).get("error").asText());

        HttpResponse<String> missingDelete = delete("/api/snapshots/nonexistent-snap");
        assertEquals(404, missingDelete.statusCode());
    }

    @Test
    void zeroSeedRowsServerStartsEmptyAndSupportsLz4Creation() throws Exception {
        try (ParquetApiServer emptyServer = new ParquetApiServer(0, 0)) {
            emptyServer.start();
            HttpResponse<String> listResp = http.send(
                    HttpRequest.newBuilder().uri(URI.create(emptyServer.baseUrl() + "/api/snapshots")).GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertEquals(200, listResp.statusCode());
            assertEquals(0, mapper.readTree(listResp.body()).get("snapshots").size());

            HttpResponse<String> createResp = http.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create(emptyServer.baseUrl() + "/api/snapshots"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(
                                    "{\"name\":\"lz4-batch\",\"rowCount\":250,\"compression\":\"LZ4\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertEquals(201, createResp.statusCode());
            assertEquals("LZ4", mapper.readTree(createResp.body()).get("compression").asText());
        }
    }

    @Test
    void queryWithSearchFilterSortKeysetOffsetAndExplain() throws Exception {
        String firstKeysetBody = """
                {
                  "columns": ["id", "tenant_id", "status", "customer_name", "amount", "discount_rate", "created_at"],
                  "search": { "term": "tenant-alpha", "columns": ["tenant_id", "customer_name"] },
                  "filter": {
                    "operator": "AND",
                    "children": [
                      { "column": "status", "op": "IN", "values": ["PAID", "DELIVERED", "SHIPPED"] },
                      { "column": "amount", "op": "GTE", "values": [100] }
                    ]
                  },
                  "sort": [
                    { "column": "discount_rate", "dir": "ASC", "nulls": "NULLS_LAST" },
                    { "column": "amount", "dir": "DESC", "nulls": "NULLS_LAST" }
                  ],
                  "pagination": { "mode": "KEYSET", "limit": 10, "tieBreakerColumn": "id" },
                  "includeFilteredCount": true,
                  "includeExplain": true
                }
                """;
        HttpResponse<String> page1Resp = postJson("/api/snapshots/orders-250k/query", firstKeysetBody);
        assertEquals(200, page1Resp.statusCode());
        JsonNode page1 = mapper.readTree(page1Resp.body());
        assertEquals("KEYSET", page1.get("mode").asText());
        assertEquals(500L, page1.get("totalUnfilteredRows").asLong());
        long filteredTotal = page1.get("totalFilteredRows").asLong();
        assertTrue(filteredTotal > 10 && filteredTotal < 500);
        assertEquals(10, page1.get("rows").size());
        assertTrue(page1.get("hasMore").asBoolean());
        assertNotNull(page1.get("nextCursor"));
        assertTrue(page1.get("nextCursor").isArray());
        assertFalse(page1.get("explainPlan").asText().isBlank());
        assertTrue(page1.get("explainPlan").asText().contains("READ_PARQUET"));

        // Follow keyset cursor to page 2 and verify exact equivalence with OFFSET 10
        String cursorJson = mapper.writeValueAsString(page1.get("nextCursor"));
        String page2KeysetBody = """
                {
                  "columns": ["id", "tenant_id", "status", "customer_name", "amount", "discount_rate", "created_at"],
                  "search": { "term": "tenant-alpha", "columns": ["tenant_id", "customer_name"] },
                  "filter": {
                    "operator": "AND",
                    "children": [
                      { "column": "status", "op": "IN", "values": ["PAID", "DELIVERED", "SHIPPED"] },
                      { "column": "amount", "op": "GTE", "values": [100] }
                    ]
                  },
                  "sort": [
                    { "column": "discount_rate", "dir": "ASC", "nulls": "NULLS_LAST" },
                    { "column": "amount", "dir": "DESC", "nulls": "NULLS_LAST" }
                  ],
                  "pagination": { "mode": "KEYSET", "limit": 10, "cursor": %s, "tieBreakerColumn": "id" },
                  "includeFilteredCount": false,
                  "includeExplain": false
                }
                """.formatted(cursorJson);
        HttpResponse<String> page2Resp = postJson("/api/snapshots/orders-250k/query", page2KeysetBody);
        assertEquals(200, page2Resp.statusCode());
        JsonNode page2 = mapper.readTree(page2Resp.body());
        assertTrue(page2.get("totalFilteredRows").isNull());
        assertTrue(page2.get("explainPlan").isNull());

        String offsetPage2Body = """
                {
                  "columns": ["id", "tenant_id", "status", "customer_name", "amount", "discount_rate", "created_at"],
                  "search": { "term": "tenant-alpha", "columns": ["tenant_id", "customer_name"] },
                  "filter": {
                    "operator": "AND",
                    "children": [
                      { "column": "status", "op": "IN", "values": ["PAID", "DELIVERED", "SHIPPED"] },
                      { "column": "amount", "op": "GTE", "values": [100] }
                    ]
                  },
                  "sort": [
                    { "column": "discount_rate", "dir": "ASC", "nulls": "NULLS_LAST" },
                    { "column": "amount", "dir": "DESC", "nulls": "NULLS_LAST" }
                  ],
                  "pagination": { "mode": "OFFSET", "limit": 10, "offset": 10, "tieBreakerColumn": "id" }
                }
                """;
        HttpResponse<String> offsetResp = postJson("/api/snapshots/orders-250k/query", offsetPage2Body);
        assertEquals(200, offsetResp.statusCode());
        JsonNode offsetPage2 = mapper.readTree(offsetResp.body());
        assertEquals("OFFSET", offsetPage2.get("mode").asText());
        assertEquals(page2.get("rows"), offsetPage2.get("rows"));

        // Verify global search across omitted columns (string columns) & CAST(numeric AS VARCHAR) ILIKE
        String numericSearchBody = """
                {
                  "columns": ["id", "tenant_id"],
                  "search": { "term": "123", "columns": ["id"] },
                  "pagination": { "mode": "OFFSET", "limit": 50, "offset": 0 }
                }
                """;
        HttpResponse<String> numericSearchResp = postJson("/api/snapshots/orders-250k/query", numericSearchBody);
        assertEquals(200, numericSearchResp.statusCode());
        JsonNode numRows = mapper.readTree(numericSearchResp.body()).get("rows");
        assertTrue(numRows.size() >= 1);
        for (JsonNode row : numRows) {
            assertTrue(row.get("id").asText().contains("123"));
        }

        // Turkish UTF-8 global search without explicit columns
        String turkishSearchBody = """
                {
                  "search": { "term": "çağrı" },
                  "pagination": { "mode": "OFFSET", "limit": 50, "offset": 0 }
                }
                """;
        HttpResponse<String> turkishResp = postJson("/api/snapshots/orders-250k/query", turkishSearchBody);
        assertEquals(200, turkishResp.statusCode());
        assertTrue(mapper.readTree(turkishResp.body()).get("rows").size() > 0);
    }

    @Test
    void groupByAndFacetsWorkAccurately() throws Exception {
        String groupBody = """
                {
                  "search": { "term": "tr-istanbul", "columns": ["region"] },
                  "filter": { "column": "amount", "op": "GT", "values": [50] },
                  "groupBy": ["tenant_id", "status"],
                  "metrics": [
                    { "column": "*", "agg": "COUNT", "alias": "order_count" },
                    { "column": "amount", "agg": "SUM", "alias": "total_amount" },
                    { "column": "amount", "agg": "AVG" },
                    { "column": "customer_name", "agg": "COUNT_DISTINCT", "alias": "unique_customers" },
                    { "column": "amount", "agg": "MIN" },
                    { "column": "amount", "agg": "MAX" }
                  ],
                  "sort": [
                    { "column": "total_amount", "dir": "DESC" }
                  ],
                  "limit": 20
                }
                """;
        HttpResponse<String> groupResp = postJson("/api/snapshots/orders-250k/group", groupBody);
        assertEquals(200, groupResp.statusCode());
        JsonNode groupJson = mapper.readTree(groupResp.body());
        assertEquals(List.of("tenant_id", "status"), mapper.convertValue(groupJson.get("groupBy"), List.class));
        assertEquals(6, groupJson.get("metrics").size());
        JsonNode buckets = groupJson.get("buckets");
        assertTrue(buckets.size() > 0);
        assertTrue(groupJson.get("totalGroups").asLong() >= buckets.size());

        double prevTotal = Double.MAX_VALUE;
        for (JsonNode bucket : buckets) {
            assertTrue(bucket.has("tenant_id"));
            assertTrue(bucket.has("status"));
            assertTrue(bucket.get("order_count").asLong() > 0);
            double total = bucket.get("total_amount").asDouble();
            assertTrue(total <= prevTotal + 1e-6);
            prevTotal = total;
            assertTrue(bucket.has("avg_amount"));
            assertTrue(bucket.has("unique_customers"));
            assertTrue(bucket.has("min_amount"));
            assertTrue(bucket.has("max_amount"));
        }

        // Facets endpoint with search + filter
        String facetBody = """
                {
                  "column": "status",
                  "search": { "term": "tenant-alpha", "columns": ["tenant_id"] },
                  "filter": { "column": "priority", "op": "EQ", "values": [false] },
                  "limit": 10
                }
                """;
        HttpResponse<String> facetResp = postJson("/api/snapshots/orders-250k/facets", facetBody);
        assertEquals(200, facetResp.statusCode());
        JsonNode facetJson = mapper.readTree(facetResp.body());
        assertEquals("status", facetJson.get("column").asText());
        assertTrue(facetJson.get("facets").size() > 0);
        long prevCount = Long.MAX_VALUE;
        for (JsonNode f : facetJson.get("facets")) {
            long c = f.get("count").asLong();
            assertTrue(c <= prevCount);
            prevCount = c;
        }
    }

    @Test
    void directExportsAcrossFormatsIncludingFastexcelReaderVerification() throws Exception {
        // 1. Direct XLSX (fastexcel) parsed via fastexcel-reader
        String xlsxReq = """
                {
                  "columns": ["id", "tenant_id", "status", "customer_name", "amount"],
                  "filter": { "column": "status", "op": "EQ", "values": ["PAID"] },
                  "sort": [{ "column": "id", "dir": "ASC" }],
                  "format": "XLSX",
                  "sheetName": "Siparisler",
                  "autoSplitSheets": true,
                  "filename": "paid-orders"
                }
                """;
        HttpResponse<byte[]> xlsxResp = postBytes("/api/snapshots/orders-250k/export", xlsxReq);
        assertEquals(200, xlsxResp.statusCode());
        assertCorsHeaders(xlsxResp);
        String disposition = xlsxResp.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(disposition.contains("attachment"));
        assertTrue(disposition.contains("paid-orders.xlsx"));
        long expectedRows = Long.parseLong(xlsxResp.headers().firstValue("X-Export-Rows").orElse("-1"));
        assertTrue(expectedRows > 0 && expectedRows < 500);
        assertTrue(Long.parseLong(xlsxResp.headers().firstValue("X-Export-Ms").orElse("-1")) >= 0);

        byte[] xlsxBytes = xlsxResp.body();
        assertEquals('P', xlsxBytes[0]);
        assertEquals('K', xlsxBytes[1]);
        try (ReadableWorkbook wb = new ReadableWorkbook(new ByteArrayInputStream(xlsxBytes))) {
            Sheet sheet = wb.getFirstSheet();
            assertEquals("Siparisler", sheet.getName());
            List<Row> rows = sheet.read();
            assertEquals(expectedRows + 1, rows.size()); // header + data
            assertEquals("id", rows.get(0).getCellText(0));
            assertEquals("tenant_id", rows.get(0).getCellText(1));
            assertEquals("PAID", rows.get(1).getCellText(2));
        }

        // 2. CSV_TURKISH_EXCEL (UTF-8 BOM + ';')
        String trCsvReq = """
                {
                  "columns": ["id", "customer_name", "amount"],
                  "filter": { "column": "status", "op": "EQ", "values": ["PAID"] },
                  "format": "CSV_TURKISH_EXCEL"
                }
                """;
        HttpResponse<byte[]> trCsvResp = postBytes("/api/snapshots/orders-250k/export", trCsvReq);
        assertEquals(200, trCsvResp.statusCode());
        byte[] csvBytes = trCsvResp.body();
        assertEquals((byte) 0xEF, csvBytes[0]);
        assertEquals((byte) 0xBB, csvBytes[1]);
        assertEquals((byte) 0xBF, csvBytes[2]);
        String csvText = new String(csvBytes, 3, csvBytes.length - 3, StandardCharsets.UTF_8);
        assertTrue(csvText.startsWith("id;customer_name;amount\r\n"));

        // 3. CSV_GZIP
        HttpResponse<byte[]> gzipResp = postBytes("/api/snapshots/orders-250k/export",
                """
                {"columns": ["id", "status"], "format": "CSV_GZIP"}
                """);
        assertEquals(200, gzipResp.statusCode());
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gzipResp.body()))) {
            String decompressed = new String(gis.readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(decompressed.startsWith("id,status\n") || decompressed.startsWith("id,status\r\n"));
        }

        // 4. NDJSON
        HttpResponse<String> ndjsonResp = postJson("/api/snapshots/orders-250k/export",
                """
                {"columns": ["id", "tenant_id"], "filter": {"column": "id", "op": "LTE", "values": [5]}, "format": "NDJSON"}
                """);
        assertEquals(200, ndjsonResp.statusCode());
        String[] lines = ndjsonResp.body().trim().split("\\R");
        assertEquals(5, lines.length);

        // 5. PARQUET_ZSTD
        HttpResponse<byte[]> parquetResp = postBytes("/api/snapshots/orders-250k/export",
                """
                {"columns": ["id", "amount"], "filter": {"column": "id", "op": "LTE", "values": [10]}, "format": "PARQUET_ZSTD"}
                """);
        assertEquals(200, parquetResp.statusCode());
        byte[] pqBytes = parquetResp.body();
        assertEquals("PAR1", new String(pqBytes, 0, 4, StandardCharsets.US_ASCII));
        assertEquals("PAR1", new String(pqBytes, pqBytes.length - 4, 4, StandardCharsets.US_ASCII));

        // 6. XLSX_DUCKDB
        HttpResponse<byte[]> duckXlsxResp = postBytes("/api/snapshots/orders-250k/export",
                """
                {"columns": ["id", "tenant_id"], "filter": {"column": "id", "op": "LTE", "values": [15]}, "format": "XLSX_DUCKDB", "sheetName": "Native"}
                """);
        assertEquals(200, duckXlsxResp.statusCode());
        try (ReadableWorkbook wb = new ReadableWorkbook(new ByteArrayInputStream(duckXlsxResp.body()))) {
            List<Row> rows = wb.getFirstSheet().read();
            assertEquals(16, rows.size());
        }
    }

    @Test
    void asyncExportJobLifecycleAndDownload() throws Exception {
        String jobReq = """
                {
                  "columns": ["id", "tenant_id", "customer_name", "amount"],
                  "search": { "term": "tenant-beta", "columns": ["tenant_id"] },
                  "format": "XLSX",
                  "sheetName": "AsyncExport",
                  "filename": "beta-report"
                }
                """;
        HttpResponse<String> submitResp = postJson("/api/snapshots/orders-250k/export/jobs", jobReq);
        assertEquals(202, submitResp.statusCode());
        JsonNode submitted = mapper.readTree(submitResp.body());
        String jobId = submitted.get("jobId").asText();
        String downloadUrl = submitted.get("downloadUrl").asText();
        assertEquals("orders-250k", submitted.get("snapshotId").asText());
        assertEquals("XLSX", submitted.get("format").asText());
        assertEquals("beta-report.xlsx", submitted.get("filename").asText());
        assertTrue(Set.of("PENDING", "RUNNING", "READY").contains(submitted.get("status").asText()));

        // Poll until READY
        JsonNode current = submitted;
        for (int i = 0; i < 100 && !"READY".equals(current.get("status").asText()); i++) {
            assertFalse("FAILED".equals(current.get("status").asText()),
                    "Job unexpectedly failed: " + current.get("error").asText());
            Thread.sleep(25);
            HttpResponse<String> poll = get("/api/exports/" + jobId);
            assertEquals(200, poll.statusCode());
            current = mapper.readTree(poll.body());
        }
        assertEquals("READY", current.get("status").asText());
        long expectedRows = current.get("rowCount").asLong();
        assertTrue(expectedRows > 0);
        assertTrue(current.get("bytesWritten").asLong() > 0);

        // List all export jobs
        HttpResponse<String> listJobs = get("/api/exports");
        assertEquals(200, listJobs.statusCode());
        JsonNode jobsArr = mapper.readTree(listJobs.body()).get("jobs");
        assertTrue(jobsArr.size() >= 1);
        assertEquals(jobId, jobsArr.get(0).get("jobId").asText());

        // Download completed file
        HttpResponse<byte[]> dlResp = getBytes(downloadUrl);
        assertEquals(200, dlResp.statusCode());
        String dlDisp = dlResp.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(dlDisp.contains("attachment"));
        assertTrue(dlDisp.contains("beta-report.xlsx"));
        try (ReadableWorkbook wb = new ReadableWorkbook(new ByteArrayInputStream(dlResp.body()))) {
            List<Row> rows = wb.getFirstSheet().read();
            assertEquals(expectedRows + 1, rows.size());
        }

        // Unknown job -> 404
        assertEquals(404, get("/api/exports/does-not-exist").statusCode());
    }

    @Test
    void rejectsSqliInvalidColumnsOpsAndUnknownResourcesWith400And404() throws Exception {
        // SQLi in query columns
        assertBadRequest(postJson("/api/snapshots/orders-250k/query",
                """
                {"columns": ["id; DROP TABLE orders; --"]}
                """));
        // SQLi in filter column
        assertBadRequest(postJson("/api/snapshots/orders-250k/query",
                """
                {"filter": {"column": "amount OR 1=1", "op": "EQ", "values": [1]}}
                """));
        // SQLi in search columns
        assertBadRequest(postJson("/api/snapshots/orders-250k/query",
                """
                {"search": {"term": "x", "columns": ["id\\" FROM read_parquet('x') --"]}}
                """));
        // SQLi in sort column
        assertBadRequest(postJson("/api/snapshots/orders-250k/query",
                """
                {"sort": [{"column": "unknown_col", "dir": "ASC"}]}
                """));
        // Invalid filter op
        assertBadRequest(postJson("/api/snapshots/orders-250k/query",
                """
                {"filter": {"column": "status", "op": "REGEXP_EXEC", "values": [".*"]}}
                """));
        // SQLi in groupBy / metric / alias / sort + invalid agg
        assertBadRequest(postJson("/api/snapshots/orders-250k/group",
                """
                {"groupBy": ["id; SELECT 1"], "metrics": [{"column": "*", "agg": "COUNT"}]}
                """));
        assertBadRequest(postJson("/api/snapshots/orders-250k/group",
                """
                {"groupBy": ["status"], "metrics": [{"column": "amount", "agg": "EXEC_SQL"}]}
                """));
        assertBadRequest(postJson("/api/snapshots/orders-250k/group",
                """
                {"groupBy": ["status"], "metrics": [{"column": "amount", "agg": "SUM", "alias": "bad;alias"}]}
                """));
        assertBadRequest(postJson("/api/snapshots/orders-250k/group",
                """
                {"groupBy": ["status"], "metrics": [{"column": "amount", "agg": "SUM", "alias": "s"}], "sort": [{"column": "unknown", "dir": "DESC"}]}
                """));
        // SQLi in facets
        assertBadRequest(postJson("/api/snapshots/orders-250k/facets",
                """
                {"column": "status FROM read_parquet('x')"}
                """));
        // Invalid export format & SQLi column
        assertBadRequest(postJson("/api/snapshots/orders-250k/export",
                """
                {"format": "SQL_DUMP"}
                """));
        assertBadRequest(postJson("/api/snapshots/orders-250k/export/jobs",
                """
                {"columns": ["bad_col"], "format": "CSV"}
                """));
        // Invalid snapshot creation params
        assertBadRequest(postJson("/api/snapshots",
                """
                {"rowCount": 9000000}
                """));
        assertBadRequest(postJson("/api/snapshots",
                """
                {"compression": "BROTLI"}
                """));
        // Malformed JSON
        assertBadRequest(postJson("/api/snapshots/orders-250k/query", "{bad json"));

        // Unknown snapshot -> 404
        assertEquals(404, postJson("/api/snapshots/missing/query", "{}").statusCode());
        assertEquals(404, postJson("/api/snapshots/missing/group",
                """
                {"groupBy":["status"],"metrics":[{"column":"*","agg":"COUNT"}]}
                """).statusCode());
        assertEquals(404, postJson("/api/snapshots/missing/facets",
                """
                {"column":"status"}
                """).statusCode());
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<byte[]> getBytes(String path) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<String> delete(String path) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .DELETE()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<String> postJson(String path, String json) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<byte[]> postBytes(String path, String json) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofByteArray());
    }

    private void assertBadRequest(HttpResponse<String> resp) throws Exception {
        assertEquals(400, resp.statusCode(), "Expected 400 but got " + resp.statusCode() + ": " + resp.body());
        JsonNode err = mapper.readTree(resp.body());
        assertTrue(err.has("error"));
        assertTrue(err.has("message"));
        assertFalse(err.get("message").asText().isBlank());
    }

    private static void assertCorsHeaders(HttpResponse<?> resp) {
        assertEquals("*", resp.headers().firstValue("Access-Control-Allow-Origin").orElse(null));
        String expose = resp.headers().firstValue("Access-Control-Expose-Headers").orElse("");
        assertTrue(expose.contains("Content-Disposition"));
        assertTrue(expose.contains("X-Export-Rows"));
        assertTrue(expose.contains("X-Export-Ms"));
    }
}
