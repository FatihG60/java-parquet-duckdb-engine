package com.engine.parquetduckdb;

import com.engine.parquetduckdb.api.ApiSecurityConfig;
import com.engine.parquetduckdb.api.ParquetApiServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.dhatim.fastexcel.Workbook;
import org.dhatim.fastexcel.Worksheet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies the 6 production hardening capabilities:
 * GROUP BY ... HAVING, file uploads (.parquet/.xlsx/.csv), async snapshot jobs,
 * TTL disk eviction, and API Key / strict CORS / owner isolation.
 */
class ParquetApiProductionHardeningTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void groupByWithHavingFiltersBucketsAndCountsAccurately() throws Exception {
        try (ParquetApiServer server = new ParquetApiServer(0, 5_000, ApiSecurityConfig.devDefaults())) {
            server.start();
            String base = server.baseUrl();

            String unfilteredGroupBody = """
                {
                  "groupBy": ["region"],
                  "metrics": [
                    { "column": "id", "agg": "COUNT", "alias": "order_count" },
                    { "column": "amount", "agg": "SUM", "alias": "total_amount" }
                  ],
                  "sort": [{ "column": "total_amount", "dir": "DESC" }],
                  "limit": 50
                }
                """;
            HttpResponse<String> baselineRes = postJson(base + "/api/snapshots/orders-250k/group", unfilteredGroupBody);
            assertEquals(200, baselineRes.statusCode());
            JsonNode baseline = JSON.readTree(baselineRes.body());
            int totalAllGroups = baseline.get("totalGroups").asInt();
            assertTrue(totalAllGroups >= 3, "Expected at least 3 region buckets in baseline");

            long medianTotal = baseline.get("buckets").get(baseline.get("buckets").size() / 2)
                .get("total_amount").asLong();

            String havingBody = """
                {
                  "groupBy": ["region"],
                  "metrics": [
                    { "column": "id", "agg": "COUNT", "alias": "order_count" },
                    { "column": "amount", "agg": "SUM", "alias": "total_amount" }
                  ],
                  "having": {
                    "operator": "AND",
                    "children": [
                      { "column": "total_amount", "op": "GTE", "values": [%d] }
                    ]
                  },
                  "sort": [{ "column": "total_amount", "dir": "DESC" }],
                  "limit": 50
                }
                """.formatted(medianTotal);
            HttpResponse<String> havingRes = postJson(base + "/api/snapshots/orders-250k/group", havingBody);
            assertEquals(200, havingRes.statusCode(), havingRes.body());
            JsonNode havingJson = JSON.readTree(havingRes.body());
            int filteredGroups = havingJson.get("totalGroups").asInt();
            assertTrue(filteredGroups > 0 && filteredGroups < totalAllGroups,
                "HAVING should filter out groups below threshold (" + filteredGroups + " vs " + totalAllGroups + ")");
            for (JsonNode bucket : havingJson.get("buckets")) {
                assertTrue(bucket.get("total_amount").asDouble() >= medianTotal);
            }

            String badHaving = """
                {
                  "groupBy": ["region"],
                  "metrics": [
                    { "column": "id", "agg": "COUNT", "alias": "order_count" }
                  ],
                  "having": {
                    "operator": "AND",
                    "children": [
                      { "column": "non_existent_alias", "op": "GT", "values": [10] }
                    ]
                  }
                }
                """;
            HttpResponse<String> badRes = postJson(base + "/api/snapshots/orders-250k/group", badHaving);
            assertEquals(400, badRes.statusCode(), "Unknown HAVING alias must return 400");
        }
    }

    @Test
    void uploadParquetXlsxAndCsvFilesIntoSnapshots(@TempDir Path tempDir) throws Exception {
        try (ParquetApiServer server = new ParquetApiServer(0, 1_000, ApiSecurityConfig.devDefaults())) {
            server.start();
            String base = server.baseUrl();

            // 1. Download existing parquet bytes and re-upload as .parquet snapshot
            HttpResponse<byte[]> parquetBytesRes = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots/orders-250k/export"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"format\":\"PARQUET_ZSTD\"}"))
                    .build(),
                HttpResponse.BodyHandlers.ofByteArray()
            );
            assertEquals(200, parquetBytesRes.statusCode());
            HttpResponse<String> parquetUpload = uploadFile(base, "aktarim-veri.parquet", "Parquet Upload", null, parquetBytesRes.body());
            assertEquals(201, parquetUpload.statusCode(), parquetUpload.body());
            JsonNode pqSnap = JSON.readTree(parquetUpload.body());
            assertEquals(1_000, pqSnap.get("rowCount").asLong());

            // 2. Build an in-memory Turkish .xlsx file via fastexcel and upload
            byte[] xlsxBytes;
            try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                 Workbook wb = new Workbook(baos, "Test", "1.0")) {
                Worksheet ws = wb.newWorksheet("Siparişler");
                ws.value(0, 0, "id");
                ws.value(0, 1, "customer_name");
                ws.value(0, 2, "amount");
                ws.value(1, 0, 1);
                ws.value(1, 1, "Çağrı Şahin");
                ws.value(1, 2, 1250.5);
                ws.value(2, 0, 2);
                ws.value(2, 1, "İpek Yılmaz");
                ws.value(2, 2, 840.25);
                wb.finish();
                xlsxBytes = baos.toByteArray();
            }
            HttpResponse<String> xlsxUpload = uploadFile(base, "Siparişler.xlsx", "Türkçe Excel", "Siparişler", xlsxBytes);
            assertEquals(201, xlsxUpload.statusCode(), xlsxUpload.body());
            JsonNode xlsxSnap = JSON.readTree(xlsxUpload.body());
            assertEquals(2, xlsxSnap.get("rowCount").asLong());
            String xlsxSnapId = xlsxSnap.get("id").asText();

            HttpResponse<String> xlsxQuery = postJson(base + "/api/snapshots/" + xlsxSnapId + "/query",
                "{\"pagination\":{\"mode\":\"OFFSET\",\"limit\":10,\"offset\":0}}");
            assertEquals(200, xlsxQuery.statusCode());
            JsonNode xlsxRows = JSON.readTree(xlsxQuery.body()).get("rows");
            assertEquals(2, xlsxRows.size());
            assertEquals("Çağrı Şahin", xlsxRows.get(0).get("customer_name").asText());

            // 3. Upload a UTF-8 CSV file
            byte[] csvBytes = "id,city,total\n10,İstanbul,420.0\n20,İzmir,990.5\n30,Ankara,150.0\n"
                .getBytes(StandardCharsets.UTF_8);
            HttpResponse<String> csvUpload = uploadFile(base, "sehirler.csv", "Şehir CSV", null, csvBytes);
            assertEquals(201, csvUpload.statusCode(), csvUpload.body());
            JsonNode csvSnap = JSON.readTree(csvUpload.body());
            assertEquals(3, csvSnap.get("rowCount").asLong());
        }
    }

    @Test
    void asyncSnapshotJobLifecycle() throws Exception {
        try (ParquetApiServer server = new ParquetApiServer(0, 1_000, ApiSecurityConfig.devDefaults())) {
            server.start();
            String base = server.baseUrl();

            String jobReq = """
                {
                  "name": "Async Batch 5K",
                  "rowCount": 5000,
                  "sortBy": ["created_at"],
                  "rowGroupSize": 2500,
                  "compression": "ZSTD"
                }
                """;
            HttpResponse<String> createRes = postJson(base + "/api/snapshots/jobs", jobReq);
            assertEquals(202, createRes.statusCode(), createRes.body());
            JsonNode initial = JSON.readTree(createRes.body());
            String jobId = initial.get("jobId").asText();

            JsonNode finalJob = null;
            for (int i = 0; i < 60; i++) {
                HttpResponse<String> poll = http.send(
                    HttpRequest.newBuilder(URI.create(base + "/api/snapshots/jobs/" + jobId)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                assertEquals(200, poll.statusCode());
                finalJob = JSON.readTree(poll.body());
                String status = finalJob.get("status").asText();
                if ("READY".equals(status) || "FAILED".equals(status)) {
                    break;
                }
                Thread.sleep(50);
            }
            assertNotNull(finalJob);
            assertEquals("READY", finalJob.get("status").asText(), finalJob.toPrettyString());
            String snapId = finalJob.get("snapshotId").asText();
            assertEquals(5_000, finalJob.get("snapshot").get("rowCount").asLong());

            HttpResponse<String> queryRes = postJson(base + "/api/snapshots/" + snapId + "/query",
                "{\"pagination\":{\"mode\":\"KEYSET\",\"limit\":5},\"includeFilteredCount\":true}");
            assertEquals(200, queryRes.statusCode());
            assertEquals(5_000, JSON.readTree(queryRes.body()).get("totalUnfilteredRows").asLong());
        }
    }

    @Test
    void ttlEvictionCleansExpiredSnapshotsAndExportJobs() throws Exception {
        ApiSecurityConfig shortTtlConfig = new ApiSecurityConfig(
            List.of("http://localhost:5173"),
            "",
            false,
            Duration.ofSeconds(1),
            Duration.ofSeconds(1),
            Duration.ofSeconds(60)
        );
        try (ParquetApiServer server = new ParquetApiServer(0, 1_000, shortTtlConfig)) {
            server.start();
            String base = server.baseUrl();

            // Create temporary snapshot and export job
            HttpResponse<String> createSnap = postJson(base + "/api/snapshots",
                "{\"name\":\"Ephemeral 2K\",\"rowCount\":2000}");
            assertEquals(201, createSnap.statusCode());
            JsonNode snapJson = JSON.readTree(createSnap.body());
            String tempSnapId = snapJson.get("id").asText();
            assertFalse(snapJson.get("expiresAt").isNull());

            Path snapParquetPath = server.snapshotRegistry().getRequiredSnapshot(tempSnapId).parquetPath();
            assertTrue(Files.exists(snapParquetPath));

            HttpResponse<String> exportJobRes = postJson(base + "/api/snapshots/" + tempSnapId + "/export/jobs",
                "{\"format\":\"CSV\"}");
            assertEquals(202, exportJobRes.statusCode());
            String exportJobId = JSON.readTree(exportJobRes.body()).get("jobId").asText();

            // Wait for export job completion
            for (int i = 0; i < 40; i++) {
                HttpResponse<String> poll = http.send(
                    HttpRequest.newBuilder(URI.create(base + "/api/exports/" + exportJobId)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                if ("READY".equals(JSON.readTree(poll.body()).get("status").asText())) {
                    break;
                }
                Thread.sleep(50);
            }

            // Simulate TTL expiry
            Instant future = Instant.now().plusSeconds(5);
            int evictedSnaps = server.snapshotRegistry().evictExpired(future);
            int evictedJobs = server.exportJobManager().evictExpired(future);
            assertEquals(1, evictedSnaps);
            assertEquals(1, evictedJobs);
            assertFalse(Files.exists(snapParquetPath), "Expired snapshot file must be deleted from disk");

            // Expired snapshot returns 404, seed snapshot stays immortal
            HttpResponse<String> missingMeta = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots/" + tempSnapId + "/metadata")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(404, missingMeta.statusCode());

            HttpResponse<String> seedMeta = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots/orders-250k/metadata")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, seedMeta.statusCode());
        }
    }

    @Test
    void apiKeyAuthStrictCorsAndOwnerIsolation() throws Exception {
        ApiSecurityConfig hardened = new ApiSecurityConfig(
            List.of("http://localhost:5173"),
            "super-secret-key",
            true,
            Duration.ofHours(1),
            Duration.ofHours(1),
            Duration.ofMinutes(5)
        );
        try (ParquetApiServer server = new ParquetApiServer(0, 500, hardened)) {
            server.start();
            String base = server.baseUrl();

            // 1. /api/health stays unauthenticated
            HttpResponse<String> health = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, health.statusCode());

            // 2. Unauthenticated request to protected route fails with 401
            HttpResponse<String> unauth = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(401, unauth.statusCode());

            // 3. Strict CORS matches allowed Origin, omits disallowed Origin
            HttpResponse<String> allowedCors = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots"))
                    .header("X-API-Key", "super-secret-key")
                    .header("Origin", "http://localhost:5173")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, allowedCors.statusCode());
            assertEquals("http://localhost:5173",
                allowedCors.headers().firstValue("Access-Control-Allow-Origin").orElse(""));

            HttpResponse<String> disallowedCors = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots"))
                    .header("Authorization", "Bearer super-secret-key")
                    .header("Origin", "https://evil.example.com")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, disallowedCors.statusCode());
            assertTrue(disallowedCors.headers().firstValue("Access-Control-Allow-Origin").isEmpty());

            // 4. Owner isolation: User A creates a snapshot; User B cannot list or query it (403)
            HttpResponse<String> userACreate = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots"))
                    .header("X-API-Key", "super-secret-key")
                    .header("X-User-Id", "alice")
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"name\":\"Alice Private\",\"rowCount\":500}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(201, userACreate.statusCode(), userACreate.body());
            String aliceSnapId = JSON.readTree(userACreate.body()).get("id").asText();

            HttpResponse<String> userBList = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots"))
                    .header("X-API-Key", "super-secret-key")
                    .header("X-User-Id", "bob")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, userBList.statusCode());
            for (JsonNode snap : JSON.readTree(userBList.body()).get("snapshots")) {
                assertNotEquals(aliceSnapId, snap.get("id").asText(),
                    "User B must not see User A's private snapshot");
            }

            HttpResponse<String> userBQuery = http.send(
                HttpRequest.newBuilder(URI.create(base + "/api/snapshots/" + aliceSnapId + "/query"))
                    .header("X-API-Key", "super-secret-key")
                    .header("X-User-Id", "bob")
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"pagination\":{\"mode\":\"KEYSET\",\"limit\":5}}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(403, userBQuery.statusCode(), "User B querying User A's snapshot must get 403");
        }
    }

    private HttpResponse<String> postJson(String url, String jsonBody) throws Exception {
        return http.send(
            HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
    }

    private HttpResponse<String> uploadFile(
        String baseUrl,
        String fileName,
        String snapshotName,
        String sheetName,
        byte[] payload
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(baseUrl + "/api/snapshots/upload"))
            .header("Content-Type", "application/octet-stream")
            .header("X-File-Name", URLEncoder.encode(fileName, StandardCharsets.UTF_8));
        if (snapshotName != null) {
            builder.header("X-Snapshot-Name", URLEncoder.encode(snapshotName, StandardCharsets.UTF_8));
        }
        if (sheetName != null) {
            builder.header("X-Sheet-Name", URLEncoder.encode(sheetName, StandardCharsets.UTF_8));
        }
        return http.send(builder.POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build(),
            HttpResponse.BodyHandlers.ofString());
    }
}
