package com.engine.parquetduckdb.api;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.export.ExportFormat;
import com.engine.parquetduckdb.export.StreamingParquetExporter;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.GroupSpec;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SearchSpec;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetGroupReader;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.read.ParquetPreviewReader;
import com.engine.parquetduckdb.read.PreviewPage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Lightweight JDK {@link HttpServer} (with Java 25 Virtual Threads) exposing the
 * DuckDB + Parquet analytics, grouping ({@code HAVING}), metadata, file upload,
 * async snapshot/export jobs, TTL cleanup, API key / CORS hardening, and O(1)-RAM streaming export REST API.
 */
public final class ParquetApiServer implements AutoCloseable {

    public static final int DEFAULT_PORT = 8085;

    private static final Logger log = LoggerFactory.getLogger(ParquetApiServer.class);
    private static final int MAX_REQUEST_BODY_BYTES = 4 * 1024 * 1024;
    private static final long MAX_UPLOAD_BODY_BYTES = 100L * 1024L * 1024L;
    private static final int UPLOAD_BUFFER_BYTES = 64 * 1024;

    private final ObjectMapper objectMapper;
    private final ApiSecurityConfig securityConfig;
    private final DuckDbConnectionManager connectionManager;
    private final ParquetMetadataInspector inspector;
    private final ParquetPreviewReader previewReader;
    private final ParquetGroupReader groupReader;
    private final StreamingParquetExporter exporter;
    private final SnapshotRegistry snapshotRegistry;
    private final ExportJobManager exportJobManager;
    private final HttpServer httpServer;
    private final ExecutorService httpExecutor;
    private final ScheduledExecutorService cleanupExecutor;
    private final String duckDbVersion;
    private final Path ownedTempRoot;
    private final Path uploadTempDir;
    private volatile boolean started;
    private volatile boolean closed;

    public ParquetApiServer() throws SQLException, IOException {
        this(DEFAULT_PORT, SnapshotRegistry.DEFAULT_SEED_ROWS);
    }

    public ParquetApiServer(int port) throws SQLException, IOException {
        this(port, SnapshotRegistry.DEFAULT_SEED_ROWS);
    }

    public ParquetApiServer(int port, int seedRows) throws SQLException, IOException {
        this(port, seedRows, Files.createTempDirectory("parquet-duckdb-api-"), true, ApiSecurityConfig.devDefaults());
    }

    public ParquetApiServer(int port, int seedRows, Path dataDir) throws SQLException, IOException {
        this(port, seedRows, dataDir, false, ApiSecurityConfig.devDefaults());
    }

    public ParquetApiServer(int port, int seedRows, ApiSecurityConfig securityConfig)
            throws SQLException, IOException {
        this(port, seedRows, Files.createTempDirectory("parquet-duckdb-api-"), true, securityConfig);
    }

    public ParquetApiServer(int port, int seedRows, Path dataDir, ApiSecurityConfig securityConfig)
            throws SQLException, IOException {
        this(port, seedRows, dataDir, false, securityConfig);
    }

    private ParquetApiServer(
            int port,
            int seedRows,
            Path dataDir,
            boolean ownsDataDir,
            ApiSecurityConfig securityConfig
    ) throws SQLException, IOException {
        Objects.requireNonNull(dataDir, "dataDir must not be null");
        this.securityConfig = Objects.requireNonNull(securityConfig, "securityConfig must not be null");
        Path absDataDir = dataDir.toAbsolutePath().normalize();
        Files.createDirectories(absDataDir);
        this.ownedTempRoot = ownsDataDir ? absDataDir : null;
        this.uploadTempDir = absDataDir.resolve("uploads");
        Files.createDirectories(this.uploadTempDir);

        this.objectMapper = ApiDtos.createObjectMapper();
        DuckDbEngineConfig cfg = DuckDbEngineConfig.builder()
                .tempDirectory(absDataDir.resolve("duckdb-spill"))
                .build();
        this.connectionManager = new DuckDbConnectionManager(cfg);

        try {
            this.duckDbVersion = queryDuckDbVersion(this.connectionManager);
            this.inspector = new ParquetMetadataInspector(this.connectionManager);
            this.previewReader = new ParquetPreviewReader(this.connectionManager, this.inspector);
            this.groupReader = new ParquetGroupReader(this.connectionManager, this.inspector);
            this.exporter = new StreamingParquetExporter(this.connectionManager, this.inspector);
            this.snapshotRegistry = new SnapshotRegistry(
                    this.connectionManager,
                    absDataDir.resolve("snapshots"),
                    seedRows,
                    this.securityConfig.snapshotTtl()
            );
            this.exportJobManager = new ExportJobManager(
                    this.exporter,
                    absDataDir.resolve("exports"),
                    this.securityConfig.exportTtl()
            );

            this.httpServer = HttpServer.create(new InetSocketAddress(port), 128);
            this.httpExecutor = Executors.newVirtualThreadPerTaskExecutor();
            this.httpServer.setExecutor(this.httpExecutor);
            this.httpServer.createContext("/api", this::handleExchange);

            this.cleanupExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "parquet-api-ttl-cleaner");
                t.setDaemon(true);
                return t;
            });
        } catch (Throwable t) {
            closeQuietly();
            throw t;
        }
    }

    public void start() {
        if (!started) {
            started = true;
            long intervalMs = Math.max(500L, securityConfig.cleanupInterval().toMillis());
            cleanupExecutor.scheduleAtFixedRate(
                    this::runTtlCleanup,
                    intervalMs,
                    intervalMs,
                    TimeUnit.MILLISECONDS
            );
            httpServer.start();
            log.info("ParquetApiServer listening on http://127.0.0.1:{} (DuckDB {}, snapshots={}, auth={}, ownerIsolation={})",
                    port(), duckDbVersion, snapshotRegistry.count(),
                    securityConfig.requiresAuth(), securityConfig.enforceOwnerIsolation());
        }
    }

    private void runTtlCleanup() {
        try {
            int evictedSnapshots = snapshotRegistry.evictExpired();
            int evictedJobs = exportJobManager.evictExpired();
            if (evictedSnapshots > 0 || evictedJobs > 0) {
                log.debug("TTL cleanup evicted {} expired snapshots and {} expired export jobs",
                        evictedSnapshots, evictedJobs);
            }
        } catch (Exception e) {
            log.warn("TTL cleanup cycle failed: {}", e.getMessage());
        }
    }

    public int port() {
        return httpServer.getAddress().getPort();
    }

    public String baseUrl() {
        return "http://127.0.0.1:" + port();
    }

    public SnapshotRegistry snapshotRegistry() {
        return snapshotRegistry;
    }

    public ExportJobManager exportJobManager() {
        return exportJobManager;
    }

    public ApiSecurityConfig securityConfig() {
        return securityConfig;
    }

    private void handleExchange(HttpExchange exchange) {
        try {
            String requestOrigin = exchange.getRequestHeaders().getFirst("Origin");
            applyCorsHeaders(exchange.getResponseHeaders(), requestOrigin, securityConfig);
            String method = exchange.getRequestMethod().toUpperCase(Locale.ROOT);
            if ("OPTIONS".equals(method)) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }

            String rawPath = exchange.getRequestURI().getRawPath();
            List<String> segments = parseApiSegments(rawPath);
            if (segments == null) {
                sendError(exchange, 404, "NOT_FOUND", "Unknown endpoint: " + rawPath);
                return;
            }

            boolean isHealth = segments.size() == 1 && "health".equals(segments.get(0));
            if (!isHealth && !securityConfig.isAuthorized(exchange.getRequestHeaders())) {
                sendError(exchange, 401, "UNAUTHORIZED", "Missing or invalid API key");
                return;
            }

            String ownerId = securityConfig.extractOwner(exchange.getRequestHeaders());
            dispatch(exchange, method, segments, ownerId);
        } catch (SnapshotRegistry.SnapshotAccessDeniedException | ExportJobManager.JobAccessDeniedException e) {
            sendErrorSafe(exchange, 403, "FORBIDDEN", e.getMessage());
        } catch (SnapshotRegistry.SnapshotNotFoundException | ExportJobManager.JobNotFoundException e) {
            sendErrorSafe(exchange, 404, "NOT_FOUND", e.getMessage());
        } catch (ExportJobManager.JobNotReadyException e) {
            sendErrorSafe(exchange, 409, "JOB_NOT_READY", e.getMessage());
        } catch (MethodNotAllowedException e) {
            sendErrorSafe(exchange, 405, "METHOD_NOT_ALLOWED", e.getMessage());
        } catch (IllegalArgumentException e) {
            sendErrorSafe(exchange, 400, "BAD_REQUEST", e.getMessage());
        } catch (JsonProcessingException e) {
            sendErrorSafe(exchange, 400, "INVALID_JSON", "Malformed JSON request: " + e.getOriginalMessage());
        } catch (SQLException e) {
            if (isClientSqlError(e)) {
                sendErrorSafe(exchange, 400, "INVALID_QUERY", e.getMessage());
            } else {
                log.error("SQL failure on {} {}", exchange.getRequestMethod(), exchange.getRequestURI(), e);
                sendErrorSafe(exchange, 500, "INTERNAL_ERROR", e.getMessage());
            }
        } catch (Exception e) {
            log.error("Unexpected failure on {} {}", exchange.getRequestMethod(), exchange.getRequestURI(), e);
            sendErrorSafe(exchange, 500, "INTERNAL_ERROR",
                    e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
        } finally {
            exchange.close();
        }
    }

    private void dispatch(HttpExchange exchange, String method, List<String> segments, String ownerId)
            throws Exception {
        int size = segments.size();
        if (size == 1 && "health".equals(segments.get(0))) {
            requireMethod(method, "GET");
            handleHealth(exchange);
            return;
        }
        if (size == 1 && "snapshots".equals(segments.get(0))) {
            if ("GET".equals(method)) {
                handleListSnapshots(exchange, ownerId);
                return;
            }
            if ("POST".equals(method)) {
                handleCreateSnapshot(exchange, ownerId);
                return;
            }
            throw new MethodNotAllowedException(method);
        }
        if (size == 2 && "snapshots".equals(segments.get(0))) {
            String second = segments.get(1);
            if ("upload".equals(second)) {
                requireMethod(method, "POST");
                handleUploadSnapshot(exchange, ownerId);
                return;
            }
            if ("jobs".equals(second)) {
                if ("POST".equals(method)) {
                    handleSubmitCreateSnapshotJob(exchange, ownerId);
                    return;
                }
                if ("GET".equals(method)) {
                    handleListSnapshotJobs(exchange, ownerId);
                    return;
                }
                throw new MethodNotAllowedException(method);
            }
            requireMethod(method, "DELETE");
            handleDeleteSnapshot(exchange, second, ownerId);
            return;
        }
        if (size == 3 && "snapshots".equals(segments.get(0)) && "jobs".equals(segments.get(1))) {
            requireMethod(method, "GET");
            handleGetSnapshotJob(exchange, segments.get(2), ownerId);
            return;
        }
        if (size == 3 && "snapshots".equals(segments.get(0))) {
            String snapshotId = segments.get(1);
            String action = segments.get(2);
            switch (action) {
                case "query" -> {
                    requireMethod(method, "POST");
                    handleQuery(exchange, snapshotId, ownerId);
                }
                case "group" -> {
                    requireMethod(method, "POST");
                    handleGroup(exchange, snapshotId, ownerId);
                }
                case "facets" -> {
                    requireMethod(method, "POST");
                    handleFacets(exchange, snapshotId, ownerId);
                }
                case "metadata" -> {
                    requireMethod(method, "GET");
                    handleMetadata(exchange, snapshotId, ownerId);
                }
                case "export" -> {
                    requireMethod(method, "POST");
                    handleDirectExport(exchange, snapshotId, ownerId);
                }
                default -> sendError(exchange, 404, "NOT_FOUND", "Unknown snapshot action: " + action);
            }
            return;
        }
        if (size == 4
                && "snapshots".equals(segments.get(0))
                && "export".equals(segments.get(2))
                && "jobs".equals(segments.get(3))) {
            requireMethod(method, "POST");
            handleSubmitExportJob(exchange, segments.get(1), ownerId);
            return;
        }
        if (size == 1 && "exports".equals(segments.get(0))) {
            requireMethod(method, "GET");
            handleListExportJobs(exchange, ownerId);
            return;
        }
        if (size == 2 && "exports".equals(segments.get(0))) {
            requireMethod(method, "GET");
            handleGetExportJob(exchange, segments.get(1), ownerId);
            return;
        }
        if (size == 3 && "exports".equals(segments.get(0)) && "download".equals(segments.get(2))) {
            requireMethod(method, "GET");
            handleDownloadExportJob(exchange, segments.get(1), ownerId);
            return;
        }

        sendError(exchange, 404, "NOT_FOUND", "Unknown endpoint: " + exchange.getRequestURI().getRawPath());
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        ApiDtos.HealthResponse resp = new ApiDtos.HealthResponse(
                "OK",
                duckDbVersion,
                Runtime.version().toString(),
                Runtime.getRuntime().availableProcessors(),
                snapshotRegistry.count()
        );
        sendJson(exchange, 200, resp);
    }

    private void handleListSnapshots(HttpExchange exchange, String ownerId) throws IOException {
        sendJson(exchange, 200, new ApiDtos.SnapshotListResponse(
                snapshotRegistry.listSnapshots(ownerId, securityConfig.enforceOwnerIsolation())));
    }

    private void handleCreateSnapshot(HttpExchange exchange, String ownerId) throws IOException, SQLException {
        ApiDtos.CreateSnapshotRequest req = readJsonOrEmpty(exchange, ApiDtos.CreateSnapshotRequest.class);
        ApiDtos.CreateSnapshotResponse created = snapshotRegistry.createSnapshot(
                req, ownerId, securityConfig.snapshotTtl());
        sendJson(exchange, 201, created);
    }

    private void handleSubmitCreateSnapshotJob(HttpExchange exchange, String ownerId) throws IOException {
        ApiDtos.CreateSnapshotRequest req = readJsonOrEmpty(exchange, ApiDtos.CreateSnapshotRequest.class);
        ApiDtos.SnapshotJobStatus job = snapshotRegistry.submitCreateSnapshotJob(
                req, ownerId, securityConfig.snapshotTtl());
        sendJson(exchange, 202, job);
    }

    private void handleListSnapshotJobs(HttpExchange exchange, String ownerId) throws IOException {
        sendJson(exchange, 200, new ApiDtos.SnapshotJobListResponse(
                snapshotRegistry.listSnapshotJobs(ownerId, securityConfig.enforceOwnerIsolation())));
    }

    private void handleGetSnapshotJob(HttpExchange exchange, String jobId, String ownerId) throws IOException {
        ApiDtos.SnapshotJobStatus status = snapshotRegistry.getSnapshotJob(
                jobId, ownerId, securityConfig.enforceOwnerIsolation());
        sendJson(exchange, 200, status);
    }

    private void handleUploadSnapshot(HttpExchange exchange, String ownerId) throws IOException, SQLException {
        Headers reqHeaders = exchange.getRequestHeaders();
        String encodedFilename = reqHeaders.getFirst("X-File-Name");
        if (encodedFilename == null || encodedFilename.isBlank()) {
            throw new IllegalArgumentException("Header X-File-Name is required for file upload");
        }
        String originalFilename = URLDecoder.decode(encodedFilename.trim(), StandardCharsets.UTF_8);
        String encodedSnapshotName = reqHeaders.getFirst("X-Snapshot-Name");
        String requestedName = encodedSnapshotName == null || encodedSnapshotName.isBlank()
                ? null
                : URLDecoder.decode(encodedSnapshotName.trim(), StandardCharsets.UTF_8);
        String encodedSheet = reqHeaders.getFirst("X-Sheet-Name");
        String sheetName = encodedSheet == null || encodedSheet.isBlank()
                ? null
                : URLDecoder.decode(encodedSheet.trim(), StandardCharsets.UTF_8);

        Path tempUpload = Files.createTempFile(uploadTempDir, "upload-", ".bin");
        try {
            streamUploadBodyToFile(exchange.getRequestBody(), tempUpload);
            ApiDtos.CreateSnapshotResponse created = snapshotRegistry.importUploadedFile(
                    tempUpload,
                    originalFilename,
                    requestedName,
                    sheetName,
                    ownerId,
                    securityConfig.snapshotTtl()
            );
            sendJson(exchange, 201, created);
        } finally {
            Files.deleteIfExists(tempUpload);
        }
    }

    private static void streamUploadBodyToFile(InputStream in, Path tempUpload) throws IOException {
        byte[] buf = new byte[UPLOAD_BUFFER_BYTES];
        long total = 0L;
        try (OutputStream out = Files.newOutputStream(tempUpload)) {
            int read;
            while ((read = in.read(buf)) != -1) {
                total += read;
                if (total > MAX_UPLOAD_BODY_BYTES) {
                    throw new IllegalArgumentException(
                            "Uploaded file exceeds maximum allowed size of " + MAX_UPLOAD_BODY_BYTES + " bytes");
                }
                out.write(buf, 0, read);
            }
        }
        if (total == 0L) {
            throw new IllegalArgumentException("Uploaded file body must not be empty");
        }
    }

    private void handleDeleteSnapshot(HttpExchange exchange, String snapshotId, String ownerId) throws IOException {
        snapshotRegistry.deleteSnapshot(snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        exchange.sendResponseHeaders(204, -1);
    }

    private void handleQuery(HttpExchange exchange, String snapshotId, String ownerId)
            throws IOException, SQLException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.QueryRequest req = readJsonOrEmpty(exchange, ApiDtos.QueryRequest.class);
        if (req == null) {
            req = new ApiDtos.QueryRequest(null, null, null, null, null, null, null);
        }

        SafeQueryBuilder qb = entry.queryBuilder();
        List<String> selectCols = qb.validateColumns(req.columns());
        SearchSpec search = ApiDtos.toSearchSpec(req.search(), qb);
        FilterNode baseFilter = ApiDtos.toFilterNode(req.filter(), entry.schemaByName());
        FilterNode effectiveFilter = qb.combineFilterAndSearch(baseFilter, search, entry.schema());

        List<SortSpec> sorts = ApiDtos.toSortSpecs(req.sort());
        PageRequest pageRequest = ApiDtos.toPageRequest(req.pagination(), sorts, qb, entry.schemaByName());

        boolean includeFilteredCount = req.includeFilteredCount() == null || req.includeFilteredCount();
        boolean includeExplain = Boolean.TRUE.equals(req.includeExplain());

        PreviewPage<Map<String, Object>> page = previewReader.previewPage(
                entry.parquetPath(),
                selectCols,
                effectiveFilter,
                sorts,
                pageRequest,
                includeFilteredCount,
                false
        );

        String explainPlan = null;
        if (includeExplain) {
            String fromExpr = SafeQueryBuilder.readParquetSource(entry.parquetPath(), false);
            explainPlan = inspector.explainPlan(qb, fromExpr, selectCols, effectiveFilter, sorts, pageRequest);
        }

        List<Object> nextCursor = page.nextCursor() == null ? null : page.nextCursor().values();
        ApiDtos.QueryResponse response = new ApiDtos.QueryResponse(
                page.rows(),
                page.columns(),
                nextCursor,
                page.hasNext(),
                page.totalUnfilteredRows(),
                page.totalFilteredRows(),
                page.elapsedMs(),
                pageRequest.mode().name(),
                explainPlan
        );
        sendJson(exchange, 200, response);
    }

    private void handleGroup(HttpExchange exchange, String snapshotId, String ownerId)
            throws IOException, SQLException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.GroupRequest req = readRequiredJson(exchange, ApiDtos.GroupRequest.class);

        SafeQueryBuilder qb = entry.queryBuilder();
        SearchSpec search = ApiDtos.toSearchSpec(req.search(), qb);
        FilterNode baseFilter = ApiDtos.toFilterNode(req.filter(), entry.schemaByName());
        GroupSpec groupSpec = ApiDtos.toGroupSpec(req);

        ParquetGroupReader.GroupPage groupPage = groupReader.groupAggregate(
                entry.parquetPath(),
                search,
                baseFilter,
                groupSpec
        );

        List<ApiDtos.GroupMetricMeta> metricMetas = groupPage.metrics().stream()
                .map(ApiDtos.GroupMetricMeta::from)
                .toList();

        ApiDtos.GroupResponse response = new ApiDtos.GroupResponse(
                groupPage.buckets(),
                groupPage.groupBy(),
                metricMetas,
                groupPage.totalGroups(),
                groupPage.elapsedMs()
        );
        sendJson(exchange, 200, response);
    }

    private void handleFacets(HttpExchange exchange, String snapshotId, String ownerId)
            throws IOException, SQLException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.FacetRequest req = readRequiredJson(exchange, ApiDtos.FacetRequest.class);
        if (req.column() == null || req.column().isBlank()) {
            throw new IllegalArgumentException("Facet 'column' must not be blank");
        }

        SafeQueryBuilder qb = entry.queryBuilder();
        qb.quoteIdentifier(req.column());
        SearchSpec search = ApiDtos.toSearchSpec(req.search(), qb);
        FilterNode baseFilter = ApiDtos.toFilterNode(req.filter(), entry.schemaByName());
        FilterNode effectiveFilter = qb.combineFilterAndSearch(baseFilter, search, entry.schema());
        int limit = ApiDtos.resolveFacetLimit(req.limit());

        long startNs = System.nanoTime();
        List<ParquetPreviewReader.FacetBucket> rawBuckets = previewReader.computeColumnFacets(
                entry.parquetPath(),
                req.column(),
                effectiveFilter,
                limit
        );
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

        List<ApiDtos.FacetItem> items = rawBuckets.stream()
                .map(b -> new ApiDtos.FacetItem(b.value(), b.count()))
                .toList();

        sendJson(exchange, 200, new ApiDtos.FacetResponse(req.column(), items, elapsedMs));
    }

    private void handleMetadata(HttpExchange exchange, String snapshotId, String ownerId)
            throws IOException, SQLException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ParquetFileOverview overview = inspector.inspect(entry.parquetPath());
        List<ColumnMeta> leafColumns = overview.columns().stream()
                .filter(c -> !c.isRootSchema())
                .toList();
        ApiDtos.MetadataResponse resp = new ApiDtos.MetadataResponse(
                ApiDtos.OverviewDto.from(overview),
                leafColumns,
                overview.rowGroupStats()
        );
        sendJson(exchange, 200, resp);
    }

    private void handleDirectExport(HttpExchange exchange, String snapshotId, String ownerId)
            throws IOException, SQLException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.ExportRequest req = readRequiredJson(exchange, ApiDtos.ExportRequest.class);

        SafeQueryBuilder qb = entry.queryBuilder();
        List<String> columns = qb.validateColumns(req.columns());
        SearchSpec search = ApiDtos.toSearchSpec(req.search(), qb);
        FilterNode baseFilter = ApiDtos.toFilterNode(req.filter(), entry.schemaByName());
        FilterNode effectiveFilter = qb.combineFilterAndSearch(baseFilter, search, entry.schema());
        List<SortSpec> sorts = ApiDtos.toSortSpecs(req.sort());
        for (SortSpec sort : sorts) {
            qb.quoteIdentifier(sort.column());
        }

        ApiDtos.ResolvedExportSpec resolved = ApiDtos.resolveExportSpec(req, snapshotId);

        long startNs = System.nanoTime();
        long rowCount = snapshotRegistry.countMatchingRows(entry, effectiveFilter);
        validateExcelRowLimit(resolved, rowCount);
        long prepElapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", resolved.contentType());
        headers.set("Content-Disposition", "attachment; filename=\"" + resolved.filename() + "\"");
        headers.set("X-Export-Rows", Long.toString(rowCount));
        headers.set("X-Export-Ms", Long.toString(prepElapsedMs));
        exchange.sendResponseHeaders(200, 0);

        try (OutputStream out = exchange.getResponseBody()) {
            exporter.exportToOutputStream(
                    entry.parquetPath(),
                    columns,
                    effectiveFilter,
                    sorts,
                    resolved.options(),
                    out
            );
        }
    }

    private void handleSubmitExportJob(HttpExchange exchange, String snapshotId, String ownerId) throws IOException {
        SnapshotRegistry.SnapshotEntry entry = snapshotRegistry.getRequiredSnapshot(
                snapshotId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.ExportRequest req = readRequiredJson(exchange, ApiDtos.ExportRequest.class);

        SafeQueryBuilder qb = entry.queryBuilder();
        List<String> columns = qb.validateColumns(req.columns());
        SearchSpec search = ApiDtos.toSearchSpec(req.search(), qb);
        FilterNode baseFilter = ApiDtos.toFilterNode(req.filter(), entry.schemaByName());
        FilterNode effectiveFilter = qb.combineFilterAndSearch(baseFilter, search, entry.schema());
        List<SortSpec> sorts = ApiDtos.toSortSpecs(req.sort());
        for (SortSpec sort : sorts) {
            qb.quoteIdentifier(sort.column());
        }

        ApiDtos.ResolvedExportSpec resolved = ApiDtos.resolveExportSpec(req, snapshotId);
        ApiDtos.ExportJobStatus job = exportJobManager.submitJob(
                entry, resolved, columns, effectiveFilter, sorts, ownerId, securityConfig.exportTtl());
        sendJson(exchange, 202, job);
    }

    private void handleListExportJobs(HttpExchange exchange, String ownerId) throws IOException {
        sendJson(exchange, 200, new ApiDtos.ExportJobListResponse(
                exportJobManager.listJobs(ownerId, securityConfig.enforceOwnerIsolation())));
    }

    private void handleGetExportJob(HttpExchange exchange, String jobId, String ownerId) throws IOException {
        ExportJobManager.JobHandle handle = exportJobManager.getRequiredJob(
                jobId, ownerId, securityConfig.enforceOwnerIsolation());
        sendJson(exchange, 200, handle.status());
    }

    private void handleDownloadExportJob(HttpExchange exchange, String jobId, String ownerId) throws IOException {
        ExportJobManager.JobHandle handle = exportJobManager.getRequiredJob(
                jobId, ownerId, securityConfig.enforceOwnerIsolation());
        ApiDtos.ExportJobStatus status = handle.status();
        if (!"READY".equals(status.status())) {
            throw new ExportJobManager.JobNotReadyException(
                    "Export job " + jobId + " is not ready (status=" + status.status() + ")");
        }
        Path file = handle.filePath();
        if (!Files.exists(file)) {
            throw new ExportJobManager.JobNotFoundException(jobId);
        }

        long size = Files.size(file);
        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", handle.contentType());
        headers.set("Content-Disposition", "attachment; filename=\"" + status.filename() + "\"");
        headers.set("X-Export-Rows", Long.toString(status.rowCount()));
        headers.set("X-Export-Ms", Long.toString(status.elapsedMs()));
        exchange.sendResponseHeaders(200, size);

        try (OutputStream out = exchange.getResponseBody()) {
            Files.copy(file, out);
        }
    }

    private static void validateExcelRowLimit(ApiDtos.ResolvedExportSpec resolved, long rowCount) {
        Long limit = resolved.options().effectiveRowLimit();
        if (resolved.options().format() == ExportFormat.XLSX_DUCKDB) {
            long cap = resolved.options().includeHeader()
                    ? resolved.options().maxRowsPerSheet() - 1L
                    : resolved.options().maxRowsPerSheet();
            limit = limit == null ? cap : Math.min(limit, cap);
        }
        if (limit != null && rowCount > limit) {
            throw new IllegalArgumentException(
                    "Export row count " + rowCount + " exceeds maximum allowed row limit " + limit);
        }
    }

    private <T> T readJsonOrEmpty(HttpExchange exchange, Class<T> type) throws IOException {
        byte[] body = readBodyBytes(exchange);
        if (body.length == 0) {
            return null;
        }
        String text = new String(body, StandardCharsets.UTF_8).trim();
        if (text.isEmpty()) {
            return null;
        }
        return objectMapper.readValue(text, type);
    }

    private <T> T readRequiredJson(HttpExchange exchange, Class<T> type) throws IOException {
        byte[] body = readBodyBytes(exchange);
        if (body.length == 0) {
            throw new IllegalArgumentException("Request body must not be empty");
        }
        String text = new String(body, StandardCharsets.UTF_8).trim();
        if (text.isEmpty()) {
            throw new IllegalArgumentException("Request body must not be empty");
        }
        return objectMapper.readValue(text, type);
    }

    private static byte[] readBodyBytes(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            byte[] buf = in.readNBytes(MAX_REQUEST_BODY_BYTES + 1);
            if (buf.length > MAX_REQUEST_BODY_BYTES) {
                throw new IllegalArgumentException("Request body exceeds maximum size of " + MAX_REQUEST_BODY_BYTES + " bytes");
            }
            return buf;
        }
    }

    private void sendJson(HttpExchange exchange, int statusCode, Object body) throws IOException {
        byte[] json = objectMapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(statusCode, json.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(json);
        }
    }

    private void sendError(HttpExchange exchange, int statusCode, String error, String message) throws IOException {
        sendJson(exchange, statusCode, new ApiDtos.ErrorResponse(error, message));
    }

    private void sendErrorSafe(HttpExchange exchange, int statusCode, String error, String message) {
        try {
            if (exchange.getResponseCode() == -1) {
                sendError(exchange, statusCode, error, message);
            }
        } catch (IOException ignored) {
        }
    }

    private static void applyCorsHeaders(Headers headers, String requestOrigin, ApiSecurityConfig cfg) {
        String allowOrigin = cfg.resolveAllowedOriginHeader(requestOrigin);
        if (allowOrigin != null) {
            headers.set("Access-Control-Allow-Origin", allowOrigin);
            if (!"*".equals(allowOrigin)) {
                headers.set("Vary", "Origin");
            }
        }
        headers.set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
        headers.set("Access-Control-Allow-Headers",
                "Content-Type, Accept, Authorization, X-API-Key, X-User-Id, X-Tenant-Id, X-File-Name, X-Snapshot-Name, X-Sheet-Name");
        headers.set("Access-Control-Expose-Headers", "Content-Disposition, X-Export-Rows, X-Export-Ms");
    }

    private static void requireMethod(String actual, String expected) {
        if (!expected.equals(actual)) {
            throw new MethodNotAllowedException(actual);
        }
    }

    private static List<String> parseApiSegments(String rawPath) {
        if (rawPath == null || !rawPath.startsWith("/api")) {
            return null;
        }
        String rest = rawPath.substring("/api".length());
        if (rest.startsWith("/")) {
            rest = rest.substring(1);
        }
        if (rest.endsWith("/")) {
            rest = rest.substring(0, rest.length() - 1);
        }
        if (rest.isEmpty()) {
            return null;
        }
        String[] rawParts = rest.split("/", -1);
        List<String> decoded = new ArrayList<>(rawParts.length);
        for (String part : rawParts) {
            if (part.isEmpty()) {
                return null;
            }
            String seg = URLDecoder.decode(part, StandardCharsets.UTF_8);
            if (seg.indexOf('\0') >= 0 || seg.contains("/") || seg.contains("\\")
                    || ".".equals(seg) || "..".equals(seg)) {
                throw new IllegalArgumentException("Invalid path segment: " + seg);
            }
            decoded.add(seg);
        }
        return decoded;
    }

    private static final class MethodNotAllowedException extends RuntimeException {
        MethodNotAllowedException(String method) {
            super("Method not allowed: " + method);
        }
    }

    private static boolean isClientSqlError(SQLException e) {
        String msg = e.getMessage();
        if (msg == null) {
            return false;
        }
        return msg.contains("Binder Error")
                || msg.contains("Conversion Error")
                || msg.contains("Parser Error");
    }

    private static String queryDuckDbVersion(DuckDbConnectionManager mgr) throws SQLException {
        try (DuckDBConnection conn = mgr.openSession();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT version()")) {
            return rs.next() ? rs.getString(1) : "unknown";
        }
    }

    private void closeQuietly() {
        try {
            close();
        } catch (Exception ignored) {
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (cleanupExecutor != null) {
            cleanupExecutor.shutdownNow();
        }
        if (httpServer != null) {
            httpServer.stop(0);
        }
        if (httpExecutor != null) {
            httpExecutor.shutdownNow();
        }
        if (snapshotRegistry != null) {
            snapshotRegistry.close();
        }
        if (exportJobManager != null) {
            exportJobManager.close();
        }
        if (connectionManager != null) {
            try {
                connectionManager.close();
            } catch (SQLException ignored) {
            }
        }
        if (ownedTempRoot != null && Files.exists(ownedTempRoot)) {
            try (Stream<Path> walk = Files.walk(ownedTempRoot)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                    }
                });
            } catch (IOException ignored) {
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int port = envInt("PORT", DEFAULT_PORT);
        int seedRows = envInt("SEED_ROWS", SnapshotRegistry.DEFAULT_SEED_ROWS);
        Path dataDir = null;
        String apiKey = System.getenv("API_KEY");
        String originsRaw = System.getenv("ALLOWED_ORIGINS");
        boolean enforceOwner = Boolean.parseBoolean(System.getenv("ENFORCE_OWNER"));
        long snapshotTtlSec = envLong("SNAPSHOT_TTL_SECONDS", ApiSecurityConfig.DEFAULT_SNAPSHOT_TTL.toSeconds());
        long exportTtlSec = envLong("EXPORT_TTL_SECONDS", ApiSecurityConfig.DEFAULT_EXPORT_TTL.toSeconds());

        if (args != null) {
            for (String arg : args) {
                if (arg == null || arg.isBlank()) {
                    continue;
                }
                if (arg.startsWith("--port=")) {
                    port = Integer.parseInt(arg.substring("--port=".length()));
                } else if (arg.startsWith("--seed-rows=")) {
                    seedRows = Integer.parseInt(arg.substring("--seed-rows=".length()));
                } else if (arg.startsWith("--data-dir=")) {
                    dataDir = Path.of(arg.substring("--data-dir=".length()));
                } else if (arg.startsWith("--api-key=")) {
                    apiKey = arg.substring("--api-key=".length());
                } else if (arg.startsWith("--allowed-origins=")) {
                    originsRaw = arg.substring("--allowed-origins=".length());
                } else if (arg.startsWith("--enforce-owner=")) {
                    enforceOwner = Boolean.parseBoolean(arg.substring("--enforce-owner=".length()));
                } else if (arg.startsWith("--snapshot-ttl-seconds=")) {
                    snapshotTtlSec = Long.parseLong(arg.substring("--snapshot-ttl-seconds=".length()));
                } else if (arg.startsWith("--export-ttl-seconds=")) {
                    exportTtlSec = Long.parseLong(arg.substring("--export-ttl-seconds=".length()));
                } else if (arg.matches("^\\d+$")) {
                    port = Integer.parseInt(arg);
                }
            }
        }

        List<String> allowedOrigins = (originsRaw == null || originsRaw.isBlank())
                ? List.of("*")
                : Arrays.stream(originsRaw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();

        ApiSecurityConfig secCfg = new ApiSecurityConfig(
                allowedOrigins,
                apiKey,
                enforceOwner,
                Duration.ofSeconds(Math.max(0L, snapshotTtlSec)),
                Duration.ofSeconds(Math.max(0L, exportTtlSec)),
                ApiSecurityConfig.DEFAULT_CLEANUP_INTERVAL
        );

        ParquetApiServer server = dataDir != null
                ? new ParquetApiServer(port, seedRows, dataDir, secCfg)
                : new ParquetApiServer(port, seedRows, secCfg);

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            shutdownLatch.countDown();
        }, "parquet-api-shutdown"));

        server.start();
        shutdownLatch.await();
    }

    private static int envInt(String name, int defaultVal) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return defaultVal;
        }
        return Integer.parseInt(raw.trim());
    }

    private static long envLong(String name, long defaultVal) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return defaultVal;
        }
        return Long.parseLong(raw.trim());
    }
}
