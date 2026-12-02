package com.engine.parquetduckdb.api;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.write.DirectSqlParquetWriter;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ExcelParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.WriteResult;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/**
 * Thread-safe registry of materialized Parquet snapshots supporting synthetic creation,
 * file uploads ({@code .parquet}, {@code .xlsx}, {@code .csv}), async creation jobs,
 * owner isolation, and TTL expiration cleanup.
 */
public final class SnapshotRegistry implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SnapshotRegistry.class);

    public static final String DEFAULT_SNAPSHOT_ID = "orders-250k";
    public static final int DEFAULT_SEED_ROWS = 250_000;
    public static final long MAX_CREATE_ROW_COUNT = 5_000_000L;
    private static final Pattern NON_SLUG = Pattern.compile("[^a-z0-9._-]+");
    private static final Set<String> ALLOWED_API_COMPRESSIONS = Set.of("ZSTD", "SNAPPY", "LZ4");

    public static final class SnapshotNotFoundException extends RuntimeException {
        public SnapshotNotFoundException(String id) {
            super("Unknown snapshot: " + id);
        }
    }

    public static final class SnapshotAccessDeniedException extends RuntimeException {
        public SnapshotAccessDeniedException(String id) {
            super("Access denied for snapshot: " + id);
        }
    }

    public record SnapshotEntry(
            ApiDtos.SnapshotSummary summary,
            Path parquetPath,
            List<ColumnMeta> schema,
            Map<String, ColumnMeta> schemaByName,
            SafeQueryBuilder queryBuilder,
            String ownerId,
            Instant expiresAt
    ) {
        public SnapshotEntry(
                ApiDtos.SnapshotSummary summary,
                Path parquetPath,
                List<ColumnMeta> schema,
                Map<String, ColumnMeta> schemaByName,
                SafeQueryBuilder queryBuilder
        ) {
            this(summary, parquetPath, schema, schemaByName, queryBuilder, null, null);
        }

        public boolean isExpired(Instant now) {
            return expiresAt != null && !now.isBefore(expiresAt);
        }

        public boolean isAccessibleBy(String requesterOwner, boolean enforceIsolation) {
            if (!enforceIsolation || ownerId == null) {
                return true;
            }
            return ownerId.equals(requesterOwner);
        }
    }

    private static final class SnapshotJobHandle {
        private final AtomicReference<ApiDtos.SnapshotJobStatus> status;
        private final String ownerId;

        SnapshotJobHandle(ApiDtos.SnapshotJobStatus initial, String ownerId) {
            this.status = new AtomicReference<>(initial);
            this.ownerId = ownerId;
        }

        ApiDtos.SnapshotJobStatus status() {
            return status.get();
        }

        void update(ApiDtos.SnapshotJobStatus next) {
            status.set(next);
        }

        boolean isAccessibleBy(String requesterOwner, boolean enforceIsolation) {
            if (!enforceIsolation || ownerId == null) {
                return true;
            }
            return ownerId.equals(requesterOwner);
        }
    }

    private final DuckDbConnectionManager connectionManager;
    private final DuckDbAppenderParquetWriter writer;
    private final DirectSqlParquetWriter directSqlWriter;
    private final ExcelParquetWriter excelParquetWriter;
    private final ParquetMetadataInspector inspector;
    private final Path storageDir;
    private final Duration defaultSnapshotTtl;
    private final ConcurrentHashMap<String, SnapshotEntry> snapshots = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SnapshotJobHandle> snapshotJobs = new ConcurrentHashMap<>();
    private final List<String> insertionOrder = Collections.synchronizedList(new ArrayList<>());
    private final AtomicLong seedCounter = new AtomicLong(0L);
    private final ExecutorService jobExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public SnapshotRegistry(DuckDbConnectionManager connectionManager, Path storageDir, int seedRows)
            throws SQLException, IOException {
        this(connectionManager, storageDir, seedRows, ApiSecurityConfig.DEFAULT_SNAPSHOT_TTL);
    }

    public SnapshotRegistry(
            DuckDbConnectionManager connectionManager,
            Path storageDir,
            int seedRows,
            Duration defaultSnapshotTtl
    ) throws SQLException, IOException {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.storageDir = Objects.requireNonNull(storageDir, "storageDir must not be null")
                .toAbsolutePath().normalize();
        this.defaultSnapshotTtl = defaultSnapshotTtl == null
                ? ApiSecurityConfig.DEFAULT_SNAPSHOT_TTL
                : defaultSnapshotTtl;
        Files.createDirectories(this.storageDir);
        this.writer = new DuckDbAppenderParquetWriter(connectionManager);
        this.directSqlWriter = new DirectSqlParquetWriter(connectionManager);
        this.excelParquetWriter = new ExcelParquetWriter(connectionManager);
        this.inspector = new ParquetMetadataInspector(connectionManager);

        if (seedRows > 0) {
            seedDefaultSnapshot(seedRows);
        }
    }

    private void seedDefaultSnapshot(int seedRows) throws SQLException {
        long rowGroupSize = seedRows >= 50_000 ? 50_000L : Math.max(125L, (seedRows + 3L) / 4L);
        List<String> sortBy = List.of(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID);
        ParquetWriteOptions options = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .zstdLevel(ParquetWriteOptions.DEFAULT_ZSTD_LEVEL)
                .rowGroupSize(rowGroupSize)
                .sortByColumns(sortBy)
                .overwrite(true)
                .build();

        Path targetFile = storageDir.resolve(DEFAULT_SNAPSHOT_ID + ".parquet");
        WriteResult writeResult = writer.writeStream(
                SyntheticOrderGenerator.iterator(seedRows, SyntheticOrderGenerator.DEFAULT_SEED),
                targetFile,
                options
        );
        // Default seed snapshot is shared and immortal (ownerId=null, expiresAt=null)
        SnapshotEntry entry = buildEntry(
                DEFAULT_SNAPSHOT_ID,
                DEFAULT_SNAPSHOT_ID,
                targetFile,
                options.compression().duckDbName(),
                options.sortByColumns(),
                writeResult.rowCount(),
                Instant.now(),
                null,
                null
        );
        snapshots.put(DEFAULT_SNAPSHOT_ID, entry);
        insertionOrder.add(DEFAULT_SNAPSHOT_ID);
    }

    public ApiDtos.CreateSnapshotResponse createSnapshot(ApiDtos.CreateSnapshotRequest req) throws SQLException {
        return createSnapshot(req, null, defaultSnapshotTtl);
    }

    public ApiDtos.CreateSnapshotResponse createSnapshot(
            ApiDtos.CreateSnapshotRequest req,
            String ownerId,
            Duration ttlOverride
    ) throws SQLException {
        ValidatedCreateSpec spec = validateCreateRequest(req);
        String id = allocateUniqueId(spec.displayName());
        Path targetFile = storageDir.resolve(id + ".parquet");

        ParquetWriteOptions options = ParquetWriteOptions.builder()
                .compression(spec.codec())
                .rowGroupSize(spec.rowGroupSize())
                .sortByColumns(spec.sortBy())
                .overwrite(true)
                .build();

        long seed = SyntheticOrderGenerator.DEFAULT_SEED + seedCounter.incrementAndGet();
        WriteResult writeResult = writer.writeStream(
                SyntheticOrderGenerator.iterator(spec.rowCount(), seed),
                targetFile,
                options
        );

        Instant now = Instant.now();
        Instant expiresAt = computeExpiresAt(now, ttlOverride);
        SnapshotEntry entry = buildEntry(
                id,
                spec.displayName(),
                targetFile,
                options.compression().duckDbName(),
                options.sortByColumns(),
                writeResult.rowCount(),
                now,
                ownerId,
                expiresAt
        );
        registerEntry(id, entry);

        return ApiDtos.CreateSnapshotResponse.from(
                entry.summary(),
                writeResult.elapsedMs(),
                writeResult.rowsPerSecond()
        );
    }

    /**
     * Submits asynchronous synthetic snapshot creation and returns {@code PENDING} status immediately.
     */
    public ApiDtos.SnapshotJobStatus submitCreateSnapshotJob(
            ApiDtos.CreateSnapshotRequest req,
            String ownerId,
            Duration ttlOverride
    ) {
        ValidatedCreateSpec spec = validateCreateRequest(req);
        String jobId = UUID.randomUUID().toString();
        Instant createdAt = Instant.now();

        ApiDtos.SnapshotJobStatus initial = new ApiDtos.SnapshotJobStatus(
                jobId,
                spec.displayName(),
                spec.rowCount(),
                spec.codec().duckDbName(),
                "PENDING",
                null,
                null,
                null,
                createdAt
        );
        SnapshotJobHandle handle = new SnapshotJobHandle(initial, ownerId);
        snapshotJobs.put(jobId, handle);

        jobExecutor.submit(() -> runCreateSnapshotJob(handle, req, spec, ownerId, ttlOverride));
        return initial;
    }

    private void runCreateSnapshotJob(
            SnapshotJobHandle handle,
            ApiDtos.CreateSnapshotRequest req,
            ValidatedCreateSpec spec,
            String ownerId,
            Duration ttlOverride
    ) {
        ApiDtos.SnapshotJobStatus cur = handle.status();
        handle.update(new ApiDtos.SnapshotJobStatus(
                cur.jobId(),
                spec.displayName(),
                spec.rowCount(),
                spec.codec().duckDbName(),
                "RUNNING",
                null,
                null,
                null,
                cur.createdAt()
        ));
        try {
            ApiDtos.CreateSnapshotResponse created = createSnapshot(req, ownerId, ttlOverride);
            handle.update(new ApiDtos.SnapshotJobStatus(
                    cur.jobId(),
                    created.name(),
                    created.rowCount(),
                    created.compression(),
                    "READY",
                    created.id(),
                    created,
                    null,
                    cur.createdAt()
            ));
        } catch (Exception e) {
            log.warn("Async snapshot job {} failed: {}", cur.jobId(), e.getMessage());
            handle.update(new ApiDtos.SnapshotJobStatus(
                    cur.jobId(),
                    spec.displayName(),
                    spec.rowCount(),
                    spec.codec().duckDbName(),
                    "FAILED",
                    null,
                    null,
                    e.getMessage(),
                    cur.createdAt()
            ));
        }
    }

    public ApiDtos.SnapshotJobStatus getSnapshotJob(
            String jobId,
            String requesterOwner,
            boolean enforceIsolation
    ) {
        if (jobId == null || jobId.isBlank()) {
            throw new IllegalArgumentException("jobId must not be blank");
        }
        SnapshotJobHandle handle = snapshotJobs.get(jobId);
        if (handle == null) {
            throw new ExportJobManager.JobNotFoundException(jobId);
        }
        if (!handle.isAccessibleBy(requesterOwner, enforceIsolation)) {
            throw new SnapshotAccessDeniedException(jobId);
        }
        return handle.status();
    }

    public List<ApiDtos.SnapshotJobStatus> listSnapshotJobs(String requesterOwner, boolean enforceIsolation) {
        return snapshotJobs.values().stream()
                .filter(h -> h.isAccessibleBy(requesterOwner, enforceIsolation))
                .map(SnapshotJobHandle::status)
                .sorted(Comparator.comparing(ApiDtos.SnapshotJobStatus::createdAt).reversed())
                .toList();
    }

    /**
     * Imports an uploaded {@code .parquet}, {@code .xlsx}, or {@code .csv} file into a registered snapshot.
     */
    public ApiDtos.CreateSnapshotResponse importUploadedFile(
            Path uploadedTempFile,
            String originalFilename,
            String requestedName,
            String sheetName,
            String ownerId,
            Duration ttlOverride
    ) throws SQLException, IOException {
        Objects.requireNonNull(uploadedTempFile, "uploadedTempFile must not be null");
        if (originalFilename == null || originalFilename.isBlank()) {
            throw new IllegalArgumentException("Uploaded file name (X-File-Name) must not be blank");
        }
        String cleanFilename = Path.of(originalFilename).getFileName().toString();
        String lower = cleanFilename.toLowerCase(Locale.ROOT);

        String baseName = (requestedName != null && !requestedName.isBlank())
                ? requestedName.trim()
                : stripKnownExtension(cleanFilename);
        if (baseName.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Snapshot name cannot contain NUL byte");
        }

        String id = allocateUniqueId(baseName);
        Path targetFile = storageDir.resolve(id + ".parquet");

        long startNanos = System.nanoTime();
        long rowCount;
        String compressionName = "ZSTD";

        try {
            if (lower.endsWith(".parquet")) {
                Files.copy(uploadedTempFile, targetFile, StandardCopyOption.REPLACE_EXISTING);
                // Validate uploaded file is a genuine readable Parquet file
                ParquetFileOverview overview = inspector.inspect(targetFile);
                rowCount = overview.numRows();
                if (!overview.rowGroupStats().isEmpty() && overview.rowGroupStats().get(0).compression() != null) {
                    compressionName = overview.rowGroupStats().get(0).compression();
                }
            } else if (lower.endsWith(".xlsx")) {
                WriteResult wr = excelParquetWriter.writeFromXlsxOffline(
                        uploadedTempFile,
                        (sheetName == null || sheetName.isBlank()) ? null : sheetName.trim(),
                        true,
                        targetFile,
                        ParquetWriteOptions.defaults()
                );
                rowCount = wr.rowCount();
            } else if (lower.endsWith(".csv")) {
                WriteResult wr = directSqlWriter.writeFromCsv(
                        uploadedTempFile,
                        targetFile,
                        ParquetWriteOptions.defaults()
                );
                rowCount = wr.rowCount();
            } else {
                throw new IllegalArgumentException(
                        "Unsupported uploaded file format '" + cleanFilename + "'; allowed: .parquet, .xlsx, .csv");
            }
        } catch (SQLException | IOException | RuntimeException e) {
            Files.deleteIfExists(targetFile);
            throw e;
        }

        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        Instant now = Instant.now();
        Instant expiresAt = computeExpiresAt(now, ttlOverride);
        SnapshotEntry entry = buildEntry(
                id,
                baseName,
                targetFile,
                compressionName,
                List.of(),
                rowCount,
                now,
                ownerId,
                expiresAt
        );
        registerEntry(id, entry);

        double rps = (rowCount * 1000.0) / elapsedMs;
        return ApiDtos.CreateSnapshotResponse.from(entry.summary(), elapsedMs, rps);
    }

    public List<ApiDtos.SnapshotSummary> listSnapshots() {
        return listSnapshots(null, false);
    }

    public List<ApiDtos.SnapshotSummary> listSnapshots(String requesterOwner, boolean enforceIsolation) {
        List<String> ids;
        synchronized (insertionOrder) {
            ids = new ArrayList<>(insertionOrder);
        }
        Instant now = Instant.now();
        List<ApiDtos.SnapshotSummary> result = new ArrayList<>(ids.size());
        for (String id : ids) {
            SnapshotEntry entry = snapshots.get(id);
            if (entry != null && !entry.isExpired(now) && entry.isAccessibleBy(requesterOwner, enforceIsolation)) {
                result.add(entry.summary());
            }
        }
        return List.copyOf(result);
    }

    public Optional<SnapshotEntry> getSnapshot(String id) {
        if (id == null || id.isBlank()) {
            return Optional.empty();
        }
        SnapshotEntry entry = snapshots.get(id);
        if (entry != null && entry.isExpired(Instant.now())) {
            evictSingleEntry(id, entry);
            return Optional.empty();
        }
        return Optional.ofNullable(entry);
    }

    public SnapshotEntry getRequiredSnapshot(String id) {
        return getSnapshot(id).orElseThrow(() -> new SnapshotNotFoundException(id));
    }

    public SnapshotEntry getRequiredSnapshot(String id, String requesterOwner, boolean enforceIsolation) {
        SnapshotEntry entry = getRequiredSnapshot(id);
        if (!entry.isAccessibleBy(requesterOwner, enforceIsolation)) {
            throw new SnapshotAccessDeniedException(id);
        }
        return entry;
    }

    public int count() {
        return snapshots.size();
    }

    public void deleteSnapshot(String id) {
        deleteSnapshot(id, null, false);
    }

    public void deleteSnapshot(String id, String requesterOwner, boolean enforceIsolation) {
        SnapshotEntry existing = getRequiredSnapshot(id, requesterOwner, enforceIsolation);
        SnapshotEntry removed = snapshots.remove(id);
        if (removed == null) {
            throw new SnapshotNotFoundException(id);
        }
        insertionOrder.remove(id);
        try {
            Files.deleteIfExists(existing.parquetPath());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete snapshot Parquet file: " + existing.parquetPath(), e);
        }
    }

    public int evictExpired() {
        return evictExpired(Instant.now());
    }

    public int evictExpired(Instant now) {
        Objects.requireNonNull(now, "now must not be null");
        int evicted = 0;
        for (Map.Entry<String, SnapshotEntry> e : snapshots.entrySet()) {
            if (e.getValue().isExpired(now)) {
                if (evictSingleEntry(e.getKey(), e.getValue())) {
                    evicted++;
                }
            }
        }
        return evicted;
    }

    private boolean evictSingleEntry(String id, SnapshotEntry expected) {
        if (snapshots.remove(id, expected)) {
            insertionOrder.remove(id);
            try {
                Files.deleteIfExists(expected.parquetPath());
            } catch (IOException ignored) {
            }
            return true;
        }
        return false;
    }

    public long countMatchingRows(SnapshotEntry entry, FilterNode effectiveFilter) throws SQLException {
        if (effectiveFilter == null) {
            return inspector.fastTotalRowCount(entry.parquetPath());
        }
        String fromExpression = SafeQueryBuilder.readParquetSource(entry.parquetPath(), false);
        SafeQueryBuilder.BuiltQuery countQuery = entry.queryBuilder().buildCount(fromExpression, effectiveFilter);
        try (DuckDBConnection conn = connectionManager.openSession();
             PreparedStatement ps = conn.prepareStatement(countQuery.sql())) {
            countQuery.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    @Override
    public void close() {
        jobExecutor.shutdownNow();
    }

    private void registerEntry(String id, SnapshotEntry entry) {
        snapshots.put(id, entry);
        insertionOrder.add(id);
    }

    private Instant computeExpiresAt(Instant now, Duration ttlOverride) {
        Duration effectiveTtl = ttlOverride != null ? ttlOverride : defaultSnapshotTtl;
        if (effectiveTtl == null || effectiveTtl.isZero() || effectiveTtl.isNegative()) {
            return null;
        }
        return now.plus(effectiveTtl);
    }

    private ValidatedCreateSpec validateCreateRequest(ApiDtos.CreateSnapshotRequest req) {
        long rowCount = req != null && req.rowCount() != null ? req.rowCount() : DEFAULT_SEED_ROWS;
        if (rowCount < 1 || rowCount > MAX_CREATE_ROW_COUNT) {
            throw new IllegalArgumentException(
                    "rowCount must be between 1 and " + MAX_CREATE_ROW_COUNT + ", got: " + rowCount);
        }

        long rowGroupSize = req != null && req.rowGroupSize() != null
                ? req.rowGroupSize()
                : ParquetWriteOptions.DEFAULT_ROW_GROUP_SIZE;
        if (rowGroupSize < 1 || rowGroupSize > MAX_CREATE_ROW_COUNT) {
            throw new IllegalArgumentException(
                    "rowGroupSize must be between 1 and " + MAX_CREATE_ROW_COUNT + ", got: " + rowGroupSize);
        }

        String compRaw = req != null && req.compression() != null && !req.compression().isBlank()
                ? req.compression().trim().toUpperCase(Locale.ROOT)
                : "ZSTD";
        if (!ALLOWED_API_COMPRESSIONS.contains(compRaw)) {
            throw new IllegalArgumentException(
                    "Unsupported compression '" + req.compression() + "'; allowed: ZSTD, SNAPPY, LZ4");
        }
        ParquetWriteOptions.CompressionCodec codec = ParquetWriteOptions.CompressionCodec.valueOf(compRaw);

        List<String> sortBy = req != null && req.sortBy() != null ? req.sortBy() : List.of();
        for (String col : sortBy) {
            if (col == null || !OrderRecord.ALLOWED_COLUMNS.contains(col)) {
                throw new IllegalArgumentException("Unknown or disallowed sortBy column: " + col);
            }
        }

        String displayName = req != null && req.name() != null && !req.name().isBlank()
                ? req.name().trim()
                : "orders-" + rowCount;
        if (displayName.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Snapshot name cannot contain NUL byte");
        }

        return new ValidatedCreateSpec(displayName, rowCount, rowGroupSize, codec, List.copyOf(sortBy));
    }

    private record ValidatedCreateSpec(
            String displayName,
            long rowCount,
            long rowGroupSize,
            ParquetWriteOptions.CompressionCodec codec,
            List<String> sortBy
    ) {
    }

    private SnapshotEntry buildEntry(
            String id,
            String name,
            Path parquetFile,
            String compressionName,
            List<String> sortByColumns,
            long rowCount,
            Instant createdAt,
            String ownerId,
            Instant expiresAt
    ) throws SQLException {
        ParquetFileOverview overview = inspector.inspect(parquetFile);
        List<ColumnMeta> schema = overview.columns();
        Map<String, ColumnMeta> schemaByName = new LinkedHashMap<>();
        List<ApiDtos.ColumnInfo> columnInfos = new ArrayList<>();
        for (ColumnMeta meta : schema) {
            if (!meta.isRootSchema()) {
                schemaByName.put(meta.name(), meta);
                columnInfos.add(ApiDtos.ColumnInfo.from(meta));
            }
        }
        SafeQueryBuilder qb = SafeQueryBuilder.fromSchema(schema);
        ApiDtos.SnapshotSummary summary = new ApiDtos.SnapshotSummary(
                id,
                name,
                rowCount,
                overview.fileSizeBytes(),
                overview.numRowGroups(),
                compressionName,
                overview.compressionRatio(),
                sortByColumns,
                List.copyOf(columnInfos),
                createdAt,
                expiresAt
        );
        return new SnapshotEntry(
                summary,
                parquetFile,
                schema,
                Collections.unmodifiableMap(schemaByName),
                qb,
                ownerId,
                expiresAt
        );
    }

    private static String stripKnownExtension(String filename) {
        String lower = filename.toLowerCase(Locale.ROOT);
        for (String ext : List.of(".parquet", ".xlsx", ".csv")) {
            if (lower.endsWith(ext)) {
                return filename.substring(0, filename.length() - ext.length());
            }
        }
        return filename;
    }

    private synchronized String allocateUniqueId(String displayName) {
        String base = displayName.toLowerCase(Locale.ROOT)
                .replace('ı', 'i')
                .replace('ğ', 'g')
                .replace('ü', 'u')
                .replace('ş', 's')
                .replace('ö', 'o')
                .replace('ç', 'c');
        base = NON_SLUG.matcher(base).replaceAll("-");
        base = base.replaceAll("^-+|-+$", "");
        if (base.isEmpty() || ".".equals(base) || "..".equals(base)) {
            base = "snapshot";
        }
        String candidate = base;
        int suffix = 2;
        while (snapshots.containsKey(candidate)) {
            candidate = base + "-" + (suffix++);
        }
        return candidate;
    }
}
