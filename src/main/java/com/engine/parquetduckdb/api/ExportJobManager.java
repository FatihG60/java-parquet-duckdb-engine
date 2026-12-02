package com.engine.parquetduckdb.api;

import com.engine.parquetduckdb.export.ExportResult;
import com.engine.parquetduckdb.export.StreamingParquetExporter;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.SortSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Virtual-thread asynchronous export job manager producing downloadable export files
 * with lifecycle states {@code PENDING -> RUNNING -> READY | FAILED}, owner isolation,
 * and automatic TTL expiration cleanup.
 */
public final class ExportJobManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ExportJobManager.class);

    public static final class JobNotFoundException extends RuntimeException {
        public JobNotFoundException(String jobId) {
            super("Unknown export job: " + jobId);
        }
    }

    public static final class JobNotReadyException extends RuntimeException {
        public JobNotReadyException(String message) {
            super(message);
        }
    }

    public static final class JobAccessDeniedException extends RuntimeException {
        public JobAccessDeniedException(String jobId) {
            super("Access denied for export job: " + jobId);
        }
    }

    public static final class JobHandle {
        private final AtomicReference<ApiDtos.ExportJobStatus> status;
        private final Path filePath;
        private final String contentType;
        private final String ownerId;

        JobHandle(ApiDtos.ExportJobStatus initial, Path filePath, String contentType, String ownerId) {
            this.status = new AtomicReference<>(initial);
            this.filePath = filePath;
            this.contentType = contentType;
            this.ownerId = ownerId;
        }

        public ApiDtos.ExportJobStatus status() {
            return status.get();
        }

        public Path filePath() {
            return filePath;
        }

        public String contentType() {
            return contentType;
        }

        public String ownerId() {
            return ownerId;
        }

        public boolean isExpired(Instant now) {
            ApiDtos.ExportJobStatus cur = status.get();
            if (cur.expiresAt() == null) {
                return false;
            }
            if (!"READY".equals(cur.status()) && !"FAILED".equals(cur.status())) {
                return false;
            }
            return !now.isBefore(cur.expiresAt());
        }

        public boolean isAccessibleBy(String requesterOwner, boolean enforceIsolation) {
            if (!enforceIsolation || ownerId == null) {
                return true;
            }
            return ownerId.equals(requesterOwner);
        }

        void update(ApiDtos.ExportJobStatus next) {
            status.set(next);
        }
    }

    private final StreamingParquetExporter exporter;
    private final Path exportDir;
    private final Duration defaultExportTtl;
    private final ExecutorService executor;
    private final ConcurrentHashMap<String, JobHandle> jobs = new ConcurrentHashMap<>();

    public ExportJobManager(StreamingParquetExporter exporter, Path exportDir) throws IOException {
        this(exporter, exportDir, ApiSecurityConfig.DEFAULT_EXPORT_TTL);
    }

    public ExportJobManager(StreamingParquetExporter exporter, Path exportDir, Duration defaultExportTtl)
            throws IOException {
        this.exporter = Objects.requireNonNull(exporter, "exporter must not be null");
        this.exportDir = Objects.requireNonNull(exportDir, "exportDir must not be null")
                .toAbsolutePath().normalize();
        this.defaultExportTtl = defaultExportTtl == null
                ? ApiSecurityConfig.DEFAULT_EXPORT_TTL
                : defaultExportTtl;
        Files.createDirectories(this.exportDir);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    public ApiDtos.ExportJobStatus submitJob(
            SnapshotRegistry.SnapshotEntry snapshot,
            ApiDtos.ResolvedExportSpec resolved,
            List<String> columns,
            FilterNode effectiveFilter,
            List<SortSpec> sorts
    ) {
        return submitJob(snapshot, resolved, columns, effectiveFilter, sorts, null, defaultExportTtl);
    }

    public ApiDtos.ExportJobStatus submitJob(
            SnapshotRegistry.SnapshotEntry snapshot,
            ApiDtos.ResolvedExportSpec resolved,
            List<String> columns,
            FilterNode effectiveFilter,
            List<SortSpec> sorts,
            String ownerId,
            Duration ttlOverride
    ) {
        String jobId = UUID.randomUUID().toString();
        String downloadUrl = "/api/exports/" + jobId + "/download";
        Instant createdAt = Instant.now();
        Duration effectiveTtl = ttlOverride != null ? ttlOverride : defaultExportTtl;
        Instant expiresAt = (effectiveTtl != null && !effectiveTtl.isZero() && !effectiveTtl.isNegative())
                ? createdAt.plus(effectiveTtl)
                : null;
        Path targetFile = exportDir.resolve(jobId + "_" + resolved.filename());

        ApiDtos.ExportJobStatus initial = new ApiDtos.ExportJobStatus(
                jobId,
                snapshot.summary().id(),
                resolved.apiFormat(),
                resolved.filename(),
                "PENDING",
                0L,
                0L,
                0L,
                null,
                downloadUrl,
                createdAt,
                expiresAt
        );
        JobHandle handle = new JobHandle(initial, targetFile, resolved.contentType(), ownerId);
        jobs.put(jobId, handle);

        executor.submit(() -> runJob(handle, snapshot.parquetPath(), columns, effectiveFilter, sorts, resolved));
        return initial;
    }

    private void runJob(
            JobHandle handle,
            Path sourceParquetPath,
            List<String> columns,
            FilterNode effectiveFilter,
            List<SortSpec> sorts,
            ApiDtos.ResolvedExportSpec resolved
    ) {
        ApiDtos.ExportJobStatus cur = handle.status();
        handle.update(new ApiDtos.ExportJobStatus(
                cur.jobId(),
                cur.snapshotId(),
                cur.format(),
                cur.filename(),
                "RUNNING",
                0L,
                0L,
                0L,
                null,
                cur.downloadUrl(),
                cur.createdAt(),
                cur.expiresAt()
        ));

        try {
            ExportResult res = exporter.exportToFile(
                    sourceParquetPath,
                    columns,
                    effectiveFilter,
                    sorts,
                    resolved.options(),
                    handle.filePath()
            );
            handle.update(new ApiDtos.ExportJobStatus(
                    cur.jobId(),
                    cur.snapshotId(),
                    cur.format(),
                    cur.filename(),
                    "READY",
                    res.rowCount(),
                    res.bytesWritten(),
                    res.elapsedMs(),
                    null,
                    cur.downloadUrl(),
                    cur.createdAt(),
                    cur.expiresAt()
            ));
        } catch (Exception e) {
            log.warn("Async export job {} failed: {}", cur.jobId(), e.getMessage());
            try {
                Files.deleteIfExists(handle.filePath());
            } catch (IOException ignored) {
            }
            handle.update(new ApiDtos.ExportJobStatus(
                    cur.jobId(),
                    cur.snapshotId(),
                    cur.format(),
                    cur.filename(),
                    "FAILED",
                    0L,
                    0L,
                    0L,
                    e.getMessage(),
                    cur.downloadUrl(),
                    cur.createdAt(),
                    cur.expiresAt()
            ));
        }
    }

    public List<ApiDtos.ExportJobStatus> listJobs() {
        return listJobs(null, false);
    }

    public List<ApiDtos.ExportJobStatus> listJobs(String requesterOwner, boolean enforceIsolation) {
        Instant now = Instant.now();
        return jobs.values().stream()
                .filter(h -> !h.isExpired(now) && h.isAccessibleBy(requesterOwner, enforceIsolation))
                .map(JobHandle::status)
                .sorted(Comparator.comparing(ApiDtos.ExportJobStatus::createdAt).reversed())
                .toList();
    }

    public Optional<JobHandle> getJob(String jobId) {
        if (jobId == null || jobId.isBlank()) {
            return Optional.empty();
        }
        JobHandle handle = jobs.get(jobId);
        if (handle != null && handle.isExpired(Instant.now())) {
            evictSingleJob(jobId, handle);
            return Optional.empty();
        }
        return Optional.ofNullable(handle);
    }

    public JobHandle getRequiredJob(String jobId) {
        return getJob(jobId).orElseThrow(() -> new JobNotFoundException(jobId));
    }

    public JobHandle getRequiredJob(String jobId, String requesterOwner, boolean enforceIsolation) {
        JobHandle handle = getRequiredJob(jobId);
        if (!handle.isAccessibleBy(requesterOwner, enforceIsolation)) {
            throw new JobAccessDeniedException(jobId);
        }
        return handle;
    }

    public int evictExpired() {
        return evictExpired(Instant.now());
    }

    public int evictExpired(Instant now) {
        Objects.requireNonNull(now, "now must not be null");
        int evicted = 0;
        for (Map.Entry<String, JobHandle> entry : jobs.entrySet()) {
            if (entry.getValue().isExpired(now)) {
                if (evictSingleJob(entry.getKey(), entry.getValue())) {
                    evicted++;
                }
            }
        }
        return evicted;
    }

    private boolean evictSingleJob(String jobId, JobHandle expected) {
        if (jobs.remove(jobId, expected)) {
            try {
                Files.deleteIfExists(expected.filePath());
            } catch (IOException ignored) {
            }
            return true;
        }
        return false;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
