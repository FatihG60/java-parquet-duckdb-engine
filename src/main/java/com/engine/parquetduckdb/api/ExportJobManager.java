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
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Virtual-thread asynchronous export job manager producing downloadable export files
 * with lifecycle states {@code PENDING -> RUNNING -> READY | FAILED}.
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

    public static final class JobHandle {
        private final AtomicReference<ApiDtos.ExportJobStatus> status;
        private final Path filePath;
        private final String contentType;

        JobHandle(ApiDtos.ExportJobStatus initial, Path filePath, String contentType) {
            this.status = new AtomicReference<>(initial);
            this.filePath = filePath;
            this.contentType = contentType;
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

        void update(ApiDtos.ExportJobStatus next) {
            status.set(next);
        }
    }

    private final StreamingParquetExporter exporter;
    private final Path exportDir;
    private final ExecutorService executor;
    private final ConcurrentHashMap<String, JobHandle> jobs = new ConcurrentHashMap<>();

    public ExportJobManager(StreamingParquetExporter exporter, Path exportDir) throws IOException {
        this.exporter = Objects.requireNonNull(exporter, "exporter must not be null");
        this.exportDir = Objects.requireNonNull(exportDir, "exportDir must not be null")
                .toAbsolutePath().normalize();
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
        String jobId = UUID.randomUUID().toString();
        String downloadUrl = "/api/exports/" + jobId + "/download";
        Instant createdAt = Instant.now();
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
                createdAt
        );
        JobHandle handle = new JobHandle(initial, targetFile, resolved.contentType());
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
                cur.createdAt()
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
                    cur.createdAt()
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
                    cur.createdAt()
            ));
        }
    }

    public List<ApiDtos.ExportJobStatus> listJobs() {
        return jobs.values().stream()
                .map(JobHandle::status)
                .sorted(Comparator.comparing(ApiDtos.ExportJobStatus::createdAt).reversed())
                .toList();
    }

    public Optional<JobHandle> getJob(String jobId) {
        if (jobId == null || jobId.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(jobs.get(jobId));
    }

    public JobHandle getRequiredJob(String jobId) {
        return getJob(jobId).orElseThrow(() -> new JobNotFoundException(jobId));
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
