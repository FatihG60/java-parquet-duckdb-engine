package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.model.SnapshotManifest;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Manages cached, immutable Parquet snapshots with:
 * <ul>
 *   <li>Deterministic SHA-256 cache keys from {@code (querySql, params, options)}</li>
 *   <li>Lock-free single-flight deduplication via {@link ConcurrentHashMap} + {@link CompletableFuture}</li>
 *   <li>Atomic Parquet and {@code *.manifest.json} commits (Jackson + {@link JavaTimeModule})</li>
 *   <li>TTL-based expiration checks and eviction ({@link #evictExpired()})</li>
 * </ul>
 */
public final class SnapshotLifecycleManager {

    private static final Logger log = LoggerFactory.getLogger(SnapshotLifecycleManager.class);
    private static final String MANIFEST_SUFFIX = ".manifest.json";
    private static final Pattern VALID_CACHE_KEY = Pattern.compile("^[A-Za-z0-9._-]+$");
    private static final HexFormat HEX = HexFormat.of();

    private final Path snapshotDirectory;
    private final DirectSqlParquetWriter directSqlWriter;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final ConcurrentHashMap<String, CompletableFuture<SnapshotManifest>> inFlight = new ConcurrentHashMap<>();

    /**
     * Functional producer callback for custom snapshot materialization (e.g. Appender or Chunked writers).
     */
    @FunctionalInterface
    public interface SnapshotProducer {
        WriteResult produce(Path targetParquetPath) throws SQLException, IOException;
    }

    public SnapshotLifecycleManager(DuckDbConnectionManager connectionManager, Path snapshotDirectory) {
        this(connectionManager, snapshotDirectory, Clock.systemUTC());
    }

    public SnapshotLifecycleManager(DuckDbConnectionManager connectionManager, Path snapshotDirectory, Clock clock) {
        Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.snapshotDirectory = Objects.requireNonNull(snapshotDirectory, "snapshotDirectory must not be null")
                .toAbsolutePath().normalize();
        this.directSqlWriter = new DirectSqlParquetWriter(connectionManager);
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.objectMapper = createObjectMapper();
        try {
            Files.createDirectories(this.snapshotDirectory);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create snapshot directory: " + this.snapshotDirectory, e);
        }
    }

    private static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.enable(SerializationFeature.INDENT_OUTPUT);
        return mapper;
    }

    public Path snapshotDirectory() {
        return snapshotDirectory;
    }

    /**
     * Computes a deterministic lowercase hex SHA-256 cache key from {@code (querySql, params, options)}.
     */
    public static String computeCacheKey(String querySql, List<?> params, ParquetWriteOptions options) {
        if (querySql == null || querySql.isBlank()) {
            throw new IllegalArgumentException("querySql must not be null or blank");
        }
        Objects.requireNonNull(options, "options must not be null");

        MessageDigest md;
        try {
            md = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }

        updateLengthPrefixed(md, "sql", querySql.trim());

        List<?> safeParams = params == null ? List.of() : params;
        updateLengthPrefixed(md, "paramCount", Integer.toString(safeParams.size()));
        for (int i = 0; i < safeParams.size(); i++) {
            updateLengthPrefixed(md, "p" + i, canonicalizeParam(safeParams.get(i)));
        }

        updateLengthPrefixed(md, "compression", options.compression().name());
        updateLengthPrefixed(md, "zstdLevel", options.zstdLevel() == null ? "null" : options.zstdLevel().toString());
        updateLengthPrefixed(md, "rowGroupSize", Long.toString(options.rowGroupSize()));
        updateLengthPrefixed(md, "sortBy", String.join(",", options.sortByColumns()));
        updateLengthPrefixed(md, "partitionBy", String.join(",", options.partitionByColumns()));
        updateLengthPrefixed(md, "chunkFlushSize", Integer.toString(options.chunkFlushSize()));
        updateLengthPrefixed(md, "overwrite", Boolean.toString(options.overwrite()));

        return HEX.formatHex(md.digest());
    }

    private static void updateLengthPrefixed(MessageDigest md, String tag, String value) {
        byte[] tagBytes = tag.getBytes(StandardCharsets.UTF_8);
        byte[] valBytes = value.getBytes(StandardCharsets.UTF_8);
        md.update((tagBytes.length + ":" + tag + "=" + valBytes.length + ":").getBytes(StandardCharsets.UTF_8));
        md.update(valBytes);
        md.update((byte) '\n');
    }

    private static String canonicalizeParam(Object param) {
        if (param == null) {
            return "null";
        }
        if (param instanceof BigDecimal bd) {
            return "dec:" + bd.stripTrailingZeros().toPlainString();
        }
        if (param instanceof byte[] bytes) {
            return "bytes:" + HEX.formatHex(bytes);
        }
        if (param instanceof UUID u) {
            return "uuid:" + u;
        }
        if (param instanceof Boolean b) {
            return "bool:" + b;
        }
        if (param instanceof Byte || param instanceof Short || param instanceof Integer || param instanceof Long) {
            return "int:" + ((Number) param).longValue();
        }
        if (param instanceof Float || param instanceof Double) {
            return "flt:" + Double.toString(((Number) param).doubleValue());
        }
        if (param instanceof String s) {
            return "str:" + s;
        }
        return param.getClass().getName() + ":" + param;
    }

    /**
     * Returns a valid cached snapshot for {@code querySql} or materializes it once via single-flight deduplication.
     */
    public SnapshotManifest getOrCreateSnapshot(String querySql, Duration ttl) throws SQLException {
        return getOrCreateSnapshot(querySql, List.of(), ParquetWriteOptions.defaults(), ttl, Map.of());
    }

    /**
     * Returns a valid cached snapshot for {@code (querySql, params, options)} or materializes it once
     * across concurrent callers using single-flight deduplication.
     */
    public SnapshotManifest getOrCreateSnapshot(
            String querySql,
            List<?> params,
            ParquetWriteOptions options,
            Duration ttl
    ) throws SQLException {
        return getOrCreateSnapshot(querySql, params, options, ttl, Map.of());
    }

    /**
     * Returns a valid cached snapshot for {@code (querySql, params, options)} or materializes it once
     * via {@link DirectSqlParquetWriter} and commits both the Parquet artifact and {@code *.manifest.json} atomically.
     */
    public SnapshotManifest getOrCreateSnapshot(
            String querySql,
            List<?> params,
            ParquetWriteOptions options,
            Duration ttl,
            Map<String, String> metadata
    ) throws SQLException {
        Objects.requireNonNull(options, "options must not be null");
        String cacheKey = computeCacheKey(querySql, params, options);
        String queryHash = SnapshotManifest.sha256Hex(querySql.trim());
        ParquetWriteOptions snapshotWriteOptions = ensureOverwriteEnabled(options);
        return getOrCreateSnapshot(
                cacheKey,
                queryHash,
                snapshotWriteOptions,
                ttl,
                metadata,
                targetPath -> directSqlWriter.writeFromSql(querySql, params, targetPath, snapshotWriteOptions)
        );
    }

    /**
     * Single-flight snapshot acquisition for an explicit {@code cacheKey} and custom {@link SnapshotProducer}.
     */
    public SnapshotManifest getOrCreateSnapshot(
            String cacheKey,
            String queryHash,
            ParquetWriteOptions options,
            Duration ttl,
            Map<String, String> metadata,
            SnapshotProducer producer
    ) throws SQLException {
        validateCacheKey(cacheKey);
        Objects.requireNonNull(queryHash, "queryHash must not be null");
        Objects.requireNonNull(options, "options must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must not be negative: " + ttl);
        }
        Objects.requireNonNull(producer, "producer must not be null");

        // Fast-path cache hit check before entering in-flight map
        Optional<SnapshotManifest> cached = findValidManifest(cacheKey);
        if (cached.isPresent()) {
            return cached.get();
        }

        CompletableFuture<SnapshotManifest> leaderFuture = new CompletableFuture<>();
        CompletableFuture<SnapshotManifest> existingFuture = inFlight.putIfAbsent(cacheKey, leaderFuture);
        if (existingFuture != null) {
            return awaitInFlight(existingFuture);
        }

        try {
            // Double-check after winning leader slot in case a previous leader just finished
            Optional<SnapshotManifest> rechecked = findValidManifest(cacheKey);
            if (rechecked.isPresent()) {
                leaderFuture.complete(rechecked.get());
                return rechecked.get();
            }

            SnapshotManifest built = buildAndCommitSnapshot(cacheKey, queryHash, options, ttl, metadata, producer);
            leaderFuture.complete(built);
            return built;
        } catch (Throwable t) {
            leaderFuture.completeExceptionally(t);
            if (t instanceof SQLException sqlEx) {
                throw sqlEx;
            }
            if (t instanceof IOException ioEx) {
                throw new UncheckedIOException(ioEx);
            }
            if (t instanceof RuntimeException rtEx) {
                throw rtEx;
            }
            if (t instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("Unexpected error building snapshot " + cacheKey, t);
        } finally {
            inFlight.remove(cacheKey, leaderFuture);
        }
    }

    private SnapshotManifest buildAndCommitSnapshot(
            String cacheKey,
            String queryHash,
            ParquetWriteOptions options,
            Duration ttl,
            Map<String, String> metadata,
            SnapshotProducer producer
    ) throws SQLException, IOException {
        Path targetPath = parquetPathFor(cacheKey, !options.partitionByColumns().isEmpty());
        WriteResult writeResult = producer.produce(targetPath);

        Instant createdAt = clock.instant();
        String sha256Checksum = computeArtifactChecksum(targetPath);
        long fileSizeBytes = writeResult.totalBytes() > 0
                ? writeResult.totalBytes()
                : ParquetWriteSupport.computeDirectoryParquetSize(targetPath);

        SnapshotManifest manifest = SnapshotManifest.create(
                cacheKey,
                queryHash,
                targetPath,
                writeResult.rowCount(),
                fileSizeBytes,
                options.compression().duckDbName(),
                createdAt,
                ttl.toSeconds(),
                sha256Checksum,
                metadata == null ? Map.of() : metadata
        );

        writeManifestAtomically(manifest);
        log.debug("Committed snapshot {} (rows={}, bytes={}, ttl={}s)",
                cacheKey, manifest.rowCount(), manifest.fileSizeBytes(), manifest.ttlSeconds());
        return manifest;
    }

    /**
     * Looks up a persisted manifest by {@code cacheKey} and returns it if it exists, is not expired,
     * and its Parquet artifact is present on disk.
     */
    public Optional<SnapshotManifest> findValidManifest(String cacheKey) {
        validateCacheKey(cacheKey);
        Path manifestPath = manifestPathFor(cacheKey);
        if (!Files.exists(manifestPath)) {
            return Optional.empty();
        }
        try {
            SnapshotManifest manifest = objectMapper.readValue(manifestPath.toFile(), SnapshotManifest.class);
            if (manifest.isExpired(clock.instant())) {
                return Optional.empty();
            }
            if (!Files.exists(manifest.parquetFilePath())) {
                return Optional.empty();
            }
            return Optional.of(manifest);
        } catch (IOException e) {
            log.warn("Failed to read snapshot manifest {}: {}", manifestPath, e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * Lists all readable manifests currently persisted in {@link #snapshotDirectory()}.
     */
    public List<SnapshotManifest> listManifests() throws IOException {
        if (!Files.exists(snapshotDirectory)) {
            return List.of();
        }
        List<SnapshotManifest> manifests = new ArrayList<>();
        try (Stream<Path> files = Files.list(snapshotDirectory)) {
            List<Path> manifestPaths = files
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(MANIFEST_SUFFIX))
                    .sorted()
                    .toList();
            for (Path manifestPath : manifestPaths) {
                try {
                    manifests.add(objectMapper.readValue(manifestPath.toFile(), SnapshotManifest.class));
                } catch (IOException e) {
                    log.warn("Skipping unreadable manifest {}: {}", manifestPath, e.getMessage());
                }
            }
        }
        return manifests;
    }

    /**
     * Invalidates and deletes a cached snapshot (both {@code *.manifest.json} and its Parquet artifact).
     *
     * @return {@code true} if either the manifest or Parquet artifact existed and was deleted
     */
    public boolean invalidate(String cacheKey) throws IOException {
        validateCacheKey(cacheKey);
        Path manifestPath = manifestPathFor(cacheKey);
        boolean deleted = false;
        if (Files.exists(manifestPath)) {
            try {
                SnapshotManifest manifest = objectMapper.readValue(manifestPath.toFile(), SnapshotManifest.class);
                Path artifact = manifest.parquetFilePath().toAbsolutePath().normalize();
                if (snapshotDirectory.equals(artifact.getParent())) {
                    deleted |= deleteArtifact(artifact);
                }
            } catch (IOException ignored) {
                // Still clean up manifest and default artifact paths below
            }
            deleted |= Files.deleteIfExists(manifestPath);
        }
        deleted |= deleteArtifact(parquetPathFor(cacheKey, false));
        deleted |= deleteArtifact(parquetPathFor(cacheKey, true));
        return deleted;
    }

    /**
     * Evicts all expired snapshots (and orphaned manifests missing their Parquet data) using the manager's clock.
     *
     * @return number of evicted snapshots
     */
    public int evictExpired() throws IOException {
        return evictExpired(clock.instant());
    }

    /**
     * Evicts all snapshots expired as of {@code now} (or missing their Parquet artifact),
     * skipping any keys currently in-flight.
     *
     * @return number of evicted snapshots
     */
    public int evictExpired(Instant now) throws IOException {
        Objects.requireNonNull(now, "now must not be null");
        if (!Files.exists(snapshotDirectory)) {
            return 0;
        }

        int evictedCount = 0;
        try (Stream<Path> files = Files.list(snapshotDirectory)) {
            List<Path> manifestFiles = files
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(MANIFEST_SUFFIX))
                    .toList();

            for (Path manifestPath : manifestFiles) {
                String fileName = manifestPath.getFileName().toString();
                String keyFromName = fileName.substring(0, fileName.length() - MANIFEST_SUFFIX.length());
                if (inFlight.containsKey(keyFromName)) {
                    continue;
                }

                try {
                    SnapshotManifest manifest = objectMapper.readValue(manifestPath.toFile(), SnapshotManifest.class);
                    if (inFlight.containsKey(manifest.cacheKey())) {
                        continue;
                    }
                    Path artifact = manifest.parquetFilePath().toAbsolutePath().normalize();
                    boolean missingData = !Files.exists(artifact);
                    if (manifest.isExpired(now) || missingData) {
                        if (snapshotDirectory.equals(artifact.getParent())) {
                            deleteArtifact(artifact);
                        }
                        Files.deleteIfExists(manifestPath);
                        evictedCount++;
                        log.debug("Evicted {} snapshot {} (expired={}, missingData={})",
                                manifest.isExpired(now) ? "expired" : "orphaned",
                                manifest.cacheKey(), manifest.isExpired(now), missingData);
                    }
                } catch (IOException e) {
                    log.warn("Evicting corrupt manifest {}: {}", manifestPath, e.getMessage());
                    Files.deleteIfExists(manifestPath);
                    evictedCount++;
                }
            }
        }
        return evictedCount;
    }

    /**
     * Returns the number of snapshot builds currently in flight.
     */
    public int inFlightCount() {
        return inFlight.size();
    }

    /**
     * Validates that {@code cacheKey} is a safe single-segment filename token with no path separators or traversal.
     */
    public static String validateCacheKey(String cacheKey) {
        if (cacheKey == null || cacheKey.isBlank()
                || ".".equals(cacheKey) || "..".equals(cacheKey)
                || !VALID_CACHE_KEY.matcher(cacheKey).matches()) {
            throw new IllegalArgumentException(
                    "Invalid cacheKey (must match ^[A-Za-z0-9._-]+$ without traversal): " + cacheKey);
        }
        return cacheKey;
    }

    private Path resolveSnapshotChild(String fileName) {
        Path resolved = snapshotDirectory.resolve(fileName).normalize();
        if (!snapshotDirectory.equals(resolved.getParent())) {
            throw new IllegalArgumentException("Resolved snapshot path escapes snapshotDirectory: " + fileName);
        }
        return resolved;
    }

    private Path manifestPathFor(String cacheKey) {
        validateCacheKey(cacheKey);
        return resolveSnapshotChild(cacheKey + MANIFEST_SUFFIX);
    }

    private Path parquetPathFor(String cacheKey, boolean partitioned) {
        validateCacheKey(cacheKey);
        return partitioned
                ? resolveSnapshotChild(cacheKey + ".parquet.d")
                : resolveSnapshotChild(cacheKey + ".parquet");
    }

    private void writeManifestAtomically(SnapshotManifest manifest) throws IOException {
        Path manifestPath = manifestPathFor(manifest.cacheKey());
        Path tempManifest = ParquetWriteSupport.createTempSiblingFile(manifestPath, ".tmp");
        boolean moved = false;
        try {
            objectMapper.writeValue(tempManifest.toFile(), manifest);
            ParquetWriteSupport.atomicMove(tempManifest, manifestPath, true);
            moved = true;
        } finally {
            if (!moved) {
                ParquetWriteSupport.deleteIfExistsQuietly(tempManifest);
            }
        }
    }

    private static String computeArtifactChecksum(Path artifactPath) throws IOException {
        if (Files.isRegularFile(artifactPath)) {
            return SnapshotManifest.sha256File(artifactPath);
        }
        List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(artifactPath);
        StringBuilder manifestHashInput = new StringBuilder();
        for (Path part : partFiles) {
            Path rel = artifactPath.relativize(part);
            manifestHashInput.append(rel.toString().replace('\\', '/'))
                    .append('|')
                    .append(Files.size(part))
                    .append('|')
                    .append(SnapshotManifest.sha256File(part))
                    .append('\n');
        }
        return SnapshotManifest.sha256Hex(manifestHashInput.toString());
    }

    private static boolean deleteArtifact(Path artifactPath) throws IOException {
        if (artifactPath == null || !Files.exists(artifactPath)) {
            return false;
        }
        if (Files.isDirectory(artifactPath)) {
            ParquetWriteSupport.deleteRecursivelyQuietly(artifactPath);
            return !Files.exists(artifactPath);
        }
        return Files.deleteIfExists(artifactPath);
    }

    private static ParquetWriteOptions ensureOverwriteEnabled(ParquetWriteOptions options) {
        if (options.overwrite()) {
            return options;
        }
        return new ParquetWriteOptions(
                options.compression(),
                options.zstdLevel(),
                options.rowGroupSize(),
                options.sortByColumns(),
                options.partitionByColumns(),
                options.chunkFlushSize(),
                true
        );
    }

    private static SnapshotManifest awaitInFlight(CompletableFuture<SnapshotManifest> future) throws SQLException {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while waiting for in-flight snapshot build", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof SQLException sqlEx) {
                throw sqlEx;
            }
            if (cause instanceof RuntimeException rtEx) {
                throw rtEx;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new SQLException("Snapshot build failed on leader thread", cause);
        }
    }
}
