package com.engine.parquetduckdb.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable manifest describing a cached/committed Parquet snapshot, including
 * deterministic SHA-256 identity, file integrity hash, and TTL expiration metadata.
 * Serialized to {@code *.manifest.json} via Jackson with {@code JavaTimeModule}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record SnapshotManifest(
        String cacheKey,
        String queryHash,
        String parquetPath,
        long rowCount,
        long fileSizeBytes,
        String compression,
        Instant createdAt,
        Instant expiresAt,
        long ttlSeconds,
        String sha256Checksum,
        Map<String, String> metadata
) {
    private static final HexFormat HEX = HexFormat.of();

    public SnapshotManifest {
        Objects.requireNonNull(cacheKey, "cacheKey must not be null");
        Objects.requireNonNull(queryHash, "queryHash must not be null");
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(sha256Checksum, "sha256Checksum must not be null");
        if (ttlSeconds < 0) {
            throw new IllegalArgumentException("ttlSeconds must be >= 0, got: " + ttlSeconds);
        }
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    /**
     * Convenience factory accepting a {@link Path} and computing {@code expiresAt} from {@code createdAt + ttlSeconds}.
     */
    public static SnapshotManifest create(
            String cacheKey,
            String queryHash,
            Path parquetPath,
            long rowCount,
            long fileSizeBytes,
            String compression,
            Instant createdAt,
            long ttlSeconds,
            String sha256Checksum,
            Map<String, String> metadata
    ) {
        Objects.requireNonNull(parquetPath, "parquetPath must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Instant expiresAt = createdAt.plusSeconds(ttlSeconds);
        return new SnapshotManifest(
                cacheKey,
                queryHash,
                parquetPath.toAbsolutePath().normalize().toString(),
                rowCount,
                fileSizeBytes,
                compression,
                createdAt,
                expiresAt,
                ttlSeconds,
                sha256Checksum,
                metadata
        );
    }

    /**
     * Resolves {@link #parquetPath()} as a {@link Path}.
     */
    @JsonIgnore
    public Path parquetFilePath() {
        return Path.of(parquetPath);
    }

    /**
     * Returns {@code true} if this snapshot has reached or passed {@link #expiresAt()} at {@code now}.
     */
    @JsonIgnore
    public boolean isExpired(Instant now) {
        Objects.requireNonNull(now, "now must not be null");
        return expiresAt != null && !now.isBefore(expiresAt);
    }

    /**
     * Returns {@code true} if this snapshot is expired as of {@link Instant#now()}.
     */
    @JsonIgnore
    public boolean isExpired() {
        return isExpired(Instant.now());
    }

    /**
     * Computes lowercase hex SHA-256 digest of a UTF-8 string.
     */
    public static String sha256Hex(String input) {
        Objects.requireNonNull(input, "input must not be null");
        return sha256Hex(input.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Computes lowercase hex SHA-256 digest of a byte array.
     */
    public static String sha256Hex(byte[] input) {
        Objects.requireNonNull(input, "input must not be null");
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HEX.formatHex(md.digest(input));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    /**
     * Streams a file and computes its lowercase hex SHA-256 checksum using bounded buffer RAM.
     */
    public static String sha256File(Path file) throws IOException {
        Objects.requireNonNull(file, "file must not be null");
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[64 * 1024];
            try (InputStream in = Files.newInputStream(file)) {
                int read;
                while ((read = in.read(buf)) != -1) {
                    md.update(buf, 0, read);
                }
            }
            return HEX.formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }
}
