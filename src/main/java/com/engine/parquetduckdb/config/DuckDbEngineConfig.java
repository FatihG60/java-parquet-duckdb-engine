package com.engine.parquetduckdb.config;

import java.nio.file.Path;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable configuration for the DuckDB Parquet engine and its root connection.
 * Includes safe Windows path normalization and SQL literal escaping helpers.
 */
public record DuckDbEngineConfig(
        int threads,
        String memoryLimit,
        Path tempDirectory,
        String maxTempDirectorySize,
        boolean preserveInsertionOrder,
        boolean enableObjectCache,
        boolean parquetMetadataCache,
        String databaseUrl
) {
    public static final int DEFAULT_THREADS = Math.max(1, Runtime.getRuntime().availableProcessors());
    public static final String DEFAULT_MEMORY_LIMIT = "2GB";
    public static final String DEFAULT_DATABASE_URL = "jdbc:duckdb:";

    private static final Pattern MEMORY_SIZE_PATTERN =
            Pattern.compile("^\\d+(\\.\\d+)?\\s*(B|KB|MB|GB|TB|KIB|MIB|GIB|TIB)$", Pattern.CASE_INSENSITIVE);

    public DuckDbEngineConfig {
        if (threads < 1) {
            throw new IllegalArgumentException("threads must be >= 1, got: " + threads);
        }
        if (memoryLimit != null) {
            memoryLimit = memoryLimit.trim();
            if (memoryLimit.isEmpty()) {
                memoryLimit = null;
            } else {
                validateSizeSpec("memoryLimit", memoryLimit);
            }
        }
        if (maxTempDirectorySize != null) {
            maxTempDirectorySize = maxTempDirectorySize.trim();
            if (maxTempDirectorySize.isEmpty()) {
                maxTempDirectorySize = null;
            } else {
                validateSizeSpec("maxTempDirectorySize", maxTempDirectorySize);
            }
        }
        if (tempDirectory != null) {
            tempDirectory = tempDirectory.toAbsolutePath().normalize();
        }
        if (databaseUrl == null || databaseUrl.isBlank()) {
            databaseUrl = DEFAULT_DATABASE_URL;
        }
    }

    /**
     * Returns a configuration with sensible production defaults for parallel Parquet processing.
     */
    public static DuckDbEngineConfig defaults() {
        return builder().build();
    }

    /**
     * Creates a new fluent {@link Builder} initialized with default values.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Converts a filesystem path into a DuckDB-safe SQL path string:
     * resolves to an absolute normalized path, replaces {@code \} with {@code /},
     * and escapes single quotes {@code '} to {@code ''}.
     *
     * @param path path to convert (must not be null)
     * @return unquoted SQL-safe forward-slash path
     */
    public static String toDuckDbSqlPath(Path path) {
        Objects.requireNonNull(path, "path must not be null");
        String normalized = path.toAbsolutePath().normalize().toString().replace('\\', '/');
        return escapeSqlStringContent(normalized);
    }

    /**
     * Converts a raw path or glob pattern string (for example {@code dir/**\/*.parquet})
     * into a DuckDB-safe SQL path string with forward slashes and escaped single quotes.
     *
     * @param pathOrGlob non-blank path or glob string
     * @return unquoted SQL-safe forward-slash path or glob
     */
    public static String toDuckDbSqlPath(String pathOrGlob) {
        if (pathOrGlob == null || pathOrGlob.isBlank()) {
            throw new IllegalArgumentException("pathOrGlob must not be null or blank");
        }
        return escapeSqlStringContent(pathOrGlob.replace('\\', '/'));
    }

    /**
     * Escapes single quotes inside a SQL string literal without wrapping quotes.
     */
    public static String escapeSqlStringContent(String value) {
        Objects.requireNonNull(value, "value must not be null");
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("SQL string cannot contain NUL byte");
        }
        return value.replace("'", "''");
    }

    /**
     * Wraps a string value as a single-quoted DuckDB SQL literal with {@code '} escaped to {@code ''}.
     */
    public static String toDuckDbSqlLiteral(String value) {
        return "'" + escapeSqlStringContent(value) + "'";
    }

    /**
     * Wraps a {@link Path} as a single-quoted DuckDB SQL string literal.
     */
    public static String toDuckDbSqlPathLiteral(Path path) {
        return "'" + toDuckDbSqlPath(path) + "'";
    }

    private static void validateSizeSpec(String field, String value) {
        if (!MEMORY_SIZE_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    field + " must match <number>[B|KB|MB|GB|TB|KiB|MiB|GiB|TiB], got: " + value);
        }
    }

    /**
     * Mutable builder for {@link DuckDbEngineConfig}.
     */
    public static final class Builder {
        private int threads = DEFAULT_THREADS;
        private String memoryLimit = DEFAULT_MEMORY_LIMIT;
        private Path tempDirectory = null;
        private String maxTempDirectorySize = null;
        private boolean preserveInsertionOrder = false;
        private boolean enableObjectCache = true;
        private boolean parquetMetadataCache = true;
        private String databaseUrl = DEFAULT_DATABASE_URL;

        private Builder() {
        }

        public Builder threads(int threads) {
            this.threads = threads;
            return this;
        }

        public Builder memoryLimit(String memoryLimit) {
            this.memoryLimit = memoryLimit;
            return this;
        }

        public Builder tempDirectory(Path tempDirectory) {
            this.tempDirectory = tempDirectory;
            return this;
        }

        public Builder maxTempDirectorySize(String maxTempDirectorySize) {
            this.maxTempDirectorySize = maxTempDirectorySize;
            return this;
        }

        public Builder preserveInsertionOrder(boolean preserveInsertionOrder) {
            this.preserveInsertionOrder = preserveInsertionOrder;
            return this;
        }

        public Builder enableObjectCache(boolean enableObjectCache) {
            this.enableObjectCache = enableObjectCache;
            return this;
        }

        public Builder parquetMetadataCache(boolean parquetMetadataCache) {
            this.parquetMetadataCache = parquetMetadataCache;
            return this;
        }

        public Builder databaseUrl(String databaseUrl) {
            this.databaseUrl = databaseUrl;
            return this;
        }

        public DuckDbEngineConfig build() {
            return new DuckDbEngineConfig(
                    threads,
                    memoryLimit,
                    tempDirectory,
                    maxTempDirectorySize,
                    preserveInsertionOrder,
                    enableObjectCache,
                    parquetMetadataCache,
                    databaseUrl
            );
        }
    }
}
