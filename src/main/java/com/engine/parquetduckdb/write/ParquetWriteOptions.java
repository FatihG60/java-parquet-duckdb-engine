package com.engine.parquetduckdb.write;

import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable write configuration shared across all DuckDB-backed Parquet writers.
 */
public record ParquetWriteOptions(
        CompressionCodec compression,
        Integer zstdLevel,
        long rowGroupSize,
        List<String> sortByColumns,
        List<String> partitionByColumns,
        int chunkFlushSize,
        boolean overwrite
) {
    public static final CompressionCodec DEFAULT_COMPRESSION = CompressionCodec.ZSTD;
    public static final int DEFAULT_ZSTD_LEVEL = 3;
    public static final long DEFAULT_ROW_GROUP_SIZE = 250_000L;
    public static final int DEFAULT_CHUNK_FLUSH_SIZE = 100_000;
    public static final boolean DEFAULT_OVERWRITE = true;

    private static final Pattern VALID_IDENTIFIER = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    /**
     * Supported Parquet compression codecs in DuckDB.
     */
    public enum CompressionCodec {
        ZSTD("ZSTD"),
        SNAPPY("SNAPPY"),
        LZ4("LZ4"),
        GZIP("GZIP"),
        UNCOMPRESSED("UNCOMPRESSED");

        private final String duckDbName;

        CompressionCodec(String duckDbName) {
            this.duckDbName = duckDbName;
        }

        public String duckDbName() {
            return duckDbName;
        }
    }

    public ParquetWriteOptions {
        compression = compression == null ? DEFAULT_COMPRESSION : compression;
        if (zstdLevel != null && (zstdLevel < 1 || zstdLevel > 22)) {
            throw new IllegalArgumentException("zstdLevel must be between 1 and 22, got: " + zstdLevel);
        }
        if (rowGroupSize <= 0) {
            throw new IllegalArgumentException("rowGroupSize must be > 0, got: " + rowGroupSize);
        }
        if (chunkFlushSize <= 0) {
            throw new IllegalArgumentException("chunkFlushSize must be > 0, got: " + chunkFlushSize);
        }
        sortByColumns = sanitizeIdentifiers("sortByColumns", sortByColumns);
        partitionByColumns = sanitizeIdentifiers("partitionByColumns", partitionByColumns);
    }

    /**
     * Returns default write options: ZSTD (level 3), rowGroupSize=250_000, chunkFlushSize=100_000, overwrite=true.
     */
    public static ParquetWriteOptions defaults() {
        return builder().build();
    }

    /**
     * Creates a new fluent {@link Builder} initialized with production defaults.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Validates a column identifier against {@code ^[A-Za-z_][A-Za-z0-9_]*$} to prevent SQL injection.
     */
    public static String validateIdentifier(String identifier) {
        if (identifier == null || !VALID_IDENTIFIER.matcher(identifier).matches()) {
            throw new IllegalArgumentException("Invalid SQL column identifier: " + identifier);
        }
        return identifier;
    }

    private static List<String> sanitizeIdentifiers(String field, List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        return raw.stream()
                .map(col -> {
                    if (col == null) {
                        throw new IllegalArgumentException(field + " cannot contain null elements");
                    }
                    return validateIdentifier(col.trim());
                })
                .toList();
    }

    /**
     * Fluent builder for {@link ParquetWriteOptions}.
     */
    public static final class Builder {
        private CompressionCodec compression = DEFAULT_COMPRESSION;
        private Integer zstdLevel = DEFAULT_ZSTD_LEVEL;
        private long rowGroupSize = DEFAULT_ROW_GROUP_SIZE;
        private List<String> sortByColumns = List.of();
        private List<String> partitionByColumns = List.of();
        private int chunkFlushSize = DEFAULT_CHUNK_FLUSH_SIZE;
        private boolean overwrite = DEFAULT_OVERWRITE;

        private Builder() {
        }

        public Builder compression(CompressionCodec compression) {
            this.compression = Objects.requireNonNull(compression, "compression must not be null");
            return this;
        }

        public Builder zstdLevel(Integer zstdLevel) {
            this.zstdLevel = zstdLevel;
            return this;
        }

        public Builder rowGroupSize(long rowGroupSize) {
            this.rowGroupSize = rowGroupSize;
            return this;
        }

        public Builder sortByColumns(List<String> sortByColumns) {
            this.sortByColumns = sortByColumns == null ? List.of() : List.copyOf(sortByColumns);
            return this;
        }

        public Builder sortByColumns(String... sortByColumns) {
            this.sortByColumns = sortByColumns == null ? List.of() : List.of(sortByColumns);
            return this;
        }

        public Builder partitionByColumns(List<String> partitionByColumns) {
            this.partitionByColumns = partitionByColumns == null ? List.of() : List.copyOf(partitionByColumns);
            return this;
        }

        public Builder partitionByColumns(String... partitionByColumns) {
            this.partitionByColumns = partitionByColumns == null ? List.of() : List.of(partitionByColumns);
            return this;
        }

        public Builder chunkFlushSize(int chunkFlushSize) {
            this.chunkFlushSize = chunkFlushSize;
            return this;
        }

        public Builder overwrite(boolean overwrite) {
            this.overwrite = overwrite;
            return this;
        }

        public ParquetWriteOptions build() {
            return new ParquetWriteOptions(
                    compression,
                    zstdLevel,
                    rowGroupSize,
                    sortByColumns,
                    partitionByColumns,
                    chunkFlushSize,
                    overwrite
            );
        }
    }
}
