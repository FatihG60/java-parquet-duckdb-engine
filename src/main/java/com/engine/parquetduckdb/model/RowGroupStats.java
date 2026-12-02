package com.engine.parquetduckdb.model;

import java.util.Objects;

/**
 * Immutable per-row-group, per-column statistics extracted from DuckDB's
 * {@code parquet_metadata(...)} table function, including zone-map min/max values,
 * null counts, compression codec, and byte sizes.
 */
public record RowGroupStats(
        String fileName,
        long rowGroupId,
        long rowGroupNumRows,
        long rowGroupNumColumns,
        long rowGroupBytes,
        long columnId,
        String pathInSchema,
        String physicalType,
        String compression,
        String encodings,
        long numValues,
        long totalCompressedSize,
        long totalUncompressedSize,
        Long nullCount,
        Long distinctCount,
        String minValue,
        String maxValue,
        Boolean minIsExact,
        Boolean maxIsExact
) {
    public RowGroupStats {
        Objects.requireNonNull(pathInSchema, "pathInSchema must not be null");
    }

    /**
     * Returns {@code totalUncompressedSize / totalCompressedSize}, or {@code 1.0} if compressed size is zero.
     */
    public double compressionRatio() {
        if (totalCompressedSize <= 0L) {
            return 1.0d;
        }
        return (double) totalUncompressedSize / (double) totalCompressedSize;
    }
}
