package com.engine.parquetduckdb.model;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * Immutable summary of a Parquet file (or dataset) combining {@code parquet_file_metadata(...)},
 * {@code parquet_schema(...)}, and {@code parquet_metadata(...)}.
 */
public record ParquetFileOverview(
        Path filePath,
        long fileSizeBytes,
        long numRows,
        long numRowGroups,
        long numColumns,
        String createdBy,
        long formatVersion,
        long totalCompressedBytes,
        long totalUncompressedBytes,
        List<ColumnMeta> columns,
        List<RowGroupStats> rowGroupStats
) {
    public ParquetFileOverview {
        Objects.requireNonNull(filePath, "filePath must not be null");
        columns = columns == null ? List.of() : List.copyOf(columns);
        rowGroupStats = rowGroupStats == null ? List.of() : List.copyOf(rowGroupStats);
    }

    /**
     * Returns overall compression ratio ({@code totalUncompressedBytes / totalCompressedBytes}),
     * falling back to {@code fileSizeBytes} if column-level compressed bytes are zero.
     */
    public double compressionRatio() {
        if (totalCompressedBytes > 0L) {
            return (double) totalUncompressedBytes / (double) totalCompressedBytes;
        }
        if (fileSizeBytes > 0L && totalUncompressedBytes > 0L) {
            return (double) totalUncompressedBytes / (double) fileSizeBytes;
        }
        return 1.0d;
    }
}
