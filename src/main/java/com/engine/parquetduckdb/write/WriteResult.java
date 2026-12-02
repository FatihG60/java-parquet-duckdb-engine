package com.engine.parquetduckdb.write;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * Immutable summary returned by Parquet write operations.
 */
public record WriteResult(
        Path outputPath,
        List<Path> partFiles,
        long rowCount,
        long totalBytes,
        long elapsedMs,
        ParquetWriteOptions.CompressionCodec compression
) {
    public WriteResult {
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        partFiles = partFiles == null ? List.of() : List.copyOf(partFiles);
        Objects.requireNonNull(compression, "compression must not be null");
    }

    /**
     * Returns write throughput in rows per second.
     */
    public double rowsPerSecond() {
        if (elapsedMs <= 0) {
            return rowCount;
        }
        return (rowCount * 1000.0) / elapsedMs;
    }
}
