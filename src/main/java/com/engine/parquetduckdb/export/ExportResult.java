package com.engine.parquetduckdb.export;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Immutable summary returned after completing a file or stream export.
 *
 * @param outputFile   destination file path, or {@code null} when exported directly to an {@link java.io.OutputStream}
 * @param format       format produced
 * @param rowCount     total data rows exported
 * @param bytesWritten total bytes written to disk or stream
 * @param elapsedMs    elapsed wall time in milliseconds
 */
public record ExportResult(
        Path outputFile,
        ExportFormat format,
        long rowCount,
        long bytesWritten,
        long elapsedMs
) {
    public ExportResult {
        Objects.requireNonNull(format, "format must not be null");
        if (rowCount < 0) {
            throw new IllegalArgumentException("rowCount must be >= 0");
        }
        if (bytesWritten < 0) {
            throw new IllegalArgumentException("bytesWritten must be >= 0");
        }
        if (elapsedMs < 0) {
            throw new IllegalArgumentException("elapsedMs must be >= 0");
        }
    }
}
