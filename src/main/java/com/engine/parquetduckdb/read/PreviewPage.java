package com.engine.parquetduckdb.read;

import com.engine.parquetduckdb.query.PageRequest;

import java.util.List;
import java.util.Objects;

/**
 * Immutable Top-N query preview page returned by {@link ParquetPreviewReader}.
 *
 * @param rows                materialized page rows (at most requested {@code limit})
 * @param nextCursor          keyset cursor pointing to the last row if more rows exist, else {@code null}
 * @param totalUnfilteredRows total row count read in &lt;1 ms from Parquet footer metadata
 * @param totalFilteredRows   optional total filtered row count when requested, else {@code null}
 * @param elapsedMs           total wall time for the preview query in milliseconds
 * @param columns             ordered column names in each projected row
 */
public record PreviewPage<T>(
        List<T> rows,
        PageRequest.KeysetCursor nextCursor,
        long totalUnfilteredRows,
        Long totalFilteredRows,
        long elapsedMs,
        List<String> columns
) {
    public PreviewPage {
        rows = rows == null ? List.of() : List.copyOf(rows);
        columns = columns == null ? List.of() : List.copyOf(columns);
        if (totalUnfilteredRows < 0) {
            throw new IllegalArgumentException("totalUnfilteredRows must be >= 0");
        }
        if (elapsedMs < 0) {
            throw new IllegalArgumentException("elapsedMs must be >= 0");
        }
    }

    public boolean hasNext() {
        return nextCursor != null;
    }

    public int size() {
        return rows.size();
    }

    public boolean isEmpty() {
        return rows.isEmpty();
    }
}
