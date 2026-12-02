package com.engine.parquetduckdb.model;

import java.util.Objects;

/**
 * Immutable column metadata extracted from DuckDB's {@code parquet_schema(...)} table function.
 */
public record ColumnMeta(
        String fileName,
        String name,
        String physicalType,
        String repetitionType,
        long numChildren,
        String convertedType,
        String logicalType,
        String duckDbType,
        Long scale,
        Long precision,
        Long fieldId,
        Long columnId
) {
    public ColumnMeta {
        Objects.requireNonNull(name, "name must not be null");
    }

    /**
     * Returns {@code true} if this entry represents the Parquet root schema node ({@code duckdb_schema}).
     */
    public boolean isRootSchema() {
        return numChildren > 0 && (physicalType == null || physicalType.isBlank());
    }

    /**
     * Returns {@code true} if the column allows NULL values according to {@code repetitionType}.
     */
    public boolean isNullable() {
        return "OPTIONAL".equalsIgnoreCase(repetitionType);
    }
}
