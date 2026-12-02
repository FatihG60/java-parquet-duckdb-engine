package com.engine.parquetduckdb.query;

/**
 * Supported filter comparison operators for Parquet/DuckDB queries.
 */
public enum FilterOp {
    EQ,
    NEQ,
    GT,
    GTE,
    LT,
    LTE,
    BETWEEN,
    IN,
    NOT_IN,
    CONTAINS,
    STARTS_WITH,
    IS_NULL,
    IS_NOT_NULL
}
