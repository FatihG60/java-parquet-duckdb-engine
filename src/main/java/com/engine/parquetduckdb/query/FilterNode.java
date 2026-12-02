package com.engine.parquetduckdb.query;

/**
 * Node in a composable boolean filter tree ({@link FilterCondition} or {@link FilterGroup}).
 */
public sealed interface FilterNode permits FilterCondition, FilterGroup {
}
