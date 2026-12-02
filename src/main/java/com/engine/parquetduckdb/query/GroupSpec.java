package com.engine.parquetduckdb.query;

import java.util.List;

/**
 * Immutable specification for DuckDB {@code GROUP BY} aggregation queries,
 * with optional {@code HAVING} filter on grouped/aggregated output aliases.
 */
public record GroupSpec(
        List<String> groupBy,
        List<MetricSpec> metrics,
        FilterNode having,
        List<SortSpec> sort,
        Integer limit
) {
    public static final int DEFAULT_LIMIT = 500;
    public static final int MAX_LIMIT = 10_000;

    public GroupSpec(
            List<String> groupBy,
            List<MetricSpec> metrics,
            List<SortSpec> sort,
            Integer limit
    ) {
        this(groupBy, metrics, null, sort, limit);
    }

    public GroupSpec {
        groupBy = groupBy == null ? List.of() : List.copyOf(groupBy);
        metrics = metrics == null ? List.of() : List.copyOf(metrics);
        sort = sort == null ? List.of() : List.copyOf(sort);
        if (groupBy.isEmpty() && metrics.isEmpty()) {
            throw new IllegalArgumentException("At least one groupBy column or metric must be specified");
        }
        if (limit != null && (limit < 1 || limit > MAX_LIMIT)) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT + ", got: " + limit);
        }
    }

    public int effectiveLimit() {
        return limit == null ? DEFAULT_LIMIT : limit;
    }
}
