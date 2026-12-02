package com.engine.parquetduckdb.query;

import java.util.Locale;
import java.util.Objects;

/**
 * Immutable aggregation metric specification for {@link GroupSpec}.
 */
public record MetricSpec(
        String column,
        AggOp agg,
        String alias
) {
    public enum AggOp {
        COUNT,
        COUNT_DISTINCT,
        SUM,
        AVG,
        MIN,
        MAX
    }

    public MetricSpec {
        Objects.requireNonNull(agg, "agg must not be null");
        if (column == null || column.isBlank()) {
            if (agg == AggOp.COUNT) {
                column = "*";
            } else {
                throw new IllegalArgumentException("column must not be null or blank for " + agg);
            }
        } else {
            column = column.trim();
        }
        if (alias != null) {
            alias = alias.trim();
            if (alias.isEmpty()) {
                alias = null;
            }
        }
    }

    public static MetricSpec countAll(String alias) {
        return new MetricSpec("*", AggOp.COUNT, alias);
    }

    public static MetricSpec of(String column, AggOp agg, String alias) {
        return new MetricSpec(column, agg, alias);
    }

    public String effectiveAlias() {
        if (alias != null) {
            return alias;
        }
        String colPart = "*".equals(column) ? "rows" : column;
        return agg.name().toLowerCase(Locale.ROOT) + "_" + colPart;
    }
}
