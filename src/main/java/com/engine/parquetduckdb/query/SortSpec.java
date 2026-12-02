package com.engine.parquetduckdb.query;

import java.util.Objects;

/**
 * Immutable sort specification with direction ({@code ASC}/{@code DESC})
 * and explicit null placement ({@code NULLS FIRST}/{@code NULLS LAST}).
 */
public record SortSpec(
        String column,
        Direction direction,
        NullsOrder nullsOrder
) {
    public enum Direction {
        ASC,
        DESC
    }

    public enum NullsOrder {
        NULLS_FIRST("NULLS FIRST"),
        NULLS_LAST("NULLS LAST");

        private final String sql;

        NullsOrder(String sql) {
            this.sql = sql;
        }

        public String toSql() {
            return sql;
        }
    }

    public SortSpec {
        if (column == null || column.isBlank()) {
            throw new IllegalArgumentException("column must not be null or blank");
        }
        Objects.requireNonNull(direction, "direction must not be null");
        Objects.requireNonNull(nullsOrder, "nullsOrder must not be null");
    }

    public static SortSpec asc(String column) {
        return new SortSpec(column, Direction.ASC, NullsOrder.NULLS_LAST);
    }

    public static SortSpec desc(String column) {
        return new SortSpec(column, Direction.DESC, NullsOrder.NULLS_LAST);
    }

    public static SortSpec asc(String column, NullsOrder nullsOrder) {
        return new SortSpec(column, Direction.ASC, nullsOrder);
    }

    public static SortSpec desc(String column, NullsOrder nullsOrder) {
        return new SortSpec(column, Direction.DESC, nullsOrder);
    }

    public static SortSpec of(String column, Direction direction, NullsOrder nullsOrder) {
        return new SortSpec(column, direction, nullsOrder);
    }

    /**
     * Renders this sort specification for an already-validated and quoted SQL column identifier.
     */
    public String toSql(String quotedColumn) {
        return quotedColumn + " " + direction.name() + " " + nullsOrder.toSql();
    }
}
