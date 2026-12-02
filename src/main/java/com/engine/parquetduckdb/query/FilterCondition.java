package com.engine.parquetduckdb.query;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Immutable leaf predicate in a {@link FilterNode} tree.
 *
 * <p>Column identifiers are validated later by {@link SafeQueryBuilder} against an explicit
 * allow-list derived from {@code parquet_schema(...)}.
 */
public record FilterCondition(
        String column,
        FilterOp op,
        List<Object> values
) implements FilterNode {

    public FilterCondition {
        if (column == null || column.isBlank()) {
            throw new IllegalArgumentException("column must not be null or blank");
        }
        Objects.requireNonNull(op, "op must not be null");

        List<Object> normalized = values == null ? List.of() : copyNonNullElements(values);
        validateArity(op, normalized);
        values = Collections.unmodifiableList(normalized);
    }

    private static List<Object> copyNonNullElements(List<Object> raw) {
        List<Object> copy = new ArrayList<>(raw.size());
        for (Object item : raw) {
            if (item == null) {
                throw new IllegalArgumentException("Filter values must not contain null; use IS_NULL or IS_NOT_NULL");
            }
            copy.add(item);
        }
        return copy;
    }

    private static void validateArity(FilterOp op, List<Object> vals) {
        switch (op) {
            case IS_NULL, IS_NOT_NULL -> {
                if (!vals.isEmpty()) {
                    throw new IllegalArgumentException(op + " expects 0 values, got " + vals.size());
                }
            }
            case EQ, NEQ, GT, GTE, LT, LTE -> {
                if (vals.size() != 1) {
                    throw new IllegalArgumentException(op + " expects 1 value, got " + vals.size());
                }
            }
            case CONTAINS, STARTS_WITH -> {
                if (vals.size() != 1) {
                    throw new IllegalArgumentException(op + " expects 1 string value, got " + vals.size());
                }
                if (!(vals.get(0) instanceof CharSequence)) {
                    throw new IllegalArgumentException(
                            op + " expects a String/CharSequence value, got " + vals.get(0).getClass().getName());
                }
            }
            case BETWEEN -> {
                if (vals.size() != 2) {
                    throw new IllegalArgumentException("BETWEEN expects 2 values, got " + vals.size());
                }
            }
            case IN, NOT_IN -> {
                // Empty IN / NOT_IN is permitted and compiles safely to (1 = 0) / (1 = 1).
            }
        }
    }

    public static FilterCondition of(String column, FilterOp op, Object... values) {
        List<Object> list = values == null ? List.of() : List.of(values);
        return new FilterCondition(column, op, list);
    }

    public static FilterCondition eq(String column, Object value) {
        return new FilterCondition(column, FilterOp.EQ, singletonNonNull(value));
    }

    public static FilterCondition neq(String column, Object value) {
        return new FilterCondition(column, FilterOp.NEQ, singletonNonNull(value));
    }

    public static FilterCondition gt(String column, Object value) {
        return new FilterCondition(column, FilterOp.GT, singletonNonNull(value));
    }

    public static FilterCondition gte(String column, Object value) {
        return new FilterCondition(column, FilterOp.GTE, singletonNonNull(value));
    }

    public static FilterCondition lt(String column, Object value) {
        return new FilterCondition(column, FilterOp.LT, singletonNonNull(value));
    }

    public static FilterCondition lte(String column, Object value) {
        return new FilterCondition(column, FilterOp.LTE, singletonNonNull(value));
    }

    public static FilterCondition between(String column, Object low, Object high) {
        if (low == null || high == null) {
            throw new IllegalArgumentException("BETWEEN bounds must not be null");
        }
        return new FilterCondition(column, FilterOp.BETWEEN, List.of(low, high));
    }

    public static FilterCondition in(String column, Collection<?> values) {
        Objects.requireNonNull(values, "values must not be null");
        return new FilterCondition(column, FilterOp.IN, new ArrayList<>(values));
    }

    public static FilterCondition in(String column, Object... values) {
        Objects.requireNonNull(values, "values must not be null");
        List<Object> list = new ArrayList<>(values.length);
        Collections.addAll(list, values);
        return new FilterCondition(column, FilterOp.IN, list);
    }

    public static FilterCondition notIn(String column, Collection<?> values) {
        Objects.requireNonNull(values, "values must not be null");
        return new FilterCondition(column, FilterOp.NOT_IN, new ArrayList<>(values));
    }

    public static FilterCondition notIn(String column, Object... values) {
        Objects.requireNonNull(values, "values must not be null");
        List<Object> list = new ArrayList<>(values.length);
        Collections.addAll(list, values);
        return new FilterCondition(column, FilterOp.NOT_IN, list);
    }

    public static FilterCondition contains(String column, String substring) {
        return new FilterCondition(column, FilterOp.CONTAINS, singletonNonNull(substring));
    }

    public static FilterCondition startsWith(String column, String prefix) {
        return new FilterCondition(column, FilterOp.STARTS_WITH, singletonNonNull(prefix));
    }

    public static FilterCondition isNull(String column) {
        return new FilterCondition(column, FilterOp.IS_NULL, List.of());
    }

    public static FilterCondition isNotNull(String column) {
        return new FilterCondition(column, FilterOp.IS_NOT_NULL, List.of());
    }

    private static List<Object> singletonNonNull(Object value) {
        if (value == null) {
            throw new IllegalArgumentException("Filter value must not be null; use isNull() or isNotNull()");
        }
        return Collections.singletonList(value);
    }
}
