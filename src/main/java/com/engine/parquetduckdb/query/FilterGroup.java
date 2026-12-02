package com.engine.parquetduckdb.query;

import java.util.List;
import java.util.Objects;

/**
 * Composable boolean group ({@code AND} / {@code OR}) of {@link FilterNode} children.
 */
public record FilterGroup(
        LogicalOp operator,
        List<FilterNode> children
) implements FilterNode {

    public enum LogicalOp {
        AND,
        OR
    }

    public FilterGroup {
        Objects.requireNonNull(operator, "operator must not be null");
        children = children == null ? List.of() : List.copyOf(children);
    }

    public static FilterGroup empty() {
        return new FilterGroup(LogicalOp.AND, List.of());
    }

    public static FilterGroup and(FilterNode... nodes) {
        Objects.requireNonNull(nodes, "nodes must not be null");
        return new FilterGroup(LogicalOp.AND, List.of(nodes));
    }

    public static FilterGroup and(List<? extends FilterNode> nodes) {
        Objects.requireNonNull(nodes, "nodes must not be null");
        return new FilterGroup(LogicalOp.AND, List.copyOf(nodes));
    }

    public static FilterGroup or(FilterNode... nodes) {
        Objects.requireNonNull(nodes, "nodes must not be null");
        return new FilterGroup(LogicalOp.OR, List.of(nodes));
    }

    public static FilterGroup or(List<? extends FilterNode> nodes) {
        Objects.requireNonNull(nodes, "nodes must not be null");
        return new FilterGroup(LogicalOp.OR, List.copyOf(nodes));
    }

    public boolean isEmpty() {
        return children.isEmpty();
    }
}
