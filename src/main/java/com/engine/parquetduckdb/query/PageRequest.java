package com.engine.parquetduckdb.query;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Pagination specification supporting both Offset ({@code LIMIT ? OFFSET ?})
 * and Keyset cursor ({@code (sortCol, tieBreakerId) > (?, ?)}) pagination.
 */
public record PageRequest(
        Mode mode,
        int limit,
        long offset,
        KeysetCursor cursor,
        String tieBreakerColumn
) {
    public static final String DEFAULT_TIE_BREAKER_COLUMN = "id";

    public enum Mode {
        OFFSET,
        KEYSET
    }

    /**
     * Immutable cursor capturing the ordered sort-key values of the last row on the previous page.
     * Supports nullable sort values in {@link #values()}.
     */
    public record KeysetCursor(List<Object> values) {
        public KeysetCursor {
            Objects.requireNonNull(values, "values must not be null");
            if (values.isEmpty()) {
                throw new IllegalArgumentException("KeysetCursor values must not be empty");
            }
            values = Collections.unmodifiableList(new ArrayList<>(values));
        }

        public static KeysetCursor of(Object primarySortValue, long tieBreakerId) {
            List<Object> list = new ArrayList<>(2);
            list.add(primarySortValue);
            list.add(tieBreakerId);
            return new KeysetCursor(list);
        }

        public static KeysetCursor ofValues(Object... values) {
            Objects.requireNonNull(values, "values must not be null");
            List<Object> list = new ArrayList<>(values.length);
            Collections.addAll(list, values);
            return new KeysetCursor(list);
        }

        public static KeysetCursor ofValues(List<Object> values) {
            return new KeysetCursor(values);
        }

        public Object primaryValue() {
            return values.get(0);
        }

        public Object lastValue() {
            return values.get(values.size() - 1);
        }
    }

    public PageRequest {
        Objects.requireNonNull(mode, "mode must not be null");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, got: " + limit);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0, got: " + offset);
        }
        if (mode == Mode.OFFSET && cursor != null) {
            throw new IllegalArgumentException("OFFSET page request cannot have a KeysetCursor");
        }
        if (mode == Mode.KEYSET && offset != 0) {
            throw new IllegalArgumentException("KEYSET page request must have offset == 0");
        }
        if (tieBreakerColumn != null && tieBreakerColumn.isBlank()) {
            throw new IllegalArgumentException("tieBreakerColumn must not be blank");
        }
    }

    public static PageRequest firstPage(int limit) {
        return offset(limit, 0L);
    }

    public static PageRequest offset(int limit, long offset) {
        return new PageRequest(Mode.OFFSET, limit, offset, null, null);
    }

    public static PageRequest offset(int limit, long offset, String tieBreakerColumn) {
        return new PageRequest(Mode.OFFSET, limit, offset, null, tieBreakerColumn);
    }

    public static PageRequest keysetFirst(int limit) {
        return keyset(limit, null, DEFAULT_TIE_BREAKER_COLUMN);
    }

    public static PageRequest keyset(int limit, KeysetCursor cursor) {
        return keyset(limit, cursor, DEFAULT_TIE_BREAKER_COLUMN);
    }

    public static PageRequest keyset(int limit, KeysetCursor cursor, String tieBreakerColumn) {
        String tb = tieBreakerColumn == null ? DEFAULT_TIE_BREAKER_COLUMN : tieBreakerColumn;
        return new PageRequest(Mode.KEYSET, limit, 0L, cursor, tb);
    }

    public boolean isOffset() {
        return mode == Mode.OFFSET;
    }

    public boolean isKeyset() {
        return mode == Mode.KEYSET;
    }
}
