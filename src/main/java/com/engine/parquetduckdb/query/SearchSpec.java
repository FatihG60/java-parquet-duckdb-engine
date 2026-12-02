package com.engine.parquetduckdb.query;

import java.util.List;

/**
 * Immutable multi-column substring search specification.
 *
 * @param term    search query text; ignored when {@code null} or blank
 * @param columns optional target columns; when empty, targets all string/searchable columns in schema
 */
public record SearchSpec(
        String term,
        List<String> columns
) {
    public SearchSpec {
        columns = columns == null ? List.of() : List.copyOf(columns);
    }

    public static SearchSpec of(String term) {
        return new SearchSpec(term, List.of());
    }

    public static SearchSpec of(String term, List<String> columns) {
        return new SearchSpec(term, columns);
    }

    public boolean isActive() {
        return term != null && !term.isBlank();
    }

    public String trimmedTerm() {
        return term == null ? "" : term.trim();
    }
}
