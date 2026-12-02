package com.engine.parquetduckdb.query;

import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.OrderRecord;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * SQL-injection-proof query builder for DuckDB Parquet queries.
 *
 * <p>All column identifiers (projections, filter columns, sort columns, tie-breakers,
 * and facet columns) are strictly validated against an explicit {@code allowedColumns}
 * allow-list (typically extracted from {@code parquet_schema(...)}). Unknown or malicious
 * identifiers are rejected immediately with {@link IllegalArgumentException}.
 *
 * <p>Supports both:
 * <ul>
 *   <li>Parameterized SQL ({@code ?} placeholders + {@link List}&lt;{@link Object}&gt; params) for JDBC {@link PreparedStatement}</li>
 *   <li>Strictly typed, SQLi-proof literal SQL for {@code COPY (...) TO} and {@code EXPLAIN} statements</li>
 * </ul>
 */
public final class SafeQueryBuilder {

    private static final Pattern VALID_ALIAS = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    private static final Set<String> ORDER_RECORD_NON_NULL_COLUMNS = Set.of(
            OrderRecord.COL_ID,
            OrderRecord.COL_EVENT_ID,
            OrderRecord.COL_TENANT_ID,
            OrderRecord.COL_STATUS,
            OrderRecord.COL_REGION,
            OrderRecord.COL_AMOUNT,
            OrderRecord.COL_ITEM_COUNT,
            OrderRecord.COL_PRIORITY,
            OrderRecord.COL_CREATED_AT,
            OrderRecord.COL_ORDER_DATE
    );

    private final Set<String> allowedColumns;
    private final Set<String> nonNullColumns;

    /**
     * Parameterized SQL statement paired with ordered JDBC bind parameters.
     */
    public record BuiltQuery(String sql, List<Object> parameters) {
        public BuiltQuery {
            Objects.requireNonNull(sql, "sql must not be null");
            parameters = parameters == null
                    ? List.of()
                    : Collections.unmodifiableList(new ArrayList<>(parameters));
        }

        /**
         * Binds all parameters onto {@code ps} starting at index 1.
         */
        public void bind(PreparedStatement ps) throws SQLException {
            bindParameters(ps, parameters);
        }
    }

    public SafeQueryBuilder(Set<String> allowedColumns) {
        this(allowedColumns, Set.of());
    }

    public SafeQueryBuilder(Set<String> allowedColumns, Set<String> nonNullColumns) {
        Objects.requireNonNull(allowedColumns, "allowedColumns must not be null");
        if (allowedColumns.isEmpty()) {
            throw new IllegalArgumentException("allowedColumns must not be empty");
        }
        Set<String> cleanAllowed = new LinkedHashSet<>(allowedColumns.size());
        for (String col : allowedColumns) {
            if (col == null || col.isBlank() || col.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("Invalid column name in allowedColumns: " + col);
            }
            cleanAllowed.add(col);
        }
        this.allowedColumns = Collections.unmodifiableSet(cleanAllowed);

        if (nonNullColumns == null || nonNullColumns.isEmpty()) {
            this.nonNullColumns = Set.of();
        } else {
            Set<String> cleanNonNull = new LinkedHashSet<>();
            for (String col : nonNullColumns) {
                if (col != null && cleanAllowed.contains(col)) {
                    cleanNonNull.add(col);
                }
            }
            this.nonNullColumns = Collections.unmodifiableSet(cleanNonNull);
        }
    }

    /**
     * Creates a {@link SafeQueryBuilder} configured for {@link OrderRecord}'s canonical schema.
     */
    public static SafeQueryBuilder forOrderRecord() {
        return new SafeQueryBuilder(OrderRecord.ALLOWED_COLUMNS, ORDER_RECORD_NON_NULL_COLUMNS);
    }

    /**
     * Creates a {@link SafeQueryBuilder} dynamically from {@code parquet_schema(...)} metadata.
     */
    public static SafeQueryBuilder fromSchema(List<ColumnMeta> schemaColumns) {
        Objects.requireNonNull(schemaColumns, "schemaColumns must not be null");
        Set<String> allowed = new LinkedHashSet<>();
        Set<String> nonNull = new LinkedHashSet<>();
        for (ColumnMeta meta : schemaColumns) {
            if (meta != null && !meta.isRootSchema()) {
                allowed.add(meta.name());
                if (!meta.isNullable()) {
                    nonNull.add(meta.name());
                }
            }
        }
        if (allowed.isEmpty()) {
            throw new IllegalArgumentException("No leaf columns found in parquet schema");
        }
        return new SafeQueryBuilder(allowed, nonNull);
    }

    public Set<String> allowedColumns() {
        return allowedColumns;
    }

    public Set<String> nonNullColumns() {
        return nonNullColumns;
    }

    /**
     * Validates that {@code column} is in {@link #allowedColumns()} and returns its safely double-quoted SQL identifier.
     */
    public String quoteIdentifier(String column) {
        if (column == null || column.isBlank() || column.indexOf('\0') >= 0 || !allowedColumns.contains(column)) {
            throw new IllegalArgumentException("Unknown or disallowed column identifier: " + column);
        }
        return "\"" + column.replace("\"", "\"\"") + "\"";
    }

    /**
     * Validates a collection of column identifiers against {@link #allowedColumns()}.
     */
    public List<String> validateColumns(Collection<String> columns) {
        if (columns == null || columns.isEmpty()) {
            return List.of();
        }
        List<String> validated = new ArrayList<>(columns.size());
        for (String col : columns) {
            if (col == null || col.isBlank() || col.indexOf('\0') >= 0 || !allowedColumns.contains(col)) {
                throw new IllegalArgumentException("Unknown or disallowed column identifier: " + col);
            }
            validated.add(col);
        }
        return Collections.unmodifiableList(validated);
    }

    /**
     * Builds a safe {@code read_parquet(...)} table-function expression for a single file or directory.
     */
    public static String readParquetSource(Path path, boolean hivePartitioning) {
        Objects.requireNonNull(path, "path must not be null");
        Path abs = path.toAbsolutePath().normalize();
        String literal = java.nio.file.Files.isDirectory(abs)
                ? "'" + DuckDbEngineConfig.toDuckDbSqlPath(abs) + "/**/*.parquet'"
                : DuckDbEngineConfig.toDuckDbSqlPathLiteral(abs);
        return hivePartitioning
                ? "read_parquet(" + literal + ", hive_partitioning = true)"
                : "read_parquet(" + literal + ")";
    }

    /**
     * Builds a safe {@code read_parquet(...)} table-function expression for a path or glob pattern.
     */
    public static String readParquetSource(String pathOrGlob, boolean hivePartitioning) {
        String normalized = DuckDbEngineConfig.toDuckDbSqlPath(pathOrGlob);
        String literal = "'" + normalized + "'";
        return hivePartitioning
                ? "read_parquet(" + literal + ", hive_partitioning = true)"
                : "read_parquet(" + literal + ")";
    }

    /**
     * Resolves the deterministic sort order used by pagination (appending the tie-breaker column
     * when {@code page} specifies one that is not already present in {@code sorts}).
     */
    public List<SortSpec> effectiveSortSpecs(List<SortSpec> sorts, PageRequest page) {
        List<SortSpec> base = sorts == null ? List.of() : sorts;
        List<SortSpec> result = new ArrayList<>(base.size() + 1);
        boolean hasTieBreaker = false;
        String tieBreaker = page != null ? page.tieBreakerColumn() : null;

        for (SortSpec spec : base) {
            if (spec == null) {
                throw new IllegalArgumentException("SortSpec must not be null");
            }
            quoteIdentifier(spec.column());
            result.add(spec);
            if (tieBreaker != null && tieBreaker.equals(spec.column())) {
                hasTieBreaker = true;
            }
        }

        if (tieBreaker != null && !hasTieBreaker) {
            quoteIdentifier(tieBreaker);
            result.add(SortSpec.asc(tieBreaker));
        }

        return Collections.unmodifiableList(result);
    }

    /**
     * Builds a parameterized {@code SELECT} query with projection pushdown, composable filtering,
     * multi-column sorting, and Offset or Keyset pagination.
     */
    public BuiltQuery buildSelect(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) {
        List<Object> params = new ArrayList<>();
        String sql = renderSelect(
                fromExpression,
                selectColumns,
                filter,
                sorts,
                page,
                true,
                new ParamEmitter(params)
        );
        return new BuiltQuery(sql, params);
    }

    /**
     * Builds a parameterized {@code SELECT} query without pagination (for streaming or exports).
     */
    public BuiltQuery buildSelectUnbounded(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts
    ) {
        return buildSelect(fromExpression, selectColumns, filter, sorts, null);
    }

    /**
     * Builds a strictly typed, SQLi-proof literal {@code SELECT} query (suitable for {@code EXPLAIN}
     * or {@code COPY (...) TO}).
     */
    public String buildLiteralSelect(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page
    ) {
        return renderSelect(
                fromExpression,
                selectColumns,
                filter,
                sorts,
                page,
                true,
                LITERAL_EMITTER
        );
    }

    /**
     * Builds a parameterized {@code SELECT COUNT(*)} query for the given filter.
     */
    public BuiltQuery buildCount(String fromExpression, FilterNode filter) {
        validateFromExpression(fromExpression);
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT COUNT(*) FROM ").append(fromExpression);
        appendWhere(sql, filter, null, List.of(), new ParamEmitter(params));
        return new BuiltQuery(sql.toString(), params);
    }

    /**
     * Builds a parameterized facet aggregation query ({@code GROUP BY <col> ORDER BY cnt DESC}).
     */
    public BuiltQuery buildFacetQuery(
            String fromExpression,
            String facetColumn,
            FilterNode filter,
            int limit
    ) {
        validateFromExpression(fromExpression);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, got: " + limit);
        }
        String quotedCol = quoteIdentifier(facetColumn);
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT ")
                .append(quotedCol)
                .append(", COUNT(*) AS facet_count FROM ")
                .append(fromExpression);
        appendWhere(sql, filter, null, List.of(), new ParamEmitter(params));
        sql.append(" GROUP BY ").append(quotedCol)
                .append(" ORDER BY facet_count DESC, ").append(quotedCol).append(" ASC NULLS LAST")
                .append(" LIMIT ?");
        params.add(limit);
        return new BuiltQuery(sql.toString(), params);
    }

    /**
     * Combines an optional {@link FilterNode} with a {@link SearchSpec} (compiled as an {@code OR}
     * {@link FilterGroup} of {@link FilterCondition#contains} predicates across the requested or
     * schema string columns).
     */
    public FilterNode combineFilterAndSearch(
            FilterNode filter,
            SearchSpec search,
            List<ColumnMeta> schemaColumns
    ) {
        if (search == null || !search.isActive()) {
            return filter;
        }
        List<String> targetCols = resolveSearchColumns(search, schemaColumns);
        String term = search.trimmedTerm();
        List<FilterNode> orNodes = new ArrayList<>(targetCols.size());
        for (String col : targetCols) {
            orNodes.add(FilterCondition.contains(col, term));
        }
        FilterGroup searchGroup = FilterGroup.or(orNodes);
        if (filter == null) {
            return searchGroup;
        }
        if (filter instanceof FilterGroup fg
                && fg.operator() == FilterGroup.LogicalOp.AND
                && fg.isEmpty()) {
            return searchGroup;
        }
        return FilterGroup.and(filter, searchGroup);
    }

    /**
     * Resolves validated target columns for a {@link SearchSpec}, defaulting to all string columns
     * in {@code schemaColumns} (or all allowed columns if none are string-typed).
     */
    public List<String> resolveSearchColumns(SearchSpec search, List<ColumnMeta> schemaColumns) {
        if (search != null && !search.columns().isEmpty()) {
            return validateColumns(search.columns());
        }
        List<String> stringCols = new ArrayList<>();
        if (schemaColumns != null) {
            for (ColumnMeta meta : schemaColumns) {
                if (meta != null
                        && !meta.isRootSchema()
                        && allowedColumns.contains(meta.name())
                        && isSearchableStringType(meta.duckDbType())) {
                    stringCols.add(meta.name());
                }
            }
        }
        if (stringCols.isEmpty()) {
            return List.copyOf(allowedColumns);
        }
        return Collections.unmodifiableList(stringCols);
    }

    private static boolean isSearchableStringType(String duckDbType) {
        if (duckDbType == null) {
            return false;
        }
        String upper = duckDbType.toUpperCase(Locale.ROOT);
        return upper.contains("VARCHAR")
                || upper.contains("TEXT")
                || upper.contains("CHAR")
                || upper.contains("STRING");
    }

    /**
     * Builds a parameterized {@code GROUP BY} aggregation query with strict column, metric,
     * alias, and sort validation.
     */
    public BuiltQuery buildGroupQuery(String fromExpression, FilterNode filter, GroupSpec groupSpec) {
        validateFromExpression(fromExpression);
        Objects.requireNonNull(groupSpec, "groupSpec must not be null");

        List<String> groupCols = validateColumns(groupSpec.groupBy());
        List<MetricSpec> metrics = groupSpec.metrics();

        Map<String, String> outputExprByName = new LinkedHashMap<>();
        StringBuilder selectList = new StringBuilder();

        for (String col : groupCols) {
            String quoted = quoteIdentifier(col);
            outputExprByName.put(col, quoted);
            if (!selectList.isEmpty()) {
                selectList.append(", ");
            }
            selectList.append(quoted);
        }

        for (MetricSpec metric : metrics) {
            if (metric == null) {
                throw new IllegalArgumentException("MetricSpec must not be null");
            }
            String alias = validateAlias(metric.effectiveAlias());
            if (outputExprByName.containsKey(alias)) {
                throw new IllegalArgumentException("Duplicate groupBy/metric output name: " + alias);
            }
            String metricExpr = compileMetricExpression(metric);
            outputExprByName.put(alias, metricExpr);
            if (!selectList.isEmpty()) {
                selectList.append(", ");
            }
            selectList.append(metricExpr).append(" AS ").append(quoteRawAlias(alias));
        }

        List<Object> params = new ArrayList<>();
        ParamEmitter emitter = new ParamEmitter(params);
        StringBuilder sql = new StringBuilder("SELECT ")
                .append(selectList)
                .append(" FROM ")
                .append(fromExpression);

        appendWhere(sql, filter, null, List.of(), emitter);

        if (!groupCols.isEmpty()) {
            sql.append(" GROUP BY ");
            for (int i = 0; i < groupCols.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(quoteIdentifier(groupCols.get(i)));
            }
        }

        appendHaving(sql, groupSpec.having(), outputExprByName, emitter);

        List<SortSpec> sorts = groupSpec.sort();
        if (!sorts.isEmpty()) {
            sql.append(" ORDER BY ");
            for (int i = 0; i < sorts.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                SortSpec s = sorts.get(i);
                if (s == null) {
                    throw new IllegalArgumentException("SortSpec must not be null");
                }
                if (!outputExprByName.containsKey(s.column())) {
                    throw new IllegalArgumentException("Unknown or disallowed group sort column: " + s.column());
                }
                sql.append(s.toSql(quoteRawAlias(s.column())));
            }
        } else if (!metrics.isEmpty()) {
            String firstAlias = validateAlias(metrics.get(0).effectiveAlias());
            sql.append(" ORDER BY ").append(quoteRawAlias(firstAlias)).append(" DESC NULLS LAST");
            for (String col : groupCols) {
                sql.append(", ").append(quoteIdentifier(col)).append(" ASC NULLS LAST");
            }
        } else if (!groupCols.isEmpty()) {
            sql.append(" ORDER BY ");
            for (int i = 0; i < groupCols.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(quoteIdentifier(groupCols.get(i))).append(" ASC NULLS LAST");
            }
        }

        sql.append(" LIMIT ?");
        params.add(groupSpec.effectiveLimit());
        return new BuiltQuery(sql.toString(), params);
    }

    /**
     * Builds a parameterized {@code SELECT COUNT(*)} over distinct groups for {@link GroupSpec},
     * honoring any {@code HAVING} predicate.
     */
    public BuiltQuery buildGroupCountQuery(String fromExpression, FilterNode filter, GroupSpec groupSpec) {
        validateFromExpression(fromExpression);
        Objects.requireNonNull(groupSpec, "groupSpec must not be null");
        List<String> groupCols = validateColumns(groupSpec.groupBy());

        Map<String, String> outputExprByName = new LinkedHashMap<>();
        for (String col : groupCols) {
            outputExprByName.put(col, quoteIdentifier(col));
        }
        for (MetricSpec metric : groupSpec.metrics()) {
            if (metric != null) {
                String alias = validateAlias(metric.effectiveAlias());
                outputExprByName.putIfAbsent(alias, compileMetricExpression(metric));
            }
        }

        if (groupCols.isEmpty() && groupSpec.having() == null) {
            return new BuiltQuery("SELECT 1", List.of());
        }

        List<Object> params = new ArrayList<>();
        ParamEmitter emitter = new ParamEmitter(params);
        StringBuilder inner = new StringBuilder("SELECT 1 FROM ").append(fromExpression);
        appendWhere(inner, filter, null, List.of(), emitter);
        if (!groupCols.isEmpty()) {
            inner.append(" GROUP BY ");
            for (int i = 0; i < groupCols.size(); i++) {
                if (i > 0) {
                    inner.append(", ");
                }
                inner.append(quoteIdentifier(groupCols.get(i)));
            }
        }
        appendHaving(inner, groupSpec.having(), outputExprByName, emitter);
        return new BuiltQuery("SELECT COUNT(*) FROM (" + inner + ") AS _grp_cnt", params);
    }

    private void appendHaving(
            StringBuilder sql,
            FilterNode having,
            Map<String, String> outputExprByName,
            ValueEmitter emitter
    ) {
        if (having == null) {
            return;
        }
        String havingSql = compileFilterNode(having, emitter, true, col -> {
            String expr = outputExprByName.get(col);
            if (expr == null) {
                throw new IllegalArgumentException("Unknown or disallowed HAVING column/alias: " + col);
            }
            return expr;
        });
        if (!havingSql.isEmpty()) {
            sql.append(" HAVING ").append(havingSql);
        }
    }

    private String compileMetricExpression(MetricSpec metric) {
        if (metric.agg() == MetricSpec.AggOp.COUNT && "*".equals(metric.column())) {
            return "COUNT(*)";
        }
        String quotedCol = quoteIdentifier(metric.column());
        return switch (metric.agg()) {
            case COUNT -> "COUNT(" + quotedCol + ")";
            case COUNT_DISTINCT -> "COUNT(DISTINCT " + quotedCol + ")";
            case SUM -> "SUM(" + quotedCol + ")";
            case AVG -> "AVG(" + quotedCol + ")";
            case MIN -> "MIN(" + quotedCol + ")";
            case MAX -> "MAX(" + quotedCol + ")";
        };
    }

    private static String validateAlias(String alias) {
        if (alias == null || !VALID_ALIAS.matcher(alias).matches()) {
            throw new IllegalArgumentException("Invalid metric alias identifier: " + alias);
        }
        return alias;
    }

    private static String quoteRawAlias(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    /**
     * Builds a parameterized DuckDB {@code COPY (<select>) TO '<file>' (<options>)} statement.
     */
    public BuiltQuery buildCopyTo(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            Path outputFile,
            String copyOptionsClause
    ) {
        Objects.requireNonNull(outputFile, "outputFile must not be null");
        if (copyOptionsClause == null || copyOptionsClause.isBlank()) {
            throw new IllegalArgumentException("copyOptionsClause must not be null or blank");
        }
        List<Object> params = new ArrayList<>();
        String innerSelect = renderSelect(
                fromExpression,
                selectColumns,
                filter,
                sorts,
                null,
                false,
                new ParamEmitter(params)
        );
        String copySql = "COPY (" + innerSelect + ") TO "
                + DuckDbEngineConfig.toDuckDbSqlPathLiteral(outputFile)
                + " (" + copyOptionsClause + ")";
        return new BuiltQuery(copySql, params);
    }

    /**
     * Builds a strictly typed literal DuckDB {@code COPY (<select>) TO '<file>' (<options>)} statement.
     */
    public String buildLiteralCopyTo(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            Path outputFile,
            String copyOptionsClause
    ) {
        Objects.requireNonNull(outputFile, "outputFile must not be null");
        if (copyOptionsClause == null || copyOptionsClause.isBlank()) {
            throw new IllegalArgumentException("copyOptionsClause must not be null or blank");
        }
        String innerSelect = renderSelect(
                fromExpression,
                selectColumns,
                filter,
                sorts,
                null,
                false,
                LITERAL_EMITTER
        );
        return "COPY (" + innerSelect + ") TO "
                + DuckDbEngineConfig.toDuckDbSqlPathLiteral(outputFile)
                + " (" + copyOptionsClause + ")";
    }

    private String renderSelect(
            String fromExpression,
            List<String> selectColumns,
            FilterNode filter,
            List<SortSpec> sorts,
            PageRequest page,
            boolean includePagination,
            ValueEmitter emitter
    ) {
        validateFromExpression(fromExpression);
        List<String> validatedCols = validateColumns(selectColumns);
        List<SortSpec> effectiveSorts = effectiveSortSpecs(sorts, includePagination ? page : null);

        StringBuilder sql = new StringBuilder("SELECT ");
        if (validatedCols.isEmpty()) {
            sql.append('*');
        } else {
            for (int i = 0; i < validatedCols.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(quoteIdentifier(validatedCols.get(i)));
            }
        }

        sql.append(" FROM ").append(fromExpression);

        appendWhere(sql, filter, includePagination ? page : null, effectiveSorts, emitter);

        if (!effectiveSorts.isEmpty()) {
            sql.append(" ORDER BY ");
            for (int i = 0; i < effectiveSorts.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                SortSpec s = effectiveSorts.get(i);
                sql.append(s.toSql(quoteIdentifier(s.column())));
            }
        }

        if (includePagination && page != null) {
            if (page.isOffset()) {
                sql.append(" LIMIT ");
                emitter.emitValue(sql, page.limit());
                if (page.offset() > 0) {
                    sql.append(" OFFSET ");
                    emitter.emitValue(sql, page.offset());
                }
            } else {
                sql.append(" LIMIT ");
                emitter.emitValue(sql, page.limit());
            }
        }

        return sql.toString();
    }

    private void appendWhere(
            StringBuilder sql,
            FilterNode filter,
            PageRequest page,
            List<SortSpec> effectiveSorts,
            ValueEmitter emitter
    ) {
        String filterSql = compileFilterNode(filter, emitter, true);
        String keysetSql = (page != null && page.isKeyset() && page.cursor() != null)
                ? compileKeysetPredicate(effectiveSorts, page.cursor(), emitter)
                : "";

        boolean hasFilter = !filterSql.isEmpty();
        boolean hasKeyset = !keysetSql.isEmpty();

        if (!hasFilter && !hasKeyset) {
            return;
        }

        sql.append(" WHERE ");
        if (hasFilter && hasKeyset) {
            sql.append('(').append(filterSql).append(") AND (").append(keysetSql).append(')');
        } else if (hasFilter) {
            sql.append(filterSql);
        } else {
            sql.append(keysetSql);
        }
    }

    private String compileFilterNode(FilterNode node, ValueEmitter emitter, boolean isRoot) {
        return compileFilterNode(node, emitter, isRoot, this::quoteIdentifier);
    }

    private String compileFilterNode(
            FilterNode node,
            ValueEmitter emitter,
            boolean isRoot,
            Function<String, String> columnResolver
    ) {
        if (node == null) {
            return "";
        }
        if (node instanceof FilterCondition cond) {
            return compileCondition(cond, emitter, columnResolver);
        }
        if (node instanceof FilterGroup group) {
            if (group.isEmpty()) {
                if (isRoot) {
                    return group.operator() == FilterGroup.LogicalOp.OR ? "(1 = 0)" : "";
                }
                return group.operator() == FilterGroup.LogicalOp.OR ? "(1 = 0)" : "(1 = 1)";
            }

            List<String> parts = new ArrayList<>(group.children().size());
            for (FilterNode child : group.children()) {
                String compiled = compileFilterNode(child, emitter, false, columnResolver);
                if (!compiled.isEmpty()) {
                    parts.add(compiled);
                }
            }
            if (parts.isEmpty()) {
                return "";
            }
            if (parts.size() == 1) {
                return parts.get(0);
            }
            String joiner = group.operator() == FilterGroup.LogicalOp.AND ? " AND " : " OR ";
            return "(" + String.join(joiner, parts) + ")";
        }
        throw new IllegalArgumentException("Unsupported FilterNode: " + node.getClass().getName());
    }

    private String compileCondition(
            FilterCondition cond,
            ValueEmitter emitter,
            Function<String, String> columnResolver
    ) {
        String col = columnResolver.apply(cond.column());
        List<Object> vals = cond.values();
        StringBuilder sb = new StringBuilder();

        switch (cond.op()) {
            case IS_NULL -> sb.append(col).append(" IS NULL");
            case IS_NOT_NULL -> sb.append(col).append(" IS NOT NULL");
            case EQ -> {
                sb.append(col).append(" = ");
                emitter.emitValue(sb, vals.get(0));
            }
            case NEQ -> {
                sb.append(col).append(" <> ");
                emitter.emitValue(sb, vals.get(0));
            }
            case GT -> {
                sb.append(col).append(" > ");
                emitter.emitValue(sb, vals.get(0));
            }
            case GTE -> {
                sb.append(col).append(" >= ");
                emitter.emitValue(sb, vals.get(0));
            }
            case LT -> {
                sb.append(col).append(" < ");
                emitter.emitValue(sb, vals.get(0));
            }
            case LTE -> {
                sb.append(col).append(" <= ");
                emitter.emitValue(sb, vals.get(0));
            }
            case BETWEEN -> {
                sb.append(col).append(" BETWEEN ");
                emitter.emitValue(sb, vals.get(0));
                sb.append(" AND ");
                emitter.emitValue(sb, vals.get(1));
            }
            case IN, NOT_IN -> {
                if (vals.isEmpty()) {
                    sb.append(cond.op() == FilterOp.IN ? "(1 = 0)" : "(1 = 1)");
                } else {
                    sb.append(col).append(cond.op() == FilterOp.IN ? " IN (" : " NOT IN (");
                    for (int i = 0; i < vals.size(); i++) {
                        if (i > 0) {
                            sb.append(", ");
                        }
                        emitter.emitValue(sb, vals.get(i));
                    }
                    sb.append(')');
                }
            }
            case CONTAINS -> {
                String pattern = "%" + escapeLikePattern(vals.get(0).toString()) + "%";
                sb.append("CAST(").append(col).append(" AS VARCHAR) ILIKE ");
                emitter.emitValue(sb, pattern);
                sb.append(" ESCAPE '\\'");
            }
            case STARTS_WITH -> {
                String pattern = escapeLikePattern(vals.get(0).toString()) + "%";
                sb.append(col).append(" LIKE ");
                emitter.emitValue(sb, pattern);
                sb.append(" ESCAPE '\\'");
            }
        }
        return sb.toString();
    }

    private String compileKeysetPredicate(
            List<SortSpec> effectiveSorts,
            PageRequest.KeysetCursor cursor,
            ValueEmitter emitter
    ) {
        List<Object> cursorValues = cursor.values();
        if (cursorValues.size() != effectiveSorts.size()) {
            throw new IllegalArgumentException(
                    "KeysetCursor has " + cursorValues.size() + " values, expected " + effectiveSorts.size());
        }

        if (canUseRowTupleComparison(effectiveSorts, cursorValues)) {
            SortSpec.Direction dir = effectiveSorts.get(0).direction();
            StringBuilder sb = new StringBuilder("(");
            for (int i = 0; i < effectiveSorts.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(quoteIdentifier(effectiveSorts.get(i).column()));
            }
            sb.append(") ").append(dir == SortSpec.Direction.ASC ? ">" : "<").append(" (");
            for (int i = 0; i < cursorValues.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                emitter.emitValue(sb, cursorValues.get(i));
            }
            sb.append(')');
            return sb.toString();
        }

        // General lexicographic expansion supporting mixed ASC/DESC and NULLS FIRST/LAST
        List<String> orBranches = new ArrayList<>(effectiveSorts.size());
        for (int i = 0; i < effectiveSorts.size(); i++) {
            SortSpec current = effectiveSorts.get(i);
            Object currentVal = cursorValues.get(i);
            if (!hasStrictAfterTerm(current, currentVal)) {
                continue;
            }
            if (i == 0) {
                orBranches.add(compileStrictAfterTerm(current, currentVal, emitter));
            } else {
                StringBuilder branch = new StringBuilder("(");
                for (int j = 0; j < i; j++) {
                    String eqCol = quoteIdentifier(effectiveSorts.get(j).column());
                    Object eqVal = cursorValues.get(j);
                    if (eqVal == null) {
                        branch.append(eqCol).append(" IS NULL");
                    } else {
                        branch.append(eqCol).append(" = ");
                        emitter.emitValue(branch, eqVal);
                    }
                    branch.append(" AND ");
                }
                // Emit strictTerm AFTER eq prefix so parameter order matches SQL placeholder order
                branch.append(compileStrictAfterTerm(current, currentVal, emitter)).append(')');
                orBranches.add(branch.toString());
            }
        }

        if (orBranches.isEmpty()) {
            return "(1 = 0)";
        }
        if (orBranches.size() == 1) {
            return orBranches.get(0);
        }
        return "(" + String.join(" OR ", orBranches) + ")";
    }

    private boolean canUseRowTupleComparison(List<SortSpec> sorts, List<Object> values) {
        if (sorts.size() < 2) {
            return false;
        }
        SortSpec.Direction firstDir = sorts.get(0).direction();
        for (int i = 0; i < sorts.size(); i++) {
            if (values.get(i) == null) {
                return false;
            }
            SortSpec spec = sorts.get(i);
            if (spec.direction() != firstDir) {
                return false;
            }
            boolean isNonNull = nonNullColumns.contains(spec.column());
            if (!isNonNull && spec.nullsOrder() == SortSpec.NullsOrder.NULLS_LAST) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasStrictAfterTerm(SortSpec spec, Object val) {
        return val != null || spec.nullsOrder() == SortSpec.NullsOrder.NULLS_FIRST;
    }

    private String compileStrictAfterTerm(SortSpec spec, Object val, ValueEmitter emitter) {
        String col = quoteIdentifier(spec.column());
        if (val == null) {
            return spec.nullsOrder() == SortSpec.NullsOrder.NULLS_FIRST
                    ? col + " IS NOT NULL"
                    : "";
        }
        String op = spec.direction() == SortSpec.Direction.ASC ? " > " : " < ";
        StringBuilder sb = new StringBuilder();
        boolean isNonNull = nonNullColumns.contains(spec.column());
        if (!isNonNull && spec.nullsOrder() == SortSpec.NullsOrder.NULLS_LAST) {
            sb.append('(').append(col).append(op);
            emitter.emitValue(sb, val);
            sb.append(" OR ").append(col).append(" IS NULL)");
        } else {
            sb.append(col).append(op);
            emitter.emitValue(sb, val);
        }
        return sb.toString();
    }

    private static String escapeLikePattern(String raw) {
        return raw.replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_");
    }

    private static void validateFromExpression(String fromExpression) {
        if (fromExpression == null || fromExpression.isBlank()) {
            throw new IllegalArgumentException("fromExpression must not be null or blank");
        }
        if (fromExpression.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("fromExpression cannot contain NUL byte");
        }
    }

    /**
     * Converts a supported Java parameter value into a strictly typed, SQLi-proof DuckDB SQL literal.
     *
     * @throws IllegalArgumentException if the value's runtime type is unsupported or invalid
     */
    public static String toSqlLiteral(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof Boolean b) {
            return b ? "TRUE" : "FALSE";
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return Long.toString(((Number) value).longValue());
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                return "CAST(" + DuckDbEngineConfig.toDuckDbSqlLiteral(Float.toString(f)) + " AS DOUBLE)";
            }
            return Float.toString(f);
        }
        if (value instanceof Double d) {
            if (!Double.isFinite(d)) {
                return "CAST(" + DuckDbEngineConfig.toDuckDbSqlLiteral(Double.toString(d)) + " AS DOUBLE)";
            }
            return Double.toString(d);
        }
        if (value instanceof BigDecimal bd) {
            return bd.toPlainString();
        }
        if (value instanceof UUID u) {
            return "UUID '" + u + "'";
        }
        if (value instanceof LocalDate ld) {
            return "DATE '" + ld + "'";
        }
        if (value instanceof LocalDateTime ldt) {
            return "TIMESTAMP '" + ldt.toString().replace('T', ' ') + "'";
        }
        if (value instanceof Instant inst) {
            return "TIMESTAMPTZ '" + inst + "'";
        }
        if (value instanceof OffsetDateTime odt) {
            return "TIMESTAMPTZ '" + odt + "'";
        }
        if (value instanceof Date d) {
            return "DATE '" + d.toLocalDate() + "'";
        }
        if (value instanceof Timestamp ts) {
            return "TIMESTAMP '" + ts.toLocalDateTime().toString().replace('T', ' ') + "'";
        }
        if (value instanceof CharSequence cs) {
            return DuckDbEngineConfig.toDuckDbSqlLiteral(cs.toString());
        }
        if (value instanceof Enum<?> e) {
            return DuckDbEngineConfig.toDuckDbSqlLiteral(e.name());
        }
        throw new IllegalArgumentException("Unsupported SQL parameter type: " + value.getClass().getName());
    }

    /**
     * Binds ordered parameter values to a JDBC {@link PreparedStatement}.
     */
    public static void bindParameters(PreparedStatement ps, List<Object> params) throws SQLException {
        Objects.requireNonNull(ps, "ps must not be null");
        if (params == null || params.isEmpty()) {
            return;
        }
        for (int i = 0; i < params.size(); i++) {
            int idx = i + 1;
            Object val = params.get(i);
            switch (val) {
                case null -> ps.setNull(idx, Types.NULL);
                case Boolean b -> ps.setBoolean(idx, b);
                case Byte b -> ps.setInt(idx, b);
                case Short s -> ps.setInt(idx, s);
                case Integer integer -> ps.setInt(idx, integer);
                case Long l -> ps.setLong(idx, l);
                case Float f -> ps.setDouble(idx, f.doubleValue());
                case Double d -> ps.setDouble(idx, d);
                case BigDecimal bd -> ps.setBigDecimal(idx, bd);
                case LocalDate ld -> ps.setDate(idx, Date.valueOf(ld));
                case LocalDateTime ldt -> ps.setTimestamp(idx, Timestamp.valueOf(ldt));
                case Date d -> ps.setDate(idx, d);
                case Timestamp ts -> ps.setTimestamp(idx, ts);
                case UUID u -> ps.setObject(idx, u);
                case Instant inst -> ps.setObject(idx, OffsetDateTime.ofInstant(inst, java.time.ZoneOffset.UTC));
                case OffsetDateTime odt -> ps.setObject(idx, odt);
                case CharSequence cs -> ps.setString(idx, cs.toString());
                case Enum<?> e -> ps.setString(idx, e.name());
                default -> throw new IllegalArgumentException(
                        "Unsupported SQL bind parameter type: " + val.getClass().getName());
            }
        }
    }

    private interface ValueEmitter {
        void emitValue(StringBuilder sql, Object value);
    }

    private record ParamEmitter(List<Object> params) implements ValueEmitter {
        @Override
        public void emitValue(StringBuilder sql, Object value) {
            sql.append('?');
            params.add(value);
        }
    }

    private static final ValueEmitter LITERAL_EMITTER =
            (sql, value) -> sql.append(toSqlLiteral(value));
}
