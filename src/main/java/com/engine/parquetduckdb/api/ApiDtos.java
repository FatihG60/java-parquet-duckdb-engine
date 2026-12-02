package com.engine.parquetduckdb.api;

import com.engine.parquetduckdb.export.ExportFormat;
import com.engine.parquetduckdb.export.ExportOptions;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.model.RowGroupStats;
import com.engine.parquetduckdb.query.FilterCondition;
import com.engine.parquetduckdb.query.FilterGroup;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.FilterOp;
import com.engine.parquetduckdb.query.GroupSpec;
import com.engine.parquetduckdb.query.MetricSpec;
import com.engine.parquetduckdb.query.PageRequest;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.query.SearchSpec;
import com.engine.parquetduckdb.query.SortSpec;
import com.engine.parquetduckdb.read.ParquetGroupReader;
import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Jackson JSON DTOs and strict request validation / type coercion helpers for {@link ParquetApiServer}.
 */
public final class ApiDtos {

    private static final int DEFAULT_PAGE_LIMIT = 50;
    private static final int MAX_PAGE_LIMIT = 5_000;
    private static final int DEFAULT_FACET_LIMIT = 50;
    private static final int MAX_FACET_LIMIT = 1_000;
    private static final Pattern SAFE_FILENAME_CHARS = Pattern.compile("[^A-Za-z0-9._-]");

    private ApiDtos() {
    }

    public static ObjectMapper createObjectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    // --- Health & Error ---

    public record HealthResponse(
            String status,
            String duckDbVersion,
            String javaVersion,
            int availableProcessors,
            int snapshotCount
    ) {
    }

    public record ErrorResponse(String error, String message) {
    }

    // --- Snapshots ---

    public record ColumnInfo(
            String name,
            String duckDbType,
            String physicalType,
            boolean nullable
    ) {
        public static ColumnInfo from(ColumnMeta meta) {
            return new ColumnInfo(meta.name(), meta.duckDbType(), meta.physicalType(), meta.isNullable());
        }
    }

    public record SnapshotSummary(
            String id,
            String name,
            long rowCount,
            long fileSizeBytes,
            long numRowGroups,
            String compression,
            double compressionRatio,
            List<String> sortByColumns,
            List<ColumnInfo> columns,
            Instant createdAt,
            Instant expiresAt
    ) {
        public SnapshotSummary(
                String id,
                String name,
                long rowCount,
                long fileSizeBytes,
                long numRowGroups,
                String compression,
                double compressionRatio,
                List<String> sortByColumns,
                List<ColumnInfo> columns,
                Instant createdAt
        ) {
            this(id, name, rowCount, fileSizeBytes, numRowGroups, compression,
                    compressionRatio, sortByColumns, columns, createdAt, null);
        }
    }

    public record SnapshotListResponse(List<SnapshotSummary> snapshots) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CreateSnapshotRequest(
            String name,
            Long rowCount,
            List<String> sortBy,
            Long rowGroupSize,
            String compression
    ) {
    }

    public record CreateSnapshotResponse(
            String id,
            String name,
            long rowCount,
            long fileSizeBytes,
            long numRowGroups,
            String compression,
            double compressionRatio,
            List<String> sortByColumns,
            List<ColumnInfo> columns,
            Instant createdAt,
            Instant expiresAt,
            long writeElapsedMs,
            double rowsPerSecond
    ) {
        public static CreateSnapshotResponse from(SnapshotSummary s, long writeElapsedMs, double rowsPerSecond) {
            return new CreateSnapshotResponse(
                    s.id(),
                    s.name(),
                    s.rowCount(),
                    s.fileSizeBytes(),
                    s.numRowGroups(),
                    s.compression(),
                    s.compressionRatio(),
                    s.sortByColumns(),
                    s.columns(),
                    s.createdAt(),
                    s.expiresAt(),
                    writeElapsedMs,
                    rowsPerSecond
            );
        }
    }

    public record SnapshotJobStatus(
            String jobId,
            String name,
            long targetRows,
            String compression,
            String status,
            String snapshotId,
            CreateSnapshotResponse snapshot,
            String error,
            Instant createdAt
    ) {
    }

    public record SnapshotJobListResponse(List<SnapshotJobStatus> jobs) {
    }

    // --- Query, Search, Sort, Pagination ---

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record SearchDto(String term, List<String> columns) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record SortDto(
            String column,
            @JsonAlias("direction") String dir,
            @JsonAlias("nullsOrder") String nulls
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record PaginationDto(
            String mode,
            Integer limit,
            Long offset,
            JsonNode cursor,
            String tieBreakerColumn
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record QueryRequest(
            List<String> columns,
            SearchDto search,
            JsonNode filter,
            List<SortDto> sort,
            PaginationDto pagination,
            Boolean includeFilteredCount,
            Boolean includeExplain
    ) {
    }

    public record QueryResponse(
            List<Map<String, Object>> rows,
            List<String> columns,
            List<Object> nextCursor,
            boolean hasMore,
            long totalUnfilteredRows,
            Long totalFilteredRows,
            long elapsedMs,
            String mode,
            String explainPlan
    ) {
    }

    // --- Group Aggregate ---

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record MetricDto(String column, String agg, String alias) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record GroupRequest(
            SearchDto search,
            JsonNode filter,
            List<String> groupBy,
            List<MetricDto> metrics,
            JsonNode having,
            List<SortDto> sort,
            Integer limit
    ) {
        public GroupRequest(
                SearchDto search,
                JsonNode filter,
                List<String> groupBy,
                List<MetricDto> metrics,
                List<SortDto> sort,
                Integer limit
        ) {
            this(search, filter, groupBy, metrics, null, sort, limit);
        }
    }

    public record GroupMetricMeta(String column, String agg, String alias) {
        public static GroupMetricMeta from(ParquetGroupReader.ResolvedMetric rm) {
            return new GroupMetricMeta(rm.column(), rm.agg().name(), rm.alias());
        }
    }

    public record GroupResponse(
            List<Map<String, Object>> buckets,
            List<String> groupBy,
            List<GroupMetricMeta> metrics,
            long totalGroups,
            long elapsedMs
    ) {
    }

    // --- Facets ---

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FacetRequest(
            String column,
            SearchDto search,
            JsonNode filter,
            Integer limit
    ) {
    }

    public record FacetItem(Object value, long count) {
    }

    public record FacetResponse(
            String column,
            List<FacetItem> facets,
            long elapsedMs
    ) {
    }

    // --- Metadata ---

    public record OverviewDto(
            String filePath,
            long fileSizeBytes,
            long numRows,
            long numRowGroups,
            long numColumns,
            String createdBy,
            long formatVersion,
            long totalCompressedBytes,
            long totalUncompressedBytes,
            double compressionRatio
    ) {
        public static OverviewDto from(ParquetFileOverview overview) {
            return new OverviewDto(
                    overview.filePath().toString(),
                    overview.fileSizeBytes(),
                    overview.numRows(),
                    overview.numRowGroups(),
                    overview.numColumns(),
                    overview.createdBy(),
                    overview.formatVersion(),
                    overview.totalCompressedBytes(),
                    overview.totalUncompressedBytes(),
                    overview.compressionRatio()
            );
        }
    }

    public record MetadataResponse(
            OverviewDto overview,
            List<ColumnMeta> schema,
            List<RowGroupStats> rowGroups
    ) {
    }

    // --- Export & Async Jobs ---

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ExportRequest(
            List<String> columns,
            SearchDto search,
            JsonNode filter,
            List<SortDto> sort,
            String format,
            String sheetName,
            Boolean autoSplitSheets,
            String filename
    ) {
    }

    public record ExportJobStatus(
            String jobId,
            String snapshotId,
            String format,
            String filename,
            String status,
            long rowCount,
            long bytesWritten,
            long elapsedMs,
            String error,
            String downloadUrl,
            Instant createdAt,
            Instant expiresAt
    ) {
        public ExportJobStatus(
                String jobId,
                String snapshotId,
                String format,
                String filename,
                String status,
                long rowCount,
                long bytesWritten,
                long elapsedMs,
                String error,
                String downloadUrl,
                Instant createdAt
        ) {
            this(jobId, snapshotId, format, filename, status, rowCount,
                    bytesWritten, elapsedMs, error, downloadUrl, createdAt, null);
        }
    }

    public record ExportJobListResponse(List<ExportJobStatus> jobs) {
    }

    public record ResolvedExportSpec(
            String apiFormat,
            ExportOptions options,
            String contentType,
            String filename
    ) {
    }

    // --- Validation & Conversion Helpers ---

    public static SearchSpec toSearchSpec(SearchDto dto, SafeQueryBuilder qb) {
        if (dto == null) {
            return null;
        }
        if (dto.columns() != null && !dto.columns().isEmpty()) {
            qb.validateColumns(dto.columns());
        }
        SearchSpec spec = new SearchSpec(dto.term(), dto.columns());
        return spec.isActive() ? spec : null;
    }

    public static List<SortSpec> toSortSpecs(List<SortDto> dtos) {
        if (dtos == null || dtos.isEmpty()) {
            return List.of();
        }
        List<SortSpec> list = new ArrayList<>(dtos.size());
        for (SortDto dto : dtos) {
            if (dto == null) {
                throw new IllegalArgumentException("Sort item must not be null");
            }
            if (dto.column() == null || dto.column().isBlank()) {
                throw new IllegalArgumentException("Sort column must not be blank");
            }
            SortSpec.Direction dir = parseSortDirection(dto.dir());
            SortSpec.NullsOrder nulls = parseNullsOrder(dto.nulls());
            list.add(new SortSpec(dto.column(), dir, nulls));
        }
        return List.copyOf(list);
    }

    private static SortSpec.Direction parseSortDirection(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Sort dir must not be blank (expected ASC or DESC)");
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "ASC" -> SortSpec.Direction.ASC;
            case "DESC" -> SortSpec.Direction.DESC;
            default -> throw new IllegalArgumentException("Invalid sort dir: " + raw);
        };
    }

    private static SortSpec.NullsOrder parseNullsOrder(String raw) {
        if (raw == null || raw.isBlank()) {
            return SortSpec.NullsOrder.NULLS_LAST;
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "NULLS_LAST", "LAST" -> SortSpec.NullsOrder.NULLS_LAST;
            case "NULLS_FIRST", "FIRST" -> SortSpec.NullsOrder.NULLS_FIRST;
            default -> throw new IllegalArgumentException("Invalid sort nulls order: " + raw);
        };
    }

    public static PageRequest toPageRequest(
            PaginationDto dto,
            List<SortSpec> sorts,
            SafeQueryBuilder qb,
            Map<String, ColumnMeta> schemaByName
    ) {
        PageRequest.Mode mode = PageRequest.Mode.KEYSET;
        int limit = DEFAULT_PAGE_LIMIT;
        long offset = 0L;
        String tieBreaker = defaultTieBreaker(schemaByName);
        JsonNode cursorNode = null;

        if (dto != null) {
            if (dto.mode() != null && !dto.mode().isBlank()) {
                mode = switch (dto.mode().trim().toUpperCase(Locale.ROOT)) {
                    case "KEYSET" -> PageRequest.Mode.KEYSET;
                    case "OFFSET" -> PageRequest.Mode.OFFSET;
                    default -> throw new IllegalArgumentException("Invalid pagination mode: " + dto.mode());
                };
            }
            if (dto.limit() != null) {
                limit = dto.limit();
            }
            if (dto.offset() != null) {
                offset = dto.offset();
            }
            if (dto.tieBreakerColumn() != null && !dto.tieBreakerColumn().isBlank()) {
                tieBreaker = dto.tieBreakerColumn();
                qb.quoteIdentifier(tieBreaker);
            }
            cursorNode = dto.cursor();
        }

        if (limit < 1 || limit > MAX_PAGE_LIMIT) {
            throw new IllegalArgumentException("pagination.limit must be between 1 and " + MAX_PAGE_LIMIT + ", got: " + limit);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("pagination.offset must be >= 0, got: " + offset);
        }

        if (mode == PageRequest.Mode.OFFSET) {
            if (cursorNode != null && !cursorNode.isNull()) {
                throw new IllegalArgumentException("OFFSET pagination cannot specify cursor");
            }
            return PageRequest.offset(limit, offset, tieBreaker);
        }

        if (offset != 0L) {
            throw new IllegalArgumentException("KEYSET pagination requires offset == 0");
        }
        PageRequest base = PageRequest.keyset(limit, null, tieBreaker);
        if (cursorNode == null || cursorNode.isNull()) {
            return base;
        }

        List<SortSpec> effectiveSorts = qb.effectiveSortSpecs(sorts, base);
        PageRequest.KeysetCursor cursor = parseCursor(cursorNode, effectiveSorts, schemaByName);
        return PageRequest.keyset(limit, cursor, tieBreaker);
    }

    private static String defaultTieBreaker(Map<String, ColumnMeta> schemaByName) {
        if (schemaByName.containsKey(OrderRecord.COL_ID)) {
            return OrderRecord.COL_ID;
        }
        return schemaByName.isEmpty() ? null : schemaByName.keySet().iterator().next();
    }

    private static PageRequest.KeysetCursor parseCursor(
            JsonNode cursorNode,
            List<SortSpec> effectiveSorts,
            Map<String, ColumnMeta> schemaByName
    ) {
        JsonNode valuesArray = cursorNode;
        if (cursorNode.isObject() && cursorNode.has("values")) {
            valuesArray = cursorNode.get("values");
        }
        if (valuesArray == null || !valuesArray.isArray()) {
            throw new IllegalArgumentException("pagination.cursor must be a JSON array or { values: [...] }");
        }
        if (valuesArray.size() != effectiveSorts.size()) {
            throw new IllegalArgumentException(
                    "pagination.cursor has " + valuesArray.size() + " values, expected " + effectiveSorts.size());
        }
        List<Object> coerced = new ArrayList<>(valuesArray.size());
        for (int i = 0; i < valuesArray.size(); i++) {
            JsonNode elem = valuesArray.get(i);
            if (elem == null || elem.isNull()) {
                coerced.add(null);
            } else {
                String col = effectiveSorts.get(i).column();
                ColumnMeta meta = schemaByName.get(col);
                coerced.add(coerceValue(elem, meta));
            }
        }
        return PageRequest.KeysetCursor.ofValues(coerced);
    }

    public static FilterNode toFilterNode(JsonNode node, Map<String, ColumnMeta> schemaByName) {
        return parseFilterNode(node, col -> {
            ColumnMeta meta = schemaByName.get(col);
            if (meta == null) {
                throw new IllegalArgumentException("Unknown or disallowed filter column: " + col);
            }
            return meta;
        }, false);
    }

    private static FilterNode parseHavingNode(JsonNode node, Set<String> validOutputNames) {
        return parseFilterNode(node, col -> {
            if (!validOutputNames.contains(col)) {
                throw new IllegalArgumentException("Unknown or disallowed HAVING column/alias: " + col);
            }
            return null;
        }, true);
    }

    private static FilterNode parseFilterNode(
            JsonNode node,
            java.util.function.Function<String, ColumnMeta> columnValidator,
            boolean isHaving
    ) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isObject()) {
            throw new IllegalArgumentException((isHaving ? "having" : "filter") + " must be a JSON object");
        }
        if (node.isEmpty()) {
            return null;
        }

        if (node.has("operator") || (node.has("children") && !node.has("column"))) {
            JsonNode opNode = node.get("operator");
            if (opNode == null || !opNode.isTextual()) {
                throw new IllegalArgumentException("FilterGroup requires textual 'operator' (AND or OR)");
            }
            FilterGroup.LogicalOp logicalOp;
            try {
                logicalOp = FilterGroup.LogicalOp.valueOf(opNode.asText().trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid FilterGroup operator: " + opNode.asText());
            }
            JsonNode childrenNode = node.get("children");
            if (childrenNode == null || childrenNode.isNull()) {
                return new FilterGroup(logicalOp, List.of());
            }
            if (!childrenNode.isArray()) {
                throw new IllegalArgumentException("FilterGroup 'children' must be an array");
            }
            List<FilterNode> children = new ArrayList<>(childrenNode.size());
            for (JsonNode child : childrenNode) {
                FilterNode parsedChild = parseFilterNode(child, columnValidator, isHaving);
                if (parsedChild != null) {
                    children.add(parsedChild);
                }
            }
            return new FilterGroup(logicalOp, children);
        }

        if (node.has("column") || node.has("op")) {
            JsonNode colNode = node.get("column");
            if (colNode == null || !colNode.isTextual() || colNode.asText().isBlank()) {
                throw new IllegalArgumentException("FilterCondition requires non-blank 'column'");
            }
            String col = colNode.asText();
            ColumnMeta meta = columnValidator.apply(col);

            JsonNode opNode = node.get("op");
            if (opNode == null || !opNode.isTextual()) {
                throw new IllegalArgumentException("FilterCondition requires textual 'op'");
            }
            FilterOp op;
            try {
                op = FilterOp.valueOf(opNode.asText().trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid FilterOp: " + opNode.asText());
            }

            List<Object> values = new ArrayList<>();
            JsonNode valuesNode = node.get("values");
            if (valuesNode != null && !valuesNode.isNull()) {
                if (!valuesNode.isArray()) {
                    throw new IllegalArgumentException("FilterCondition 'values' must be an array");
                }
                for (JsonNode elem : valuesNode) {
                    if (elem == null || elem.isNull()) {
                        throw new IllegalArgumentException(
                                "FilterCondition values must not contain null; use IS_NULL or IS_NOT_NULL");
                    }
                    if (op == FilterOp.CONTAINS || op == FilterOp.STARTS_WITH) {
                        if (!elem.isValueNode()) {
                            throw new IllegalArgumentException(op + " expects scalar string value");
                        }
                        values.add(elem.asText());
                    } else {
                        values.add(coerceValue(elem, meta));
                    }
                }
            }
            return new FilterCondition(col, op, values);
        }

        throw new IllegalArgumentException("Unrecognized filter node structure");
    }

    public static GroupSpec toGroupSpec(GroupRequest req) {
        if (req == null) {
            throw new IllegalArgumentException("Request body must not be null");
        }
        List<String> groupBy = req.groupBy() == null ? List.of() : req.groupBy();
        List<MetricSpec> metrics = new ArrayList<>();
        Set<String> validOutputNames = new LinkedHashSet<>(groupBy);
        if (req.metrics() != null) {
            for (MetricDto m : req.metrics()) {
                if (m == null) {
                    throw new IllegalArgumentException("Metric item must not be null");
                }
                if (m.agg() == null || m.agg().isBlank()) {
                    throw new IllegalArgumentException("Metric agg must not be blank");
                }
                MetricSpec.AggOp agg;
                try {
                    agg = MetricSpec.AggOp.valueOf(m.agg().trim().toUpperCase(Locale.ROOT));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid metric agg: " + m.agg());
                }
                MetricSpec spec = new MetricSpec(m.column(), agg, m.alias());
                metrics.add(spec);
                validOutputNames.add(spec.effectiveAlias());
            }
        }
        FilterNode having = parseHavingNode(req.having(), validOutputNames);
        List<SortSpec> sorts = toSortSpecs(req.sort());
        return new GroupSpec(groupBy, metrics, having, sorts, req.limit());
    }

    public static int resolveFacetLimit(Integer limit) {
        if (limit == null) {
            return DEFAULT_FACET_LIMIT;
        }
        if (limit < 1 || limit > MAX_FACET_LIMIT) {
            throw new IllegalArgumentException("Facet limit must be between 1 and " + MAX_FACET_LIMIT + ", got: " + limit);
        }
        return limit;
    }

    public static ResolvedExportSpec resolveExportSpec(ExportRequest req, String snapshotId) {
        if (req == null || req.format() == null || req.format().isBlank()) {
            throw new IllegalArgumentException("Export format must not be null or blank");
        }
        String rawFormat = req.format().trim().toUpperCase(Locale.ROOT);
        String sheetName = (req.sheetName() == null || req.sheetName().isBlank())
                ? ExportOptions.DEFAULT_SHEET_NAME
                : req.sheetName().trim();
        boolean autoSplit = req.autoSplitSheets() == null || req.autoSplitSheets();

        ExportOptions options;
        String contentType;
        String ext;

        switch (rawFormat) {
            case "XLSX" -> {
                ExportOptions.Builder b = ExportOptions.builder()
                        .format(ExportFormat.XLSX)
                        .sheetName(sheetName)
                        .includeHeader(true)
                        .autoSplitSheets(autoSplit)
                        .maxRowsPerSheet(ExportOptions.EXCEL_MAX_ROWS);
                if (!autoSplit) {
                    b.enforceExcelRowLimit(true).maxRows(ExportOptions.EXCEL_MAX_ROWS);
                }
                options = b.build();
                contentType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
                ext = ".xlsx";
            }
            case "XLSX_DUCKDB" -> {
                options = ExportOptions.xlsxDuckDbNative(sheetName);
                contentType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
                ext = ".xlsx";
            }
            case "CSV" -> {
                options = ExportOptions.csv();
                contentType = "text/csv; charset=utf-8";
                ext = ".csv";
            }
            case "CSV_TURKISH_EXCEL" -> {
                options = ExportOptions.csvForTurkishExcel();
                contentType = "text/csv; charset=utf-8";
                ext = ".csv";
            }
            case "CSV_GZIP" -> {
                options = ExportOptions.csvGzip();
                contentType = "application/gzip";
                ext = ".csv.gz";
            }
            case "PARQUET_ZSTD" -> {
                options = ExportOptions.parquetZstd();
                contentType = "application/vnd.apache.parquet";
                ext = ".parquet";
            }
            case "NDJSON" -> {
                options = ExportOptions.ndjson();
                contentType = "application/x-ndjson; charset=utf-8";
                ext = ".ndjson";
            }
            default -> throw new IllegalArgumentException("Unsupported export format: " + req.format());
        }

        String safeBase = sanitizeFilename(req.filename(), snapshotId, ext);
        return new ResolvedExportSpec(rawFormat, options, contentType, safeBase);
    }

    public static String sanitizeFilename(String rawFilename, String snapshotId, String ext) {
        String base = (rawFilename == null || rawFilename.isBlank())
                ? snapshotId + "-export"
                : rawFilename.trim();
        int slash = Math.max(base.lastIndexOf('/'), base.lastIndexOf('\\'));
        if (slash >= 0) {
            base = base.substring(slash + 1);
        }
        base = SAFE_FILENAME_CHARS.matcher(base).replaceAll("_");
        while (base.startsWith(".")) {
            base = base.substring(1);
        }
        if (base.isEmpty()) {
            base = snapshotId + "-export";
        }
        if (!base.toLowerCase(Locale.ROOT).endsWith(ext.toLowerCase(Locale.ROOT))) {
            base = base + ext;
        }
        return base;
    }

    private static Object coerceValue(JsonNode elem, ColumnMeta meta) {
        if (!elem.isValueNode()) {
            throw new IllegalArgumentException("Filter/cursor value must be scalar, got: " + elem.getNodeType());
        }
        String type = meta != null && meta.duckDbType() != null
                ? meta.duckDbType().toUpperCase(Locale.ROOT)
                : "";

        try {
            if (type.contains("BIGINT") || type.contains("INT8")) {
                if (elem.isIntegralNumber()) {
                    return elem.asLong();
                }
                return Long.parseLong(elem.asText().trim());
            }
            if (type.contains("INTEGER") || type.contains("INT4") || type.equals("INT")) {
                if (elem.isIntegralNumber()) {
                    long v = elem.asLong();
                    if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) {
                        return (int) v;
                    }
                    return v;
                }
                return Integer.parseInt(elem.asText().trim());
            }
            if (type.contains("DECIMAL") || type.contains("NUMERIC")) {
                if (elem.isNumber()) {
                    return elem.decimalValue();
                }
                return new BigDecimal(elem.asText().trim());
            }
            if (type.contains("DOUBLE") || type.contains("FLOAT")) {
                if (elem.isNumber()) {
                    return elem.asDouble();
                }
                return Double.parseDouble(elem.asText().trim());
            }
            if (type.contains("BOOL")) {
                if (elem.isBoolean()) {
                    return elem.asBoolean();
                }
                String s = elem.asText().trim().toLowerCase(Locale.ROOT);
                if ("true".equals(s) || "1".equals(s)) {
                    return true;
                }
                if ("false".equals(s) || "0".equals(s)) {
                    return false;
                }
                throw new IllegalArgumentException("Invalid boolean value: " + elem.asText());
            }
            if (type.contains("TIMESTAMP")) {
                return parseLocalDateTime(elem.asText().trim());
            }
            if (type.equals("DATE")) {
                return parseLocalDate(elem.asText().trim());
            }
            if (type.contains("UUID")) {
                return UUID.fromString(elem.asText().trim());
            }
        } catch (NumberFormatException | DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Invalid value '" + elem.asText() + "' for column '"
                            + (meta != null ? meta.name() : "?") + "' (" + type + "): " + e.getMessage());
        }

        if (elem.isBoolean()) {
            return elem.asBoolean();
        }
        if (elem.isIntegralNumber()) {
            return elem.asLong();
        }
        if (elem.isFloatingPointNumber()) {
            return elem.asDouble();
        }
        return elem.asText();
    }

    private static LocalDateTime parseLocalDateTime(String s) {
        if (s.endsWith("Z") || s.matches(".*[+-]\\d{2}:?\\d{2}$")) {
            return OffsetDateTime.parse(s).toLocalDateTime();
        }
        String iso = s.replace(' ', 'T');
        if (iso.length() == 10) {
            return LocalDate.parse(iso).atStartOfDay();
        }
        return LocalDateTime.parse(iso);
    }

    private static LocalDate parseLocalDate(String s) {
        if (s.length() > 10 && (s.charAt(10) == 'T' || s.charAt(10) == ' ')) {
            return parseLocalDateTime(s).toLocalDate();
        }
        return LocalDate.parse(s);
    }
}
