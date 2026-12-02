package com.engine.parquetduckdb.export;

import java.util.Objects;

/**
 * Immutable configuration for Parquet/CSV/NDJSON/XLSX exports, including delimiter,
 * header inclusion, UTF-8 BOM for Turkish Excel compatibility, Excel worksheet options,
 * and Excel's 1,048,576-row limit guard.
 */
public record ExportOptions(
        ExportFormat format,
        char delimiter,
        boolean includeHeader,
        boolean includeUtf8Bom,
        boolean enforceExcelRowLimit,
        long maxRows,
        int zstdLevel,
        long rowGroupSize,
        boolean overwrite,
        String sheetName,
        boolean autoSplitSheets,
        long maxRowsPerSheet
) {
    /**
     * Maximum rows supported on a single Microsoft Excel worksheet.
     */
    public static final long EXCEL_MAX_ROWS = 1_048_576L;
    public static final int DEFAULT_ZSTD_LEVEL = 3;
    public static final long DEFAULT_ROW_GROUP_SIZE = 250_000L;
    public static final String DEFAULT_SHEET_NAME = "Data";
    public static final int EXCEL_SHEET_NAME_MAX_LEN = 31;

    public ExportOptions(
            ExportFormat format,
            char delimiter,
            boolean includeHeader,
            boolean includeUtf8Bom,
            boolean enforceExcelRowLimit,
            long maxRows,
            int zstdLevel,
            long rowGroupSize,
            boolean overwrite
    ) {
        this(
                format,
                delimiter,
                includeHeader,
                includeUtf8Bom,
                enforceExcelRowLimit,
                maxRows,
                zstdLevel,
                rowGroupSize,
                overwrite,
                DEFAULT_SHEET_NAME,
                false,
                EXCEL_MAX_ROWS
        );
    }

    public ExportOptions {
        Objects.requireNonNull(format, "format must not be null");
        if (delimiter == '\r' || delimiter == '\n' || delimiter == '"' || delimiter == '\0') {
            throw new IllegalArgumentException("Invalid CSV delimiter character");
        }
        if (zstdLevel < 1 || zstdLevel > 22) {
            throw new IllegalArgumentException("zstdLevel must be between 1 and 22, got: " + zstdLevel);
        }
        if (rowGroupSize < 1) {
            throw new IllegalArgumentException("rowGroupSize must be >= 1, got: " + rowGroupSize);
        }
        sheetName = validateSheetName(sheetName == null ? DEFAULT_SHEET_NAME : sheetName);
        if (maxRowsPerSheet <= 0) {
            maxRowsPerSheet = EXCEL_MAX_ROWS;
        }
        long minPerSheet = includeHeader ? 2L : 1L;
        if (format.isXlsx() && maxRowsPerSheet < minPerSheet) {
            throw new IllegalArgumentException(
                    "maxRowsPerSheet must be >= " + minPerSheet + " (got " + maxRowsPerSheet + ")");
        }
        if (enforceExcelRowLimit && maxRows <= 0) {
            maxRows = EXCEL_MAX_ROWS;
        }
    }

    public static String validateSheetName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Excel sheetName must not be null or blank");
        }
        String trimmed = name.trim();
        if (trimmed.length() > EXCEL_SHEET_NAME_MAX_LEN) {
            throw new IllegalArgumentException(
                    "Excel sheetName length must be <= " + EXCEL_SHEET_NAME_MAX_LEN + ", got: " + trimmed.length());
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '\\' || c == '/' || c == '?' || c == '*' || c == '[' || c == ']' || c == ':') {
                throw new IllegalArgumentException("Excel sheetName contains illegal character '" + c + "'");
            }
        }
        return trimmed;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static ExportOptions parquetZstd() {
        return builder().format(ExportFormat.PARQUET_ZSTD).build();
    }

    public static ExportOptions csv() {
        return builder().format(ExportFormat.CSV).build();
    }

    public static ExportOptions csvForTurkishExcel() {
        return builder()
                .format(ExportFormat.CSV)
                .delimiter(';')
                .includeHeader(true)
                .includeUtf8Bom(true)
                .enforceExcelRowLimit(true)
                .maxRows(EXCEL_MAX_ROWS)
                .build();
    }

    public static ExportOptions csvGzip() {
        return builder().format(ExportFormat.CSV_GZIP).build();
    }

    public static ExportOptions ndjson() {
        return builder().format(ExportFormat.NDJSON).build();
    }

    public static ExportOptions xlsx() {
        return xlsx(DEFAULT_SHEET_NAME);
    }

    public static ExportOptions xlsx(String sheetName) {
        return builder()
                .format(ExportFormat.XLSX)
                .sheetName(sheetName)
                .includeHeader(true)
                .autoSplitSheets(true)
                .maxRowsPerSheet(EXCEL_MAX_ROWS)
                .build();
    }

    public static ExportOptions xlsxSingleSheetStrict(String sheetName) {
        return builder()
                .format(ExportFormat.XLSX)
                .sheetName(sheetName)
                .includeHeader(true)
                .autoSplitSheets(false)
                .enforceExcelRowLimit(true)
                .maxRows(EXCEL_MAX_ROWS)
                .maxRowsPerSheet(EXCEL_MAX_ROWS)
                .build();
    }

    public static ExportOptions xlsxDuckDbNative() {
        return xlsxDuckDbNative(DEFAULT_SHEET_NAME);
    }

    public static ExportOptions xlsxDuckDbNative(String sheetName) {
        return builder()
                .format(ExportFormat.XLSX_DUCKDB)
                .sheetName(sheetName)
                .includeHeader(true)
                .autoSplitSheets(false)
                .enforceExcelRowLimit(true)
                .maxRows(EXCEL_MAX_ROWS)
                .maxRowsPerSheet(EXCEL_MAX_ROWS)
                .build();
    }

    /**
     * Returns the active row-limit cap if Excel/max-row enforcement is enabled, else {@code null}.
     */
    public Long effectiveRowLimit() {
        if (format == ExportFormat.XLSX && autoSplitSheets && !enforceExcelRowLimit) {
            return maxRows > 0 ? maxRows : null;
        }
        if (enforceExcelRowLimit) {
            return maxRows > 0 ? maxRows : EXCEL_MAX_ROWS;
        }
        return maxRows > 0 ? maxRows : null;
    }

    public static final class Builder {
        private ExportFormat format = ExportFormat.PARQUET_ZSTD;
        private char delimiter = ',';
        private boolean includeHeader = true;
        private boolean includeUtf8Bom = false;
        private boolean enforceExcelRowLimit = false;
        private long maxRows = 0L;
        private int zstdLevel = DEFAULT_ZSTD_LEVEL;
        private long rowGroupSize = DEFAULT_ROW_GROUP_SIZE;
        private boolean overwrite = true;
        private String sheetName = DEFAULT_SHEET_NAME;
        private boolean autoSplitSheets = false;
        private long maxRowsPerSheet = EXCEL_MAX_ROWS;

        private Builder() {
        }

        public Builder format(ExportFormat format) {
            this.format = format;
            return this;
        }

        public Builder delimiter(char delimiter) {
            this.delimiter = delimiter;
            return this;
        }

        public Builder includeHeader(boolean includeHeader) {
            this.includeHeader = includeHeader;
            return this;
        }

        public Builder includeUtf8Bom(boolean includeUtf8Bom) {
            this.includeUtf8Bom = includeUtf8Bom;
            return this;
        }

        public Builder enforceExcelRowLimit(boolean enforceExcelRowLimit) {
            this.enforceExcelRowLimit = enforceExcelRowLimit;
            if (enforceExcelRowLimit && this.maxRows <= 0) {
                this.maxRows = EXCEL_MAX_ROWS;
            }
            return this;
        }

        public Builder maxRows(long maxRows) {
            this.maxRows = maxRows;
            return this;
        }

        public Builder zstdLevel(int zstdLevel) {
            this.zstdLevel = zstdLevel;
            return this;
        }

        public Builder rowGroupSize(long rowGroupSize) {
            this.rowGroupSize = rowGroupSize;
            return this;
        }

        public Builder overwrite(boolean overwrite) {
            this.overwrite = overwrite;
            return this;
        }

        public Builder sheetName(String sheetName) {
            this.sheetName = sheetName;
            return this;
        }

        public Builder autoSplitSheets(boolean autoSplitSheets) {
            this.autoSplitSheets = autoSplitSheets;
            return this;
        }

        public Builder maxRowsPerSheet(long maxRowsPerSheet) {
            this.maxRowsPerSheet = maxRowsPerSheet;
            return this;
        }

        public ExportOptions build() {
            return new ExportOptions(
                    format,
                    delimiter,
                    includeHeader,
                    includeUtf8Bom,
                    enforceExcelRowLimit,
                    maxRows,
                    zstdLevel,
                    rowGroupSize,
                    overwrite,
                    sheetName,
                    autoSplitSheets,
                    maxRowsPerSheet
            );
        }
    }
}
