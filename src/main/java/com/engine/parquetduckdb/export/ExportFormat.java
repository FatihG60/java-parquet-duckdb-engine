package com.engine.parquetduckdb.export;

/**
 * Supported streaming export output formats.
 */
public enum ExportFormat {
    PARQUET_ZSTD(".parquet", false, true),
    CSV(".csv", true, false),
    CSV_GZIP(".csv.gz", true, true),
    NDJSON(".ndjson", false, false),
    /** Offline O(1)-RAM Java streaming XLSX via fastexcel (supports auto multi-sheet rollover & OutputStream). */
    XLSX(".xlsx", false, true),
    /** Native C++ DuckDB excel extension COPY ... WITH (FORMAT xlsx). */
    XLSX_DUCKDB(".xlsx", false, true);

    private final String defaultExtension;
    private final boolean csv;
    private final boolean compressed;

    ExportFormat(String defaultExtension, boolean csv, boolean compressed) {
        this.defaultExtension = defaultExtension;
        this.csv = csv;
        this.compressed = compressed;
    }

    public String defaultExtension() {
        return defaultExtension;
    }

    public boolean isCsv() {
        return csv;
    }

    public boolean isCompressed() {
        return compressed;
    }

    public boolean isXlsx() {
        return this == XLSX || this == XLSX_DUCKDB;
    }
}
