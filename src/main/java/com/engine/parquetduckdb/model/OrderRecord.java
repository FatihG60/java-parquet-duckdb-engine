package com.engine.parquetduckdb.model;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Canonical immutable domain record representing an order row in DuckDB and Parquet.
 *
 * <p>Provides canonical DuckDB column names, SQL types, and DDL constants so writers
 * and readers share a single 100%-consistent schema contract.
 *
 * <p>Note: {@code amount} is normalized to scale {@value #AMOUNT_SCALE} ({@link RoundingMode#HALF_UP})
 * because {@code DuckDBAppender.append(BigDecimal)} requires the exact scale of {@code DECIMAL(18,4)}.
 */
public record OrderRecord(
        long id,
        UUID eventId,
        String tenantId,
        String status,
        String region,
        String customerName,
        BigDecimal amount,
        Double discountRate,
        int itemCount,
        boolean priority,
        LocalDateTime createdAt,
        LocalDate orderDate,
        String metadataJson
) {
    public static final int AMOUNT_PRECISION = 18;
    public static final int AMOUNT_SCALE = 4;

    public static final String COL_ID = "id";
    public static final String COL_EVENT_ID = "event_id";
    public static final String COL_TENANT_ID = "tenant_id";
    public static final String COL_STATUS = "status";
    public static final String COL_REGION = "region";
    public static final String COL_CUSTOMER_NAME = "customer_name";
    public static final String COL_AMOUNT = "amount";
    public static final String COL_DISCOUNT_RATE = "discount_rate";
    public static final String COL_ITEM_COUNT = "item_count";
    public static final String COL_PRIORITY = "priority";
    public static final String COL_CREATED_AT = "created_at";
    public static final String COL_ORDER_DATE = "order_date";
    public static final String COL_METADATA_JSON = "metadata_json";

    public static final String TYPE_ID = "BIGINT";
    public static final String TYPE_EVENT_ID = "UUID";
    public static final String TYPE_TENANT_ID = "VARCHAR";
    public static final String TYPE_STATUS = "VARCHAR";
    public static final String TYPE_REGION = "VARCHAR";
    public static final String TYPE_CUSTOMER_NAME = "VARCHAR";
    public static final String TYPE_AMOUNT = "DECIMAL(18,4)";
    public static final String TYPE_DISCOUNT_RATE = "DOUBLE";
    public static final String TYPE_ITEM_COUNT = "INTEGER";
    public static final String TYPE_PRIORITY = "BOOLEAN";
    public static final String TYPE_CREATED_AT = "TIMESTAMP";
    public static final String TYPE_ORDER_DATE = "DATE";
    public static final String TYPE_METADATA_JSON = "VARCHAR";

    /**
     * Ordered list of canonical column names matching {@link #DUCKDB_COLUMNS_DDL}.
     */
    public static final List<String> COLUMN_NAMES = List.of(
            COL_ID,
            COL_EVENT_ID,
            COL_TENANT_ID,
            COL_STATUS,
            COL_REGION,
            COL_CUSTOMER_NAME,
            COL_AMOUNT,
            COL_DISCOUNT_RATE,
            COL_ITEM_COUNT,
            COL_PRIORITY,
            COL_CREATED_AT,
            COL_ORDER_DATE,
            COL_METADATA_JSON
    );

    /**
     * Unmodifiable set of canonical column names for query/sort identifier validation.
     */
    public static final Set<String> ALLOWED_COLUMNS = Set.copyOf(COLUMN_NAMES);

    /**
     * Ordered mapping from canonical column name to canonical DuckDB SQL type.
     */
    public static final Map<String, String> COLUMN_TYPES;

    static {
        Map<String, String> types = new LinkedHashMap<>();
        types.put(COL_ID, TYPE_ID);
        types.put(COL_EVENT_ID, TYPE_EVENT_ID);
        types.put(COL_TENANT_ID, TYPE_TENANT_ID);
        types.put(COL_STATUS, TYPE_STATUS);
        types.put(COL_REGION, TYPE_REGION);
        types.put(COL_CUSTOMER_NAME, TYPE_CUSTOMER_NAME);
        types.put(COL_AMOUNT, TYPE_AMOUNT);
        types.put(COL_DISCOUNT_RATE, TYPE_DISCOUNT_RATE);
        types.put(COL_ITEM_COUNT, TYPE_ITEM_COUNT);
        types.put(COL_PRIORITY, TYPE_PRIORITY);
        types.put(COL_CREATED_AT, TYPE_CREATED_AT);
        types.put(COL_ORDER_DATE, TYPE_ORDER_DATE);
        types.put(COL_METADATA_JSON, TYPE_METADATA_JSON);
        COLUMN_TYPES = Collections.unmodifiableMap(types);
    }

    /**
     * Canonical DuckDB column definitions list suitable for {@code CREATE TABLE t (<DUCKDB_COLUMNS_DDL>)}.
     */
    public static final String DUCKDB_COLUMNS_DDL =
            COL_ID + " " + TYPE_ID + " NOT NULL, " +
            COL_EVENT_ID + " " + TYPE_EVENT_ID + " NOT NULL, " +
            COL_TENANT_ID + " " + TYPE_TENANT_ID + " NOT NULL, " +
            COL_STATUS + " " + TYPE_STATUS + " NOT NULL, " +
            COL_REGION + " " + TYPE_REGION + " NOT NULL, " +
            COL_CUSTOMER_NAME + " " + TYPE_CUSTOMER_NAME + ", " +
            COL_AMOUNT + " " + TYPE_AMOUNT + " NOT NULL, " +
            COL_DISCOUNT_RATE + " " + TYPE_DISCOUNT_RATE + ", " +
            COL_ITEM_COUNT + " " + TYPE_ITEM_COUNT + " NOT NULL, " +
            COL_PRIORITY + " " + TYPE_PRIORITY + " NOT NULL, " +
            COL_CREATED_AT + " " + TYPE_CREATED_AT + " NOT NULL, " +
            COL_ORDER_DATE + " " + TYPE_ORDER_DATE + " NOT NULL, " +
            COL_METADATA_JSON + " " + TYPE_METADATA_JSON;

    private static final Pattern VALID_TABLE_NAME = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    public OrderRecord {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(region, "region must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(orderDate, "orderDate must not be null");
        if (amount.scale() != AMOUNT_SCALE) {
            amount = amount.setScale(AMOUNT_SCALE, RoundingMode.HALF_UP);
        }
    }

    /**
     * Builds a {@code CREATE TEMP TABLE <tableName> (...)} DDL statement using the canonical schema.
     */
    public static String createTempTableDdl(String tableName) {
        validateTableIdentifier(tableName);
        return "CREATE TEMP TABLE " + tableName + " (" + DUCKDB_COLUMNS_DDL + ")";
    }

    /**
     * Builds a {@code CREATE OR REPLACE TEMP TABLE <tableName> (...)} DDL statement using the canonical schema.
     */
    public static String createOrReplaceTempTableDdl(String tableName) {
        validateTableIdentifier(tableName);
        return "CREATE OR REPLACE TEMP TABLE " + tableName + " (" + DUCKDB_COLUMNS_DDL + ")";
    }

    private static void validateTableIdentifier(String tableName) {
        if (tableName == null || !VALID_TABLE_NAME.matcher(tableName).matches()) {
            throw new IllegalArgumentException("Invalid DuckDB table identifier: " + tableName);
        }
    }
}
