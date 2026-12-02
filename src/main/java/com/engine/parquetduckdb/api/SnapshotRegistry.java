package com.engine.parquetduckdb.api;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.demo.SyntheticOrderGenerator;
import com.engine.parquetduckdb.model.ColumnMeta;
import com.engine.parquetduckdb.model.OrderRecord;
import com.engine.parquetduckdb.model.ParquetFileOverview;
import com.engine.parquetduckdb.query.FilterNode;
import com.engine.parquetduckdb.query.SafeQueryBuilder;
import com.engine.parquetduckdb.read.ParquetMetadataInspector;
import com.engine.parquetduckdb.write.DuckDbAppenderParquetWriter;
import com.engine.parquetduckdb.write.ParquetWriteOptions;
import com.engine.parquetduckdb.write.WriteResult;
import org.duckdb.DuckDBConnection;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Thread-safe registry of materialized Parquet snapshots backed by {@link DuckDbAppenderParquetWriter}
 * and {@link ParquetMetadataInspector}.
 */
public final class SnapshotRegistry {

    public static final String DEFAULT_SNAPSHOT_ID = "orders-250k";
    public static final int DEFAULT_SEED_ROWS = 250_000;
    public static final long MAX_CREATE_ROW_COUNT = 5_000_000L;
    private static final Pattern NON_SLUG = Pattern.compile("[^a-z0-9._-]+");
    private static final Set<String> ALLOWED_API_COMPRESSIONS = Set.of("ZSTD", "SNAPPY", "LZ4");

    public static final class SnapshotNotFoundException extends RuntimeException {
        public SnapshotNotFoundException(String id) {
            super("Unknown snapshot: " + id);
        }
    }

    public record SnapshotEntry(
            ApiDtos.SnapshotSummary summary,
            Path parquetPath,
            List<ColumnMeta> schema,
            Map<String, ColumnMeta> schemaByName,
            SafeQueryBuilder queryBuilder
    ) {
    }

    private final DuckDbConnectionManager connectionManager;
    private final DuckDbAppenderParquetWriter writer;
    private final ParquetMetadataInspector inspector;
    private final Path storageDir;
    private final ConcurrentHashMap<String, SnapshotEntry> snapshots = new ConcurrentHashMap<>();
    private final List<String> insertionOrder = Collections.synchronizedList(new ArrayList<>());
    private final AtomicLong seedCounter = new AtomicLong(0L);

    public SnapshotRegistry(DuckDbConnectionManager connectionManager, Path storageDir, int seedRows)
            throws SQLException, IOException {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.storageDir = Objects.requireNonNull(storageDir, "storageDir must not be null")
                .toAbsolutePath().normalize();
        Files.createDirectories(this.storageDir);
        this.writer = new DuckDbAppenderParquetWriter(connectionManager);
        this.inspector = new ParquetMetadataInspector(connectionManager);

        if (seedRows > 0) {
            seedDefaultSnapshot(seedRows);
        }
    }

    private void seedDefaultSnapshot(int seedRows) throws SQLException {
        long rowGroupSize = seedRows >= 50_000 ? 50_000L : Math.max(125L, (seedRows + 3L) / 4L);
        List<String> sortBy = List.of(OrderRecord.COL_CREATED_AT, OrderRecord.COL_TENANT_ID);
        ParquetWriteOptions options = ParquetWriteOptions.builder()
                .compression(ParquetWriteOptions.CompressionCodec.ZSTD)
                .zstdLevel(ParquetWriteOptions.DEFAULT_ZSTD_LEVEL)
                .rowGroupSize(rowGroupSize)
                .sortByColumns(sortBy)
                .overwrite(true)
                .build();

        Path targetFile = storageDir.resolve(DEFAULT_SNAPSHOT_ID + ".parquet");
        WriteResult writeResult = writer.writeStream(
                SyntheticOrderGenerator.iterator(seedRows, SyntheticOrderGenerator.DEFAULT_SEED),
                targetFile,
                options
        );
        SnapshotEntry entry = buildEntry(
                DEFAULT_SNAPSHOT_ID,
                DEFAULT_SNAPSHOT_ID,
                targetFile,
                options,
                writeResult,
                Instant.now()
        );
        snapshots.put(DEFAULT_SNAPSHOT_ID, entry);
        insertionOrder.add(DEFAULT_SNAPSHOT_ID);
    }

    public ApiDtos.CreateSnapshotResponse createSnapshot(ApiDtos.CreateSnapshotRequest req) throws SQLException {
        long rowCount = req != null && req.rowCount() != null ? req.rowCount() : DEFAULT_SEED_ROWS;
        if (rowCount < 1 || rowCount > MAX_CREATE_ROW_COUNT) {
            throw new IllegalArgumentException(
                    "rowCount must be between 1 and " + MAX_CREATE_ROW_COUNT + ", got: " + rowCount);
        }

        long rowGroupSize = req != null && req.rowGroupSize() != null
                ? req.rowGroupSize()
                : ParquetWriteOptions.DEFAULT_ROW_GROUP_SIZE;
        if (rowGroupSize < 1 || rowGroupSize > MAX_CREATE_ROW_COUNT) {
            throw new IllegalArgumentException(
                    "rowGroupSize must be between 1 and " + MAX_CREATE_ROW_COUNT + ", got: " + rowGroupSize);
        }

        String compRaw = req != null && req.compression() != null && !req.compression().isBlank()
                ? req.compression().trim().toUpperCase(Locale.ROOT)
                : "ZSTD";
        if (!ALLOWED_API_COMPRESSIONS.contains(compRaw)) {
            throw new IllegalArgumentException(
                    "Unsupported compression '" + req.compression() + "'; allowed: ZSTD, SNAPPY, LZ4");
        }
        ParquetWriteOptions.CompressionCodec codec = ParquetWriteOptions.CompressionCodec.valueOf(compRaw);

        List<String> sortBy = req != null && req.sortBy() != null ? req.sortBy() : List.of();
        for (String col : sortBy) {
            if (col == null || !OrderRecord.ALLOWED_COLUMNS.contains(col)) {
                throw new IllegalArgumentException("Unknown or disallowed sortBy column: " + col);
            }
        }

        String displayName = req != null && req.name() != null && !req.name().isBlank()
                ? req.name().trim()
                : "orders-" + rowCount;
        if (displayName.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Snapshot name cannot contain NUL byte");
        }

        String id = allocateUniqueId(displayName);
        Path targetFile = storageDir.resolve(id + ".parquet");

        ParquetWriteOptions options = ParquetWriteOptions.builder()
                .compression(codec)
                .rowGroupSize(rowGroupSize)
                .sortByColumns(sortBy)
                .overwrite(true)
                .build();

        long seed = SyntheticOrderGenerator.DEFAULT_SEED + seedCounter.incrementAndGet();
        WriteResult writeResult = writer.writeStream(
                SyntheticOrderGenerator.iterator(rowCount, seed),
                targetFile,
                options
        );

        SnapshotEntry entry = buildEntry(id, displayName, targetFile, options, writeResult, Instant.now());
        snapshots.put(id, entry);
        insertionOrder.add(id);

        return ApiDtos.CreateSnapshotResponse.from(
                entry.summary(),
                writeResult.elapsedMs(),
                writeResult.rowsPerSecond()
        );
    }

    public List<ApiDtos.SnapshotSummary> listSnapshots() {
        List<String> ids;
        synchronized (insertionOrder) {
            ids = new ArrayList<>(insertionOrder);
        }
        List<ApiDtos.SnapshotSummary> result = new ArrayList<>(ids.size());
        for (String id : ids) {
            SnapshotEntry entry = snapshots.get(id);
            if (entry != null) {
                result.add(entry.summary());
            }
        }
        return List.copyOf(result);
    }

    public Optional<SnapshotEntry> getSnapshot(String id) {
        if (id == null || id.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(snapshots.get(id));
    }

    public SnapshotEntry getRequiredSnapshot(String id) {
        return getSnapshot(id).orElseThrow(() -> new SnapshotNotFoundException(id));
    }

    public int count() {
        return snapshots.size();
    }

    public void deleteSnapshot(String id) {
        SnapshotEntry removed = snapshots.remove(id);
        if (removed == null) {
            throw new SnapshotNotFoundException(id);
        }
        insertionOrder.remove(id);
        try {
            Files.deleteIfExists(removed.parquetPath());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete snapshot Parquet file: " + removed.parquetPath(), e);
        }
    }

    public long countMatchingRows(SnapshotEntry entry, FilterNode effectiveFilter) throws SQLException {
        if (effectiveFilter == null) {
            return inspector.fastTotalRowCount(entry.parquetPath());
        }
        String fromExpression = SafeQueryBuilder.readParquetSource(entry.parquetPath(), false);
        SafeQueryBuilder.BuiltQuery countQuery = entry.queryBuilder().buildCount(fromExpression, effectiveFilter);
        try (DuckDBConnection conn = connectionManager.openSession();
             PreparedStatement ps = conn.prepareStatement(countQuery.sql())) {
            countQuery.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private SnapshotEntry buildEntry(
            String id,
            String name,
            Path parquetFile,
            ParquetWriteOptions options,
            WriteResult writeResult,
            Instant createdAt
    ) throws SQLException {
        ParquetFileOverview overview = inspector.inspect(parquetFile);
        List<ColumnMeta> schema = overview.columns();
        Map<String, ColumnMeta> schemaByName = new LinkedHashMap<>();
        List<ApiDtos.ColumnInfo> columnInfos = new ArrayList<>();
        for (ColumnMeta meta : schema) {
            if (!meta.isRootSchema()) {
                schemaByName.put(meta.name(), meta);
                columnInfos.add(ApiDtos.ColumnInfo.from(meta));
            }
        }
        SafeQueryBuilder qb = SafeQueryBuilder.fromSchema(schema);
        ApiDtos.SnapshotSummary summary = new ApiDtos.SnapshotSummary(
                id,
                name,
                writeResult.rowCount(),
                overview.fileSizeBytes(),
                overview.numRowGroups(),
                options.compression().duckDbName(),
                overview.compressionRatio(),
                options.sortByColumns(),
                List.copyOf(columnInfos),
                createdAt
        );
        return new SnapshotEntry(
                summary,
                parquetFile,
                schema,
                Collections.unmodifiableMap(schemaByName),
                qb
        );
    }

    private synchronized String allocateUniqueId(String displayName) {
        String base = displayName.toLowerCase(Locale.ROOT)
                .replace('ı', 'i')
                .replace('ğ', 'g')
                .replace('ü', 'u')
                .replace('ş', 's')
                .replace('ö', 'o')
                .replace('ç', 'c');
        base = NON_SLUG.matcher(base).replaceAll("-");
        base = base.replaceAll("^-+|-+$", "");
        if (base.isEmpty() || ".".equals(base) || "..".equals(base)) {
            base = "snapshot";
        }
        String candidate = base;
        int suffix = 2;
        while (snapshots.containsKey(candidate)) {
            candidate = base + "-" + (suffix++);
        }
        return candidate;
    }
}
