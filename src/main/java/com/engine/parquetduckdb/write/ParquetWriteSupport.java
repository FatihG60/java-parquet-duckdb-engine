package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.model.OrderRecord;
import org.duckdb.DuckDBAppender;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Shared internal helpers for SQL COPY option construction, atomic file/directory commits,
 * identifier quoting, and {@link OrderRecord} appender binding.
 */
final class ParquetWriteSupport {

    private ParquetWriteSupport() {
    }

    static String newTempTableName(String prefix) {
        return prefix + "_" + UUID.randomUUID().toString().replace("-", "");
    }

    static String quoteIdentifier(String identifier) {
        String valid = ParquetWriteOptions.validateIdentifier(identifier);
        return "\"" + valid + "\"";
    }

    static String buildOrderByClause(List<String> sortByColumns) {
        if (sortByColumns == null || sortByColumns.isEmpty()) {
            return "";
        }
        return sortByColumns.stream()
                .map(ParquetWriteSupport::quoteIdentifier)
                .collect(Collectors.joining(", ", " ORDER BY ", ""));
    }

    static String buildCopyOptionsClause(ParquetWriteOptions options, boolean allowPartitionBy) {
        StringBuilder sb = new StringBuilder();
        sb.append("FORMAT PARQUET");
        sb.append(", COMPRESSION ").append(options.compression().duckDbName());
        if (options.compression() == ParquetWriteOptions.CompressionCodec.ZSTD && options.zstdLevel() != null) {
            sb.append(", COMPRESSION_LEVEL ").append(options.zstdLevel());
        }
        sb.append(", ROW_GROUP_SIZE ").append(options.rowGroupSize());
        if (allowPartitionBy && !options.partitionByColumns().isEmpty()) {
            String cols = options.partitionByColumns().stream()
                    .map(ParquetWriteSupport::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            sb.append(", PARTITION_BY (").append(cols).append(")");
            if (options.overwrite()) {
                sb.append(", OVERWRITE_OR_IGNORE true");
            }
        }
        return sb.toString();
    }

    static String buildCopySql(String selectSql, Path destinationPath, ParquetWriteOptions options, boolean allowPartitionBy) {
        String orderedQuery = appendOrderByIfConfigured(selectSql, options.sortByColumns());
        return "COPY (" + orderedQuery + ") TO "
                + DuckDbEngineConfig.toDuckDbSqlPathLiteral(destinationPath)
                + " (" + buildCopyOptionsClause(options, allowPartitionBy) + ")";
    }

    static String appendOrderByIfConfigured(String selectSql, List<String> sortByColumns) {
        if (sortByColumns == null || sortByColumns.isEmpty()) {
            return selectSql;
        }
        return "SELECT * FROM (" + selectSql + ") AS _parquet_sort_src" + buildOrderByClause(sortByColumns);
    }

    static void appendOrderRecord(DuckDBAppender appender, OrderRecord record) throws SQLException {
        appender.beginRow();
        appender.append(record.id());
        appender.append(record.eventId());
        appender.append(record.tenantId());
        appender.append(record.status());
        appender.append(record.region());
        if (record.customerName() == null) {
            appender.appendNull();
        } else {
            appender.append(record.customerName());
        }
        appender.append(record.amount());
        if (record.discountRate() == null) {
            appender.appendNull();
        } else {
            appender.append(record.discountRate().doubleValue());
        }
        appender.append(record.itemCount());
        appender.append(record.priority());
        appender.append(record.createdAt());
        appender.append(record.orderDate());
        if (record.metadataJson() == null) {
            appender.appendNull();
        } else {
            appender.append(record.metadataJson());
        }
        appender.endRow();
    }

    static void ensureTargetWritable(Path targetPath, boolean overwrite) throws IOException {
        Objects.requireNonNull(targetPath, "targetPath must not be null");
        Path normalized = targetPath.toAbsolutePath().normalize();
        if (!overwrite && Files.exists(normalized)) {
            throw new FileAlreadyExistsException("Target path already exists and overwrite=false: " + normalized);
        }
        Path parent = normalized.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
    }

    static Path createTempSiblingFile(Path targetPath, String suffix) throws IOException {
        Path normalized = targetPath.toAbsolutePath().normalize();
        Path parent = normalized.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        String fileName = normalized.getFileName().toString();
        String tempName = "." + fileName + "." + UUID.randomUUID() + suffix;
        return parent == null ? Path.of(tempName) : parent.resolve(tempName);
    }

    static Path createTempSiblingDirectory(Path targetDir, String prefix) throws IOException {
        Path normalized = targetDir.toAbsolutePath().normalize();
        Path parent = normalized.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        String tempName = "." + prefix + "-" + UUID.randomUUID();
        Path staging = parent == null ? Path.of(tempName) : parent.resolve(tempName);
        Files.createDirectories(staging);
        return staging;
    }

    /**
     * Atomically moves {@code tempPath} to {@code targetPath}, falling back to non-atomic
     * {@code REPLACE_EXISTING} only when the underlying filesystem does not support {@code ATOMIC_MOVE}.
     */
    static void atomicMove(Path tempPath, Path targetPath, boolean overwrite) throws IOException {
        Path normalizedTarget = targetPath.toAbsolutePath().normalize();
        if (!overwrite && Files.exists(normalizedTarget)) {
            throw new FileAlreadyExistsException("Target already exists and overwrite=false: " + normalizedTarget);
        }
        try {
            if (overwrite) {
                Files.move(tempPath, normalizedTarget,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(tempPath, normalizedTarget, StandardCopyOption.ATOMIC_MOVE);
            }
        } catch (AtomicMoveNotSupportedException | UnsupportedOperationException e) {
            if (overwrite) {
                Files.move(tempPath, normalizedTarget, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(tempPath, normalizedTarget);
            }
        }
    }

    /**
     * Atomically commits a staged directory to {@code targetDir}. If {@code targetDir} already exists
     * and {@code overwrite} is true, swaps via a sibling backup directory so no partial state is exposed.
     */
    static void commitDirectory(Path stagingDir, Path targetDir, boolean overwrite) throws IOException {
        Path normalizedTarget = targetDir.toAbsolutePath().normalize();
        if (!overwrite && Files.exists(normalizedTarget)) {
            throw new FileAlreadyExistsException("Target directory already exists and overwrite=false: " + normalizedTarget);
        }
        Path backupDir = null;
        if (Files.exists(normalizedTarget)) {
            backupDir = createTempSiblingDirectory(normalizedTarget, "backup");
            deleteRecursivelyQuietly(backupDir);
            atomicMove(normalizedTarget, backupDir, true);
        }
        try {
            atomicMove(stagingDir, normalizedTarget, overwrite);
            if (backupDir != null) {
                deleteRecursivelyQuietly(backupDir);
            }
        } catch (IOException | RuntimeException e) {
            if (backupDir != null && Files.exists(backupDir) && !Files.exists(normalizedTarget)) {
                try {
                    atomicMove(backupDir, normalizedTarget, true);
                } catch (IOException restoreEx) {
                    e.addSuppressed(restoreEx);
                }
            }
            throw e;
        }
    }

    static void deleteIfExistsQuietly(Path path) {
        if (path == null) {
            return;
        }
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // Best-effort cleanup of temp artifacts
        }
    }

    static void deleteRecursivelyQuietly(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(ParquetWriteSupport::deleteIfExistsQuietly);
        } catch (IOException ignored) {
            // Best-effort cleanup of staging directories
        }
    }

    static long computeDirectoryParquetSize(Path root) throws IOException {
        if (!Files.exists(root)) {
            return 0L;
        }
        if (Files.isRegularFile(root)) {
            return Files.size(root);
        }
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile)
                    .mapToLong(p -> {
                        try {
                            return Files.size(p);
                        } catch (IOException e) {
                            return 0L;
                        }
                    })
                    .sum();
        }
    }

    static List<Path> listParquetFilesSorted(Path root) throws IOException {
        if (!Files.exists(root)) {
            return List.of();
        }
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".parquet"))
                    .sorted()
                    .toList();
        }
    }

    static void dropTempTableQuietly(Statement st, String tableName) {
        if (st == null || tableName == null) {
            return;
        }
        try {
            st.execute("DROP TABLE IF EXISTS " + tableName);
        } catch (SQLException ignored) {
            // Session close also cleans up TEMP tables
        }
    }
}
