package com.engine.parquetduckdb.write;

import com.engine.parquetduckdb.config.DuckDbConnectionManager;
import com.engine.parquetduckdb.config.DuckDbEngineConfig;
import com.engine.parquetduckdb.model.OrderRecord;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Path B: Out-of-core bounded-RAM multi-part and Hive-partitioned Parquet writer.
 *
 * <p>Flushes independent {@code part-00000.parquet} chunks every {@code chunkFlushSize} rows and
 * immediately drops the {@code TEMP TABLE} after each chunk so DuckDB heap/buffer memory stays
 * strictly bounded regardless of total input cardinality.
 *
 * <p>Supports three modes:
 * <ul>
 *   <li>{@link #writeChunkedParts}: emits {@code part-00000.parquet}, {@code part-00001.parquet}, ... into an output directory</li>
 *   <li>{@link #writeOutOfCoreSorted}: stages bounded chunks, then runs an out-of-core DuckDB merge-sort
 *       ({@code COPY (SELECT * FROM read_parquet('.../part-*.parquet') ORDER BY ...)}) into a single atomic output</li>
 *   <li>{@link #writeHivePartitioned}: stages bounded chunks and emits a Hive-partitioned directory via {@code PARTITION_BY}</li>
 * </ul>
 */
public final class ChunkedMultiFileParquetWriter {

    private static final Logger log = LoggerFactory.getLogger(ChunkedMultiFileParquetWriter.class);

    private final DuckDbConnectionManager connectionManager;

    public ChunkedMultiFileParquetWriter(DuckDbConnectionManager connectionManager) {
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
    }

    /**
     * Streams {@link OrderRecord} elements into bounded-RAM {@code part-00000.parquet}, {@code part-00001.parquet}, ...
     * files inside {@code outputDir} using default options.
     */
    public WriteResult writeChunkedParts(Stream<OrderRecord> records, Path outputDir) throws SQLException {
        return writeChunkedParts(records, outputDir, ParquetWriteOptions.defaults());
    }

    /**
     * Streams {@link OrderRecord} elements into bounded-RAM {@code part-00000.parquet}, {@code part-00001.parquet}, ...
     * files inside {@code outputDir}.
     */
    public WriteResult writeChunkedParts(Stream<OrderRecord> records, Path outputDir, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        return writeChunkedParts(records.iterator(), outputDir, options);
    }

    /**
     * Streams an {@link Iterator} of {@link OrderRecord} into bounded-RAM {@code part-00000.parquet} files inside {@code outputDir}.
     */
    public WriteResult writeChunkedParts(Iterator<OrderRecord> records, Path outputDir) throws SQLException {
        return writeChunkedParts(records, outputDir, ParquetWriteOptions.defaults());
    }

    /**
     * Streams an {@link Iterator} of {@link OrderRecord} into independent {@code part-00000.parquet} chunks,
     * dropping the session {@code TEMP TABLE} after every chunk to guarantee bounded RAM, then commits atomically.
     */
    public WriteResult writeChunkedParts(Iterator<OrderRecord> records, Path outputDir, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        Objects.requireNonNull(outputDir, "outputDir must not be null");
        Objects.requireNonNull(options, "options must not be null");

        validateOrderColumns(options);

        long startNanos = System.nanoTime();
        Path normalizedDir = outputDir.toAbsolutePath().normalize();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedDir, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output directory: " + normalizedDir, e);
        }

        Path stagingDir = null;
        boolean committed = false;

        try {
            stagingDir = ParquetWriteSupport.createTempSiblingDirectory(normalizedDir, "parts-stage");
            ChunkStageSummary stage = writeChunksToDirectory(records, stagingDir, options, true);

            ParquetWriteSupport.commitDirectory(stagingDir, normalizedDir, options.overwrite());
            committed = true;

            List<Path> finalParts = ParquetWriteSupport.listParquetFilesSorted(normalizedDir);
            long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedDir);
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;

            log.debug("Chunked writer committed {} rows across {} parts in {} ({} bytes) in {} ms",
                    stage.totalRows(), finalParts.size(), normalizedDir, totalBytes, elapsedMs);
            return new WriteResult(normalizedDir, finalParts, stage.totalRows(), totalBytes, elapsedMs, options.compression());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write chunked Parquet parts to: " + normalizedDir, e);
        } finally {
            if (!committed && stagingDir != null) {
                ParquetWriteSupport.deleteRecursivelyQuietly(stagingDir);
            }
        }
    }

    /**
     * Out-of-core bounded-RAM write + merge-sort into a single Parquet file (or Hive directory if
     * {@code partitionByColumns} is non-empty) using default options.
     */
    public WriteResult writeOutOfCoreSorted(Stream<OrderRecord> records, Path outputPath) throws SQLException {
        return writeOutOfCoreSorted(records, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Out-of-core bounded-RAM write + merge-sort into a single Parquet file (or Hive directory if
     * {@code partitionByColumns} is non-empty).
     */
    public WriteResult writeOutOfCoreSorted(Stream<OrderRecord> records, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        return writeOutOfCoreSorted(records.iterator(), outputPath, options);
    }

    /**
     * Out-of-core bounded-RAM write + merge-sort using default options.
     */
    public WriteResult writeOutOfCoreSorted(Iterator<OrderRecord> records, Path outputPath) throws SQLException {
        return writeOutOfCoreSorted(records, outputPath, ParquetWriteOptions.defaults());
    }

    /**
     * Streams rows in {@code chunkFlushSize} chunks to disk (dropping the {@code TEMP TABLE} after each chunk),
     * then executes an out-of-core DuckDB merge-sort over {@code read_parquet('.../part-*.parquet')} into an
     * atomic final output.
     */
    public WriteResult writeOutOfCoreSorted(Iterator<OrderRecord> records, Path outputPath, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        Objects.requireNonNull(options, "options must not be null");

        validateOrderColumns(options);

        long startNanos = System.nanoTime();
        Path normalizedOutput = outputPath.toAbsolutePath().normalize();
        boolean partitioned = !options.partitionByColumns().isEmpty();

        try {
            ParquetWriteSupport.ensureTargetWritable(normalizedOutput, options.overwrite());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot prepare output path: " + normalizedOutput, e);
        }

        Path chunkScratchDir = null;
        Path finalStage = null;
        boolean committed = false;

        try {
            chunkScratchDir = createChunkScratchDir(normalizedOutput);
            // Uncompressed or fast parts? Respect user codec or write parts directly; DuckDB reads parts cleanly.
            ChunkStageSummary stage = writeChunksToDirectory(records, chunkScratchDir, options, false);

            String partsGlob = DuckDbEngineConfig.toDuckDbSqlPath(chunkScratchDir) + "/part-*.parquet";
            String mergeSelect = "SELECT * FROM read_parquet('" + partsGlob + "')";

            try (DuckDBConnection conn = connectionManager.openSession();
                 Statement st = conn.createStatement()) {
                if (partitioned) {
                    finalStage = ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "hive-merge-stage");
                    String copySql = ParquetWriteSupport.buildCopySql(mergeSelect, finalStage, options, true);
                    st.execute(copySql);
                    ParquetWriteSupport.commitDirectory(finalStage, normalizedOutput, options.overwrite());
                    committed = true;

                    List<Path> partFiles = ParquetWriteSupport.listParquetFilesSorted(normalizedOutput);
                    long totalBytes = ParquetWriteSupport.computeDirectoryParquetSize(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    return new WriteResult(normalizedOutput, partFiles, stage.totalRows(), totalBytes, elapsedMs, options.compression());
                } else {
                    finalStage = ParquetWriteSupport.createTempSiblingFile(normalizedOutput, ".tmp.parquet");
                    String copySql = ParquetWriteSupport.buildCopySql(mergeSelect, finalStage, options, false);
                    st.execute(copySql);
                    ParquetWriteSupport.atomicMove(finalStage, normalizedOutput, options.overwrite());
                    committed = true;

                    long totalBytes = Files.size(normalizedOutput);
                    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    log.debug("Out-of-core merge-sort wrote {} rows from {} chunks to {} ({} bytes) in {} ms",
                            stage.totalRows(), stage.partCount(), normalizedOutput, totalBytes, elapsedMs);
                    return new WriteResult(normalizedOutput, List.of(normalizedOutput), stage.totalRows(), totalBytes, elapsedMs, options.compression());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed during out-of-core merge-sort write to: " + normalizedOutput, e);
        } finally {
            ParquetWriteSupport.deleteRecursivelyQuietly(chunkScratchDir);
            if (!committed && finalStage != null) {
                if (partitioned) {
                    ParquetWriteSupport.deleteRecursivelyQuietly(finalStage);
                } else {
                    ParquetWriteSupport.deleteIfExistsQuietly(finalStage);
                }
            }
        }
    }

    /**
     * Streams {@link OrderRecord} elements using bounded RAM into a Hive-partitioned directory tree
     * using {@code options.partitionByColumns()}.
     */
    public WriteResult writeHivePartitioned(Stream<OrderRecord> records, Path outputDir, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(records, "records must not be null");
        return writeHivePartitioned(records.iterator(), outputDir, options);
    }

    /**
     * Streams an {@link Iterator} of {@link OrderRecord} using bounded RAM into a Hive-partitioned directory tree
     * using {@code options.partitionByColumns()}.
     */
    public WriteResult writeHivePartitioned(Iterator<OrderRecord> records, Path outputDir, ParquetWriteOptions options)
            throws SQLException {
        Objects.requireNonNull(options, "options must not be null");
        if (options.partitionByColumns().isEmpty()) {
            throw new IllegalArgumentException("writeHivePartitioned requires non-empty partitionByColumns");
        }
        return writeOutOfCoreSorted(records, outputDir, options);
    }

    private ChunkStageSummary writeChunksToDirectory(
            Iterator<OrderRecord> records,
            Path targetDir,
            ParquetWriteOptions options,
            boolean sortEachChunk
    ) throws SQLException {
        long totalRows = 0L;
        int partIndex = 0;

        try (DuckDBConnection conn = connectionManager.openSession();
             Statement st = conn.createStatement()) {

            // Ensure at least one schema-valid part file exists even for an empty iterator
            if (!records.hasNext()) {
                Path partFile = targetDir.resolve(String.format("part-%05d.parquet", partIndex++));
                flushSingleChunk(conn, st, records, 0, partFile, options, sortEachChunk);
                return new ChunkStageSummary(0L, partIndex);
            }

            while (records.hasNext()) {
                Path partFile = targetDir.resolve(String.format("part-%05d.parquet", partIndex++));
                long chunkRows = flushSingleChunk(conn, st, records, options.chunkFlushSize(), partFile, options, sortEachChunk);
                totalRows += chunkRows;
            }
        }
        return new ChunkStageSummary(totalRows, partIndex);
    }

    private long flushSingleChunk(
            DuckDBConnection conn,
            Statement st,
            Iterator<OrderRecord> records,
            int maxRows,
            Path partFile,
            ParquetWriteOptions options,
            boolean sortChunk
    ) throws SQLException {
        String tempTable = ParquetWriteSupport.newTempTableName("tmp_chunk");
        st.execute(OrderRecord.createTempTableDdl(tempTable));
        try {
            long chunkRows = 0L;
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, tempTable)) {
                while (chunkRows < maxRows && records.hasNext()) {
                    OrderRecord record = Objects.requireNonNull(records.next(), "OrderRecord element must not be null");
                    ParquetWriteSupport.appendOrderRecord(appender, record);
                    chunkRows++;
                }
                appender.flush();
            }

            List<String> sortCols = sortChunk ? options.sortByColumns() : List.of();
            String selectSql = ParquetWriteSupport.appendOrderByIfConfigured("SELECT * FROM " + tempTable, sortCols);
            String copySql = "COPY (" + selectSql + ") TO "
                    + DuckDbEngineConfig.toDuckDbSqlPathLiteral(partFile)
                    + " (" + ParquetWriteSupport.buildCopyOptionsClause(options, false) + ")";
            st.execute(copySql);
            return chunkRows;
        } finally {
            // Immediately release TEMP TABLE memory before starting next chunk
            ParquetWriteSupport.dropTempTableQuietly(st, tempTable);
        }
    }

    private Path createChunkScratchDir(Path normalizedOutput) throws IOException {
        Path configuredTemp = connectionManager.config().tempDirectory();
        if (configuredTemp != null) {
            Files.createDirectories(configuredTemp);
            return Files.createTempDirectory(configuredTemp, "parquet-chunks-");
        }
        return ParquetWriteSupport.createTempSiblingDirectory(normalizedOutput, "chunks-stage");
    }

    private static void validateOrderColumns(ParquetWriteOptions options) {
        for (String col : options.sortByColumns()) {
            if (!OrderRecord.ALLOWED_COLUMNS.contains(col)) {
                throw new IllegalArgumentException("sortByColumns references unknown OrderRecord column: " + col);
            }
        }
        for (String col : options.partitionByColumns()) {
            if (!OrderRecord.ALLOWED_COLUMNS.contains(col)) {
                throw new IllegalArgumentException("partitionByColumns references unknown OrderRecord column: " + col);
            }
        }
    }

    private record ChunkStageSummary(long totalRows, int partCount) {
    }
}
