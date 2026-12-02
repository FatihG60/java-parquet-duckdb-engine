package com.engine.parquetduckdb.config;

import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages the lifecycle of the root {@link DuckDBConnection} and vends isolated,
 * thread-safe session connections via {@link DuckDBConnection#duplicate()}.
 *
 * <p>Each session shares the underlying in-memory/file DuckDB database instance
 * (and its buffer pool, object cache, and metadata cache) while maintaining an
 * independent transaction/temp-table context.
 */
public final class DuckDbConnectionManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DuckDbConnectionManager.class);

    private final DuckDbEngineConfig config;
    private final DuckDBConnection rootConnection;
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private volatile boolean closed;
    private volatile boolean excelExtensionLoaded;

    /**
     * Creates a connection manager with {@link DuckDbEngineConfig#defaults()}.
     */
    public DuckDbConnectionManager() throws SQLException {
        this(DuckDbEngineConfig.defaults());
    }

    /**
     * Creates a connection manager, opens the root DuckDB connection, and applies
     * all engine settings from {@code config}.
     *
     * @param config engine configuration (must not be null)
     * @throws SQLException if opening or configuring the DuckDB connection fails
     */
    public DuckDbConnectionManager(DuckDbEngineConfig config) throws SQLException {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.rootConnection = (DuckDBConnection) DriverManager.getConnection(config.databaseUrl());
        try {
            applyConfiguration(this.rootConnection, config);
        } catch (SQLException | RuntimeException e) {
            try {
                this.rootConnection.close();
            } catch (SQLException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private static void applyConfiguration(DuckDBConnection conn, DuckDbEngineConfig cfg) throws SQLException {
        if (cfg.tempDirectory() != null) {
            try {
                Files.createDirectories(cfg.tempDirectory());
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to create DuckDB temp spill directory: " + cfg.tempDirectory(), e);
            }
        }

        try (Statement st = conn.createStatement()) {
            st.execute("SET threads = " + cfg.threads());
            if (cfg.memoryLimit() != null) {
                st.execute("SET memory_limit = " + DuckDbEngineConfig.toDuckDbSqlLiteral(cfg.memoryLimit()));
            }
            if (cfg.tempDirectory() != null) {
                st.execute("SET temp_directory = " + DuckDbEngineConfig.toDuckDbSqlPathLiteral(cfg.tempDirectory()));
            }
            if (cfg.maxTempDirectorySize() != null) {
                st.execute("SET max_temp_directory_size = "
                        + DuckDbEngineConfig.toDuckDbSqlLiteral(cfg.maxTempDirectorySize()));
            }
            st.execute("SET preserve_insertion_order = " + cfg.preserveInsertionOrder());
            st.execute("SET enable_object_cache = " + cfg.enableObjectCache());
            st.execute("SET parquet_metadata_cache = " + cfg.parquetMetadataCache());
        }

        log.debug("Initialized DuckDB root connection (threads={}, memoryLimit={}, tempDirectory={})",
                cfg.threads(), cfg.memoryLimit(), cfg.tempDirectory());
    }

    /**
     * Returns the immutable configuration used by this manager.
     */
    public DuckDbEngineConfig config() {
        return config;
    }

    /**
     * Returns the underlying root {@link DuckDBConnection}.
     * Prefer {@link #openSession()} for concurrent operations or TEMP TABLE isolation.
     */
    public DuckDBConnection rootConnection() throws SQLException {
        ensureOpen();
        return rootConnection;
    }

    /**
     * Opens a new independent session connection sharing the same DuckDB database instance
     * via {@link DuckDBConnection#duplicate()}. Callers must close the returned connection.
     *
     * @return a duplicated {@link DuckDBConnection}
     * @throws SQLException if the manager is closed or duplication fails
     */
    public DuckDBConnection openSession() throws SQLException {
        lifecycleLock.lock();
        try {
            ensureOpen();
            return rootConnection.duplicate();
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Executes a SQL statement on the root connection under lifecycle synchronization.
     */
    public void executeOnRoot(String sql) throws SQLException {
        Objects.requireNonNull(sql, "sql must not be null");
        lifecycleLock.lock();
        try {
            ensureOpen();
            try (Statement st = rootConnection.createStatement()) {
                st.execute(sql);
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Ensures DuckDB's native {@code excel} extension is loaded on the database instance.
     * Tries {@code LOAD excel} first (works offline when pre-installed) and falls back to
     * {@code INSTALL excel; LOAD excel}.
     */
    public void ensureExcelExtensionLoaded() throws SQLException {
        if (excelExtensionLoaded) {
            return;
        }
        lifecycleLock.lock();
        try {
            ensureOpen();
            if (excelExtensionLoaded) {
                return;
            }
            try (Statement st = rootConnection.createStatement()) {
                try {
                    st.execute("LOAD excel");
                } catch (SQLException loadErr) {
                    log.debug("DuckDB excel extension not yet loaded locally; installing and loading: {}",
                            loadErr.getMessage());
                    st.execute("INSTALL excel");
                    st.execute("LOAD excel");
                }
            }
            excelExtensionLoaded = true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Returns {@code true} if this manager has been closed.
     */
    public boolean isClosed() {
        return closed;
    }

    private void ensureOpen() throws SQLException {
        if (closed || rootConnection.isClosed()) {
            throw new SQLException("DuckDbConnectionManager is closed");
        }
    }

    @Override
    public void close() throws SQLException {
        lifecycleLock.lock();
        try {
            if (!closed) {
                closed = true;
                if (!rootConnection.isClosed()) {
                    rootConnection.close();
                }
            }
        } finally {
            lifecycleLock.unlock();
        }
    }
}
