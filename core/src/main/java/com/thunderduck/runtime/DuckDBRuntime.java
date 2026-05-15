package com.thunderduck.runtime;

import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBDriver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * DuckDB runtime - owns a single DuckDB connection.
 *
 * <p>Each DuckDBRuntime instance manages one DuckDB connection. The runtime
 * is responsible for creating, configuring, and closing the connection.
 *
 * <p>Typical usage in session-scoped context:
 * <pre>{@code
 * // Create runtime for a session
 * DuckDBRuntime runtime = DuckDBRuntime.create("jdbc:duckdb::memory:session_123");
 *
 * // Use connection for queries
 * Connection conn = runtime.getConnection();
 * // ... execute queries ...
 *
 * // Close when session ends
 * runtime.close();
 * }</pre>
 *
 * <p>Test usage:
 * <pre>{@code
 * @BeforeEach
 * void setup() {
 *     runtime = DuckDBRuntime.create("jdbc:duckdb::memory:test_" + System.nanoTime());
 * }
 *
 * @AfterEach
 * void teardown() {
 *     runtime.close();
 * }
 * }</pre>
 */
public class DuckDBRuntime implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(DuckDBRuntime.class);

    /** Default JDBC URL for named in-memory database */
    public static final String DEFAULT_JDBC_URL = "jdbc:duckdb::memory:thunderduck";

    private final String jdbcUrl;
    private final DuckDBConnection connection;
    private final HardwareProfile hardware;
    private volatile boolean closed = false;
    /**
     * True once the bundled {@code duckdb_delta} extension has been loaded from
     * classpath resources. Used by {@link #loadCommunityExtensions} to skip a
     * second {@code LOAD 'delta'} from the public community-extensions repo,
     * which would conflict with the bundled binary already registered.
     */
    private boolean bundledDeltaLoaded = false;

    /**
     * Private constructor - use create() factory method.
     *
     * @param jdbcUrl JDBC URL for DuckDB connection
     * @throws SQLException if connection fails
     */
    private DuckDBRuntime(String jdbcUrl) throws SQLException {
        this.jdbcUrl = jdbcUrl;
        this.hardware = HardwareProfile.detect();

        logger.info("Creating DuckDB runtime with URL: {}", jdbcUrl);

        // Configure connection properties for streaming results and unsigned extensions
        // This enables true streaming where results are not fully materialized
        // before iteration begins - critical for memory-efficient large result handling
        Properties props = new Properties();
        props.setProperty(DuckDBDriver.JDBC_STREAM_RESULTS, "true");
        props.setProperty("allow_unsigned_extensions", "true");

        // Create and configure connection with streaming enabled
        Connection rawConn = DriverManager.getConnection(jdbcUrl, props);
        this.connection = rawConn.unwrap(DuckDBConnection.class);
        configureConnection();

        // Load extensions based on configured compatibility mode
        SparkCompatMode.Mode mode = SparkCompatMode.getConfiguredMode();
        switch (mode) {
            case RELAXED -> logger.info("Relaxed Spark compatibility mode - extension loading skipped");
            case STRICT -> {
                boolean strictLoaded = loadBundledExtensions();
                SparkCompatMode.setExtensionLoaded(strictLoaded);
                if (!strictLoaded) {
                    throw new SQLException(
                        "Strict Spark compatibility mode requires the thdck_spark_funcs extension, " +
                        "but it could not be loaded. Build with: mvn clean package -DskipTests -Pbuild-extension");
                }
                logger.info("Strict Spark compatibility mode - extension loaded");
            }
            case AUTO -> {
                boolean autoLoaded = loadBundledExtensions();
                SparkCompatMode.setExtensionLoaded(autoLoaded);
                if (autoLoaded) {
                    logger.info("Strict Spark compatibility mode - extension loaded");
                } else {
                    logger.info("Relaxed Spark compatibility mode - extension not available");
                }
            }
        }

        loadCommunityExtensions();
        configureS3CredentialChain(System.getenv("THUNDERDUCK_S3_CREDENTIAL_CHAIN"));

        logger.info("DuckDB runtime initialized with streaming results enabled");
    }

    /**
     * Configure connection for optimal performance.
     *
     * <p>Configuration includes:
     * <ul>
     *   <li>Memory limit based on hardware profile</li>
     *   <li>Thread count based on available cores</li>
     *   <li>jemalloc background threads for 8+ core machines (Linux only)</li>
     *   <li>Spark-compatible NULL ordering</li>
     * </ul>
     *
     * @see <a href="https://duckdb.org/docs/stable/core_extensions/jemalloc">DuckDB jemalloc docs</a>
     */
    private void configureConnection() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            // Set memory limit based on hardware
            stmt.execute(String.format("SET memory_limit='%s'",
                hardware.recommendedMemoryLimit()));

            // Set thread count
            stmt.execute(String.format("SET threads=%d",
                hardware.recommendedThreadCount()));

            // Enable jemalloc background threads on 8+ core Linux machines
            // This improves allocation performance by allowing background threads
            // to handle memory purging without blocking foreground operations.
            // jemalloc is enabled by default on Linux; this setting enables its
            // background thread feature for asynchronous memory management.
            // See: https://duckdb.org/docs/stable/core_extensions/jemalloc#configuration
            if (hardware.cpuCores() >= 8 && isLinux()) {
                stmt.execute("SET allocator_background_threads=true");
                logger.debug("Enabled jemalloc background threads (8+ cores on Linux)");
            }

            // Enable progress bar for long queries
            stmt.execute("SET enable_progress_bar=false");

            // Ensure insertion order is preserved
            stmt.execute("SET preserve_insertion_order=true");

            // Set NULL ordering to match Spark SQL
            stmt.execute("SET default_null_order='NULLS FIRST'");

            // Set timezone to match the JVM system timezone so that DuckDB
            // TIMESTAMPTZ functions (hour, dayofweek, date_trunc, etc.)
            // return results in the local timezone, matching Spark behavior.
            stmt.execute(String.format("SET TimeZone='%s'",
                java.util.TimeZone.getDefault().getID()));

            // Register Spark-compatible UDF macros not available natively in DuckDB
            registerSparkCompatMacros(stmt);

            logger.info("DuckDB configured: {}", hardware);
        }
    }

    /**
     * Register Spark-compatible SQL macros for functions not available natively in DuckDB.
     *
     * <p>These macros provide Spark-equivalent behavior for functions like initcap()
     * that DuckDB does not have built-in. They are created as OR REPLACE to be idempotent.
     *
     * @param stmt the statement to execute DDL on
     * @throws SQLException if macro creation fails
     */
    private void registerSparkCompatMacros(Statement stmt) throws SQLException {
        // initcap: capitalize first letter of each word (word boundary = whitespace only)
        // Spark's initcap treats only whitespace as word boundaries (not commas, etc.).
        // Implementation: iterate character by character; if preceding char is a space
        // (or position is first), uppercase current char; otherwise lowercase.
        stmt.execute(
            "CREATE OR REPLACE MACRO initcap(s) AS " +
            "CASE WHEN s IS NULL THEN NULL ELSE (" +
            "SELECT string_agg(" +
            "CASE " +
            "WHEN i = 1 OR substring(lower(s), i-1, 1) = ' ' " +
            "THEN upper(substring(lower(s), i, 1)) " +
            "ELSE substring(lower(s), i, 1) " +
            "END, '' ORDER BY i) " +
            "FROM generate_series(1, length(s)) AS t(i)) END"
        );
        logger.debug("Registered Spark-compatible macros (initcap)");
    }

    /**
     * Check if running on Linux (where jemalloc is available by default).
     *
     * @return true if the OS is Linux
     */
    private boolean isLinux() {
        String os = System.getProperty("os.name", "").toLowerCase();
        return os.contains("linux");
    }

    /**
     * Create a new DuckDBRuntime with the default JDBC URL.
     *
     * @return new DuckDBRuntime instance
     * @throws RuntimeException if connection fails
     */
    public static DuckDBRuntime create() {
        return create(DEFAULT_JDBC_URL);
    }

    /**
     * Create a new DuckDBRuntime with custom JDBC URL.
     *
     * @param jdbcUrl JDBC URL (e.g., "jdbc:duckdb::memory:session123")
     * @return new DuckDBRuntime instance
     * @throws RuntimeException if connection fails
     */
    public static DuckDBRuntime create(String jdbcUrl) {
        try {
            return new DuckDBRuntime(jdbcUrl);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to create DuckDB runtime: " + jdbcUrl, e);
        }
    }

    /**
     * Create a new DuckDBRuntime with a persistent on-disk database.
     *
     * <p>The database file will be created if it doesn't exist.
     * Data persists across runtime restarts.
     *
     * @param dbPath path to the DuckDB database file (e.g., "/path/to/database.duckdb")
     * @return new DuckDBRuntime instance
     * @throws RuntimeException if connection fails
     */
    public static DuckDBRuntime createPersistent(String dbPath) {
        String jdbcUrl = "jdbc:duckdb:" + dbPath;
        logger.info("Creating persistent DuckDB runtime at: {}", dbPath);
        return create(jdbcUrl);
    }

    /**
     * Get the underlying DuckDB connection.
     *
     * <p>The connection is managed by the runtime - callers should NOT close it.
     *
     * @return the DuckDB connection
     * @throws IllegalStateException if runtime is closed
     */
    public DuckDBConnection getConnection() {
        if (closed) {
            throw new IllegalStateException("DuckDB runtime is closed");
        }
        return connection;
    }

    /**
     * Get the JDBC URL used by this runtime.
     *
     * @return the JDBC URL
     */
    public String getJdbcUrl() {
        return jdbcUrl;
    }

    /**
     * Check if this runtime is closed.
     *
     * @return true if closed
     */
    public boolean isClosed() {
        return closed;
    }

    /**
     * Returns whether the bundled {@code duckdb_delta} extension was loaded
     * successfully on startup. Package-private for tests.
     */
    boolean isBundledDeltaLoaded() {
        return bundledDeltaLoaded;
    }

    /**
     * Load bundled extensions from classpath resources.
     *
     * <p>This method queries the DuckDB platform (e.g., "linux_amd64") and attempts
     * to load two bundled extensions for that platform:
     * <ol>
     *   <li>{@code thdck_spark_funcs} — Spark-precision numerical functions. The
     *       return value reflects whether this one loaded (used by SparkCompatMode
     *       to gate strict-mode behavior).</li>
     *   <li>{@code duckdb_delta} — our build of duckdb/duckdb-delta from upstream
     *       main. Loaded independently of the return value; a side-effect-only
     *       flag ({@link #bundledDeltaLoaded}) tells {@link #loadCommunityExtensions}
     *       to skip a conflicting community {@code LOAD 'delta'}.</li>
     * </ol>
     *
     * @return true if thdck_spark_funcs was loaded successfully, false otherwise.
     *         (The delta load is intentionally NOT folded into the return value
     *         so existing SparkCompatMode semantics don't change.)
     */
    private boolean loadBundledExtensions() {
        try {
            // Query PRAGMA platform to get OS/arch string
            String platform;
            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("PRAGMA platform")) {
                if (!rs.next()) {
                    logger.warn("Could not determine platform via PRAGMA platform");
                    return false;
                }
                platform = rs.getString(1);
            }

            logger.debug("Detected platform: {}", platform);

            boolean sparkFuncsLoaded = loadExtensionResource(platform, "thdck_spark_funcs");

            // Try to load the bundled delta extension. The resource MUST be named
            // `delta.duckdb_extension` because DuckDB derives the expected entrypoint
            // function (`delta_duckdb_cpp_init`) from the filename stem — renaming
            // the file breaks LOAD with an entrypoint-not-found error. Absence is
            // non-fatal — falls through to the community delta via THUNDERDUCK_EXTENSIONS.
            bundledDeltaLoaded = loadExtensionResource(platform, "delta");
            if (bundledDeltaLoaded) {
                logger.info("Bundled delta extension loaded for platform {}", platform);
            }

            return sparkFuncsLoaded;
        } catch (SQLException e) {
            logger.warn("Failed to load bundled extensions: {}", e.getMessage());
            return false;
        }
    }

    /**
     * Load community DuckDB extensions listed in the {@code THUNDERDUCK_EXTENSIONS} env var.
     *
     * <p>Expected format: comma-separated extension names, e.g.
     * {@code "delta,iceberg,unity_catalog"}. Failures are non-fatal — the server
     * degrades gracefully if an extension is absent (e.g., outside the Docker image).
     *
     * <p>In the Docker image the entrypoint sets this env var by default to enable the
     * pre-installed community extensions at startup.
     */
    private void loadCommunityExtensions() {
        String extEnv = System.getenv("THUNDERDUCK_EXTENSIONS");
        if (extEnv == null || extEnv.isBlank()) {
            return;
        }
        for (String ext : extEnv.split(",")) {
            String name = ext.strip();
            if (name.isEmpty()) continue;
            // Skip community 'delta' if the bundled duckdb_delta is already loaded.
            // Both register the same `delta_scan` function — a second LOAD with a
            // different binary would error out, and even a successful second load
            // would mask which version's behavior is in effect.
            if ("delta".equalsIgnoreCase(name) && bundledDeltaLoaded) {
                logger.debug("Skipping community 'delta' LOAD — bundled duckdb_delta is active");
                continue;
            }
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("LOAD '" + name + "'");
                logger.info("Community extension '{}' loaded", name);
            } catch (SQLException e) {
                logger.warn("Community extension '{}' could not be loaded: {}", name, e.getMessage());
            }
        }
    }

    /**
     * Configures DuckDB S3 access using the credential_chain provider.
     *
     * <p>When {@code THUNDERDUCK_S3_CREDENTIAL_CHAIN} is set to {@code "true"},
     * this method installs and loads the {@code httpfs} and {@code aws} extensions,
     * then creates an S3 secret with the {@code credential_chain} provider. The
     * credential chain resolves credentials from environment variables, config files,
     * and instance metadata — including IRSA (IAM Roles for Service Accounts) on EKS
     * via the {@code AWS_ROLE_ARN} and {@code AWS_WEB_IDENTITY_TOKEN_FILE} env vars.
     *
     * <p>Failures are non-fatal; the server starts without S3 access if extensions
     * are unavailable.
     */
    /**
     * Package-private for testability — called from constructor with env var value.
     */
    void configureS3CredentialChain(String enabled) {
        if (!"true".equalsIgnoreCase(enabled)) {
            return;
        }

        String[] setup = {
            "INSTALL httpfs",
            "LOAD httpfs",
            "INSTALL aws",
            "LOAD aws",
            "CREATE SECRET (TYPE S3, PROVIDER credential_chain)"
        };

        try (Statement stmt = connection.createStatement()) {
            for (String sql : setup) {
                stmt.execute(sql);
                logger.debug("S3 credential chain: {}", sql);
            }
            logger.info("S3 credential_chain configured — AWS credentials resolved automatically");
        } catch (SQLException e) {
            logger.warn("S3 credential_chain setup failed: {}. S3 reads may not work.", e.getMessage());
        }
    }

    /**
     * Load a specific extension from classpath resources.
     *
     * @param platform the platform identifier (e.g., "linux_amd64")
     * @param extName the extension name (without .duckdb_extension suffix)
     * @return true if extension was loaded successfully, false otherwise
     */
    private boolean loadExtensionResource(String platform, String extName) {
        String resourcePath = "/extensions/" + platform + "/" + extName + ".duckdb_extension";
        try (InputStream is = getClass().getResourceAsStream(resourcePath)) {
            if (is == null) {
                logger.info("Extension '{}' not bundled for platform: {}", extName, platform);
                return false;
            }

            // Extract to temp file
            Path tempDir = Files.createTempDirectory("thunderduck-ext-");
            Path tempFile = tempDir.resolve(extName + ".duckdb_extension");
            Files.copy(is, tempFile, StandardCopyOption.REPLACE_EXISTING);
            tempFile.toFile().deleteOnExit();
            tempDir.toFile().deleteOnExit();

            // Load extension
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("LOAD '" + tempFile.toAbsolutePath() + "'");
            }

            logger.info("Extension '{}' loaded successfully", extName);
            return true;
        } catch (IOException | SQLException e) {
            logger.warn("Failed to load extension '{}': {}", extName, e.getMessage());
            return false;
        }
    }

    /**
     * Close the runtime and release resources.
     *
     * <p>After closing, the runtime cannot be used.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;

        logger.info("Closing DuckDB runtime: {}", jdbcUrl);
        try {
            connection.close();
            logger.info("DuckDB connection closed");
        } catch (SQLException e) {
            logger.error("Error closing DuckDB connection", e);
        }
    }
}
