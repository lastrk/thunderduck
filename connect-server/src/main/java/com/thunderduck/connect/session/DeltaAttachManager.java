package com.thunderduck.connect.session;

import com.thunderduck.generator.SQLQuoting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/**
 * Per-session manager for {@code ATTACH '<path>' AS <alias> (TYPE DELTA, ...)}
 * statements used by Spark Delta time-travel reads. The bundled
 * {@code duckdb_delta} extension does not expose time travel through
 * {@code delta_scan} named parameters — only via ATTACH options. Because ATTACH
 * is DDL that mutates the DuckDB catalog and the streaming query path only
 * accepts a single SELECT statement, this manager runs the ATTACH ahead of the
 * query at plan-conversion time and hands back an alias the planner can use
 * to reference the attached table.
 *
 * <p>Idempotent: re-attaching with the same (path, version, timestamp) tuple
 * returns the cached alias without issuing a second ATTACH, so a session that
 * scans the same delta table many times at the same version costs one catalog
 * entry, not N.
 *
 * <p>Not thread-safe in itself. Callers run on the per-session execution
 * pipeline which serializes within a session — see {@code SessionManager}.
 */
public final class DeltaAttachManager {

    private static final Logger logger = LoggerFactory.getLogger(DeltaAttachManager.class);

    private final Connection connection;
    private final String sessionId;
    private final Map<String, String> aliasByKey = new HashMap<>();
    private final Map<String, String> aliasByCreateKey = new HashMap<>();

    public DeltaAttachManager(Connection connection, String sessionId) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.sessionId = Objects.requireNonNull(sessionId, "sessionId must not be null");
    }

    /**
     * Attach a delta table if not already attached for this (path, version, timestamp)
     * tuple in this session, and return the alias used. At most one of {@code version}
     * and {@code timestamp} should be non-null; passing both is an upstream bug.
     *
     * <p>The returned alias is usable directly in SQL as
     * {@code SELECT * FROM <alias>.main.<alias>} (DuckDB exposes the attached delta
     * table under a fixed {@code main} schema with the alias as the table name).
     *
     * @param path absolute filesystem or URI path to the delta table
     * @param version snapshot version, or null for default (latest, but caller
     *                should only use this manager when a version OR timestamp is set)
     * @param timestamp ISO-8601 timestamp string, or null
     * @return the alias bound to this (path, version, timestamp) tuple
     * @throws SQLException if the ATTACH fails (path doesn't exist, version
     *                      out of range, etc.)
     */
    public String attachAndGetAlias(String path, Long version, String timestamp) throws SQLException {
        Objects.requireNonNull(path, "path must not be null");
        String key = path + "|" + (version == null ? "" : version) + "|" + (timestamp == null ? "" : timestamp);
        String existing = aliasByKey.get(key);
        if (existing != null) {
            return existing;
        }

        String alias = "thdck_delta_" + shortHash(key);
        StringBuilder sql = new StringBuilder("ATTACH ");
        sql.append(SQLQuoting.quoteLiteral(path));
        sql.append(" AS ").append(alias);
        sql.append(" (TYPE DELTA");
        if (version != null) {
            sql.append(", VERSION ").append(version);
        } else if (timestamp != null && !timestamp.isEmpty()) {
            sql.append(", TIMESTAMP ").append(SQLQuoting.quoteLiteral(timestamp));
        }
        sql.append(")");

        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql.toString());
        }
        aliasByKey.put(key, alias);
        logger.debug("[session {}] ATTACHed delta {} (version={}, timestamp={}) as {}",
            sessionId, path, version, timestamp, alias);
        return alias;
    }

    /**
     * Attaches a delta path for CREATE with {@code allow_create true}, using a
     * separate cache from {@link #attachAndGetAlias} to avoid alias collision when
     * the same path is both read-attached and create-attached in one session.
     * Idempotent: repeated calls with the same path return the cached alias.
     *
     * @param path absolute filesystem or URI path where the new delta table will be created
     * @return the alias bound to this path for create operations
     * @throws SQLException if the ATTACH fails
     */
    public String attachForCreate(String path) throws SQLException {
        Objects.requireNonNull(path, "path must not be null");
        String existing = aliasByCreateKey.get(path);
        if (existing != null) {
            return existing;
        }

        // prefix "create:" kept inside shortHash so this alias differs from the read-path alias
        // for the same path (aliasByKey uses path|version|timestamp as key)
        String alias = "thdck_delta_" + shortHash("create:" + path);
        StringBuilder sql = new StringBuilder("ATTACH ");
        sql.append(SQLQuoting.quoteLiteral(path));
        sql.append(" AS ").append(alias);
        sql.append(" (TYPE DELTA, allow_create true)");

        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql.toString());
        }
        aliasByCreateKey.put(path, alias);
        logger.debug("[session {}] ATTACHed delta {} (allow_create true) as {}", sessionId, path, alias);
        return alias;
    }

    /**
     * Returns the fully-qualified table reference for an alias previously returned
     * by {@link #attachAndGetAlias}. DuckDB names the attached delta table the same
     * as the catalog alias, under a fixed {@code main} schema.
     */
    public static String tableRef(String alias) {
        return alias + ".main." + alias;
    }

    /**
     * DETACH every database this manager attached (both read-path and create-path),
     * in insertion order. Errors are logged at WARN but do not propagate — the
     * underlying connection is about to be closed by {@code Session.close()} anyway,
     * which clears all catalog state.
     */
    public void detachAll() {
        if (aliasByKey.isEmpty() && aliasByCreateKey.isEmpty()) {
            return;
        }
        for (String alias : aliasByKey.values()) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DETACH " + alias);
            } catch (SQLException e) {
                logger.warn("[session {}] DETACH {} failed: {}", sessionId, alias, e.getMessage());
            }
        }
        aliasByKey.clear();
        for (String alias : aliasByCreateKey.values()) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DETACH " + alias);
            } catch (SQLException e) {
                logger.warn("[session {}] DETACH {} failed: {}", sessionId, alias, e.getMessage());
            }
        }
        aliasByCreateKey.clear();
    }

    /**
     * Read-only view of the (path|version|timestamp → alias) map, for tests.
     */
    Map<String, String> attachedAliasesForTest() {
        return Collections.unmodifiableMap(aliasByKey);
    }

    /**
     * Read-only view of the (path → alias) create-path map, for tests.
     */
    Map<String, String> attachedCreateAliasesForTest() {
        return Collections.unmodifiableMap(aliasByCreateKey);
    }

    private static String shortHash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            byte[] first4 = new byte[4];
            System.arraycopy(digest, 0, first4, 0, 4);
            return HexFormat.of().formatHex(first4);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is required by every JRE — this branch is unreachable.
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
