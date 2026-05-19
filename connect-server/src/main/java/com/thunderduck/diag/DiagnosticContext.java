package com.thunderduck.diag;

import com.thunderduck.connect.service.QueryTimingStats;
import com.thunderduck.runtime.SparkCompatMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-request, single-thread-owner recorder of query-translation diagnostic
 * events.
 *
 * <p>The {@link DiagnosticManager} hands one of these out via
 * {@code openIfEnabled(...)} when diag is active for a request, and
 * {@code null} otherwise. Callers wrap their work in
 * {@code try (var diag = manager.openIfEnabled(session, request))} so the
 * {@link #close()} method always flushes — even on exception.
 *
 * <p>Mutability: the context accumulates state as the request progresses
 * through plan conversion, SQL generation, and execution. {@link #close()}
 * snapshots the state into an immutable {@link DiagnosticRecord} and hands
 * it to the file writer + dedicated INFO logger.
 */
public class DiagnosticContext implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger("com.thunderduck.diag");

    private final DiagnosticManager manager;
    private final DiagnosticConfig config;
    private final String sessionId;
    private final String operationId;
    private final Instant startedAt;

    // Mutable per-request state — all writes are from a single thread (the gRPC handler)
    private String sparkSqlInput;
    private String generatedDuckdbSql;
    private final AtomicReference<JoinPath> joinPath = new AtomicReference<>(JoinPath.NONE);
    private final List<TableScanSnapshot> tableScans = Collections.synchronizedList(new ArrayList<>());
    private final List<DiagErrors.DiagError> errors = Collections.synchronizedList(new ArrayList<>());
    private QueryTimingStats timings;
    private long resultRowCount = -1L;
    private int resultColumnCount = -1;

    DiagnosticContext(DiagnosticManager manager, DiagnosticConfig config,
                      String sessionId, String operationId, Instant startedAt) {
        this.manager = manager;
        this.config = config;
        this.sessionId = sessionId;
        this.operationId = operationId;
        this.startedAt = startedAt;
    }

    /** @return the session ID this context is bound to */
    public String sessionId() {
        return sessionId;
    }

    /** @return the operation ID — client-supplied if present, else a local UUID */
    public String operationId() {
        return operationId;
    }

    /** @return an SPI sink that forwards core events into this context */
    public DiagSink asSink() {
        return new DiagBridgeSink(this);
    }

    // ==================== Recorder methods (called from the handler) ====================

    /**
     * Records the raw Spark SQL string for the {@code root.hasSql()} /
     * {@code sqlCommand} branches.
     *
     * @param sql the SparkSQL input (may be null on DataFrame paths)
     */
    public void recordSparkSqlInput(String sql) {
        this.sparkSqlInput = sql;
    }

    /**
     * Records the final DuckDB SQL string after {@code SQLGenerator.generate()}.
     *
     * @param sql the generated DuckDB SQL
     */
    public void recordGeneratedSql(String sql) {
        this.generatedDuckdbSql = sql;
    }

    /**
     * Records which SQL-generation path produced a join.
     *
     * <p>Transition rule: {@code NONE -> SINGLE | FLAT_CHAIN}, anything-else
     * when the new path differs becomes {@link JoinPath#MIXED}; identical-path
     * transitions are no-ops. This prevents recursive entries into
     * {@code SQLGenerator.generate()} (e.g. subquery contexts) from
     * double-counting.
     *
     * @param path the path taken
     */
    public void recordJoinPath(JoinPath path) {
        if (path == null || path == JoinPath.NONE) {
            return;
        }
        joinPath.updateAndGet(current -> {
            if (current == JoinPath.NONE) {
                return path;
            }
            if (current == path) {
                return current;
            }
            return JoinPath.MIXED;
        });
    }

    /**
     * No-op in v1 — the compat mode is resolved once at {@link #close()} from
     * the static singleton. Kept on the SPI so future versions can change the
     * resolution time without breaking the contract.
     *
     * @param strict ignored
     * @param extensionLoaded ignored
     */
    public void recordCompatMode(boolean strict, boolean extensionLoaded) {
        // No-op: compat mode is read at close() from SparkCompatMode singleton.
    }

    /**
     * Records a captured {@code TableScan}.
     *
     * @param source the source path / table name
     * @param format the {@code TableScan.TableFormat} enum name
     * @param options the options map
     * @param schemaPretty the schema string (nullable)
     * @param origin where the schema came from
     */
    public void recordTableScan(String source, String format, Map<String, String> options,
                                String schemaPretty, TableScanOrigin origin) {
        String capturedSource = config.redactPaths() ? redact(source) : source;
        Map<String, String> opts = options == null ? Collections.emptyMap() : new HashMap<>(options);
        tableScans.add(new TableScanSnapshot(
            capturedSource,
            format == null ? "UNKNOWN" : format,
            Collections.unmodifiableMap(opts),
            schemaPretty,
            TableScanSnapshot.Origin.fromSpi(origin)
        ));
    }

    /**
     * Records the per-phase timings collector for the request. Called once
     * the {@code QueryTimingStats} the handler is using becomes known.
     *
     * @param stats the live timings collector; may be reset by the handler
     *              after this call — the snapshot is taken at {@link #close()}
     */
    public void recordTimings(QueryTimingStats stats) {
        this.timings = stats;
    }

    /**
     * Records the result-set dimensions the handler streamed back.
     *
     * @param rows row count (use -1 if unknown)
     * @param cols column count (use -1 if unknown)
     */
    public void recordResultMeta(long rows, int cols) {
        this.resultRowCount = rows;
        this.resultColumnCount = cols;
    }

    /**
     * Records an exception that occurred during request processing.
     *
     * @param phase logical phase name (e.g. "plan_convert", "duckdb_execute")
     * @param t the throwable
     */
    public void recordError(String phase, Throwable t) {
        if (t == null) {
            return;
        }
        errors.add(DiagErrors.DiagError.fromThrowable(phase, t));
    }

    // ==================== close: snapshot + flush ====================

    /**
     * Snapshots the accumulated state into a {@link DiagnosticRecord}, asks
     * the manager to write it, and emits a single INFO line on the dedicated
     * logger.
     *
     * <p>Safe to call multiple times — only the first call has effect.
     */
    @Override
    public void close() {
        try {
            DiagnosticRecord record = buildRecord();
            Path written = manager.flush(record);
            String fileSuffix = written == null ? "(skipped)" : written.toString();
            // Strip CR/LF from client-controlled identifiers to defeat log
            // injection (a newline-bearing opId could spoof an extra log line).
            String safeSession = stripCrLf(sessionId);
            String safeOp = stripCrLf(operationId);
            LOG.info("diag captured: session={} op={} joinPath={} total={}ms scans={} -> {}",
                safeSession, safeOp, record.generatedSql().joinPath(),
                String.format("%.1f", record.timings().totalMs()),
                record.tableScans().size(),
                fileSuffix);
        } catch (RuntimeException e) {
            // Diag must never break the request. Log and swallow.
            LOG.warn("diag close failed for session={} op={}: {}",
                stripCrLf(sessionId), stripCrLf(operationId), e.getMessage());
        }
    }

    private static String stripCrLf(String s) {
        return s == null ? "" : s.replaceAll("[\\r\\n]", "_");
    }

    /**
     * Package-private accessor for tests: returns a snapshot of the record
     * that would be flushed at close, without actually writing anything or
     * touching the static logger. Repeated calls return logically equivalent
     * records.
     *
     * @return the current snapshot
     */
    DiagnosticRecord buildRecordForTesting() {
        return buildRecord();
    }

    private DiagnosticRecord buildRecord() {
        boolean strict = SparkCompatMode.isStrictMode();
        boolean extLoaded = SparkCompatMode.isExtensionLoaded();
        String compatMode = strict ? "STRICT" : "RELAXED";

        GeneratedSQL generatedSQL = new GeneratedSQL(generatedDuckdbSql, joinPath.get());
        Timings t = Timings.fromQueryTimingStats(timings);
        DiagErrors errs = errors.isEmpty()
            ? DiagErrors.EMPTY
            : new DiagErrors(new ArrayList<>(errors));

        // Snapshot the table-scan list (it's synchronized but defensive copies are cheap)
        List<TableScanSnapshot> scans;
        synchronized (tableScans) {
            scans = new ArrayList<>(tableScans);
        }

        return new DiagnosticRecord(
            sessionId,
            operationId,
            startedAt,
            compatMode,
            extLoaded,
            sparkSqlInput,
            generatedSQL,
            scans,
            t,
            resultRowCount,
            resultColumnCount,
            errs
        );
    }

    private static String redact(String path) {
        if (path == null) {
            return null;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(path.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(2 * digest.length);
            for (byte b : digest) {
                sb.append(String.format("%02x", b & 0xff));
            }
            return "sha256:" + sb;
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is guaranteed by the Java platform — this branch is unreachable.
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
