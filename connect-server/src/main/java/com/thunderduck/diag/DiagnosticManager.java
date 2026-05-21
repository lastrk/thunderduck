package com.thunderduck.diag;

import com.thunderduck.connect.session.Session;
import org.apache.spark.connect.proto.ExecutePlanRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-singleton owner of the {@link DiagnosticConfig} and the per-session
 * {@link DiagnosticFileWriter}, and the source of new {@link DiagnosticContext}
 * instances for {@code SparkConnectServiceImpl.executePlan} calls.
 *
 * <p>Initialized once at server boot via {@link #initialize(DiagnosticConfig)};
 * the static {@link #current()} accessor returns the active manager so the
 * gRPC handler can call {@link #openIfEnabled(Session, ExecutePlanRequest)}
 * with one line.
 *
 * <p>Activation precedence in {@link #openIfEnabled}:
 * <ol>
 *   <li>Per-call gRPC tag {@code thdck.diag=on|off} — wins.</li>
 *   <li>Session conf {@code spark.thunderduck.diag.enabled} — wins over startup.</li>
 *   <li>Startup config from {@link DiagnosticConfig#enabled()}.</li>
 * </ol>
 *
 * <p>The sample rate is checked AFTER activation: 1-in-N counter is global,
 * not per session, to keep behavior predictable when multiple clients hit
 * the server.
 */
public final class DiagnosticManager {

    private static final Logger LOG = LoggerFactory.getLogger(DiagnosticManager.class);

    private static volatile DiagnosticManager INSTANCE = noop();

    private final DiagnosticConfig config;
    private final DiagnosticFileWriter writer;
    private final AtomicLong sampleCounter = new AtomicLong();

    private DiagnosticManager(DiagnosticConfig config) {
        this.config = config;
        this.writer = new DiagnosticFileWriter(config.jsonDir(), config.maxRecords());
    }

    /**
     * Installs the process-wide singleton. Call from {@code SparkConnectServer.main}
     * before the gRPC service is constructed. Safe to call multiple times — the
     * last call wins (intended for tests).
     *
     * @param config the resolved config
     */
    public static void initialize(DiagnosticConfig config) {
        INSTANCE = new DiagnosticManager(config);
        if (config.enabled()) {
            LOG.info("Diagnostics enabled at startup: dir={}, sampleN={}, maxRecords={}, redactPaths={}",
                config.jsonDir(), config.sampleN(), config.maxRecords(), config.redactPaths());
        } else {
            LOG.debug("Diagnostics initialized but disabled at startup");
        }
    }

    /**
     * Returns the currently installed manager. Always non-null; falls back to a
     * no-op manager (disabled config) if {@link #initialize(DiagnosticConfig)}
     * was never called.
     *
     * @return the active manager
     */
    public static DiagnosticManager current() {
        return INSTANCE;
    }

    /** @return the immutable startup config */
    public DiagnosticConfig config() {
        return config;
    }

    /**
     * Resets the manager to a no-op state. Visible for tests.
     */
    public static void resetForTesting() {
        INSTANCE = noop();
    }

    private static DiagnosticManager noop() {
        return new DiagnosticManager(DiagnosticConfig.disabled());
    }

    /**
     * Returns a new {@link DiagnosticContext} if diagnostics should fire for
     * this request, or {@code null} otherwise. The caller is expected to use
     * try-with-resources to guarantee {@link DiagnosticContext#close()}.
     *
     * @param session the session this request runs on
     * @param request the gRPC request
     * @return a fresh context, or null if disabled / sampled out
     */
    public DiagnosticContext openIfEnabled(Session session, ExecutePlanRequest request) {
        Boolean perCall = perCallOverride(request);

        // Per-call tag wins
        if (Boolean.FALSE.equals(perCall)) {
            return null;
        }

        boolean enabled;
        int effectiveSampleN = config.sampleN();
        if (Boolean.TRUE.equals(perCall)) {
            enabled = true;
            // Per-call always captures regardless of sample
            effectiveSampleN = 1;
        } else {
            // Session conf overrides startup
            Boolean sessionEnabled = sessionConfBool(session, "spark.thunderduck.diag.enabled");
            if (sessionEnabled != null) {
                enabled = sessionEnabled;
            } else {
                enabled = config.enabled();
            }
            int sessionSample = sessionConfInt(session, "spark.thunderduck.diag.sample");
            if (sessionSample > 0) {
                effectiveSampleN = sessionSample;
            }
        }

        if (!enabled) {
            return null;
        }

        // Apply sampling (1-in-N counter)
        if (effectiveSampleN > 1) {
            long counter = sampleCounter.incrementAndGet();
            if (counter % effectiveSampleN != 0) {
                return null;
            }
        }

        // Resolve operation ID
        String opId = request.getOperationId();
        if (opId == null || opId.isEmpty()) {
            opId = UUID.randomUUID().toString();
        }

        return new DiagnosticContext(this, config, session.getSessionId(), opId, Instant.now());
    }

    /**
     * Writes a record to disk. Called by {@link DiagnosticContext#close()}.
     *
     * @param record the record to flush
     * @return the written file path, or null on overflow / write failure
     */
    Path flush(DiagnosticRecord record) {
        return writer.write(record);
    }

    /** Visible for tests: how many records have been written for this session. */
    int writerCountFor(String sessionId) {
        return writer.countFor(sessionId);
    }

    private static Boolean perCallOverride(ExecutePlanRequest request) {
        List<String> tags = request.getTagsList();
        if (tags == null || tags.isEmpty()) {
            return null;
        }
        Boolean lastWins = null;
        for (String rawTag : tags) {
            Map<String, String> parsed = DiagTagParser.parse(rawTag);
            Boolean v = DiagTagParser.diagOverride(parsed);
            if (v != null) {
                lastWins = v;
            }
        }
        return lastWins;
    }

    private static Boolean sessionConfBool(Session session, String key) {
        if (session == null) {
            return null;
        }
        String v = session.getConfig(key);
        if (v == null) {
            return null;
        }
        return switch (v.trim().toLowerCase()) {
            case "1", "true", "yes", "on" -> Boolean.TRUE;
            case "0", "false", "no", "off" -> Boolean.FALSE;
            default -> null;
        };
    }

    private static int sessionConfInt(Session session, String key) {
        if (session == null) {
            return -1;
        }
        String v = session.getConfig(key);
        if (v == null) {
            return -1;
        }
        try {
            int parsed = Integer.parseInt(v.trim());
            return parsed > 0 ? parsed : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /**
     * Allow custom managers in tests. Visible only to the diag package.
     *
     * @param mgr the manager to install
     */
    static void installForTesting(DiagnosticManager mgr) {
        INSTANCE = mgr;
    }

    /**
     * Convenience for tests: builds a DiagnosticManager directly from a
     * pre-constructed config (e.g. one rooted at a temp dir).
     *
     * @param cfg the test config
     * @return a manager bound to that config
     */
    public static DiagnosticManager forTestingFromConfig(DiagnosticConfig cfg) {
        return new DiagnosticManager(cfg);
    }

    /**
     * Convenience for tests: open a context directly with given session and
     * operation IDs, without going through the gRPC request path.
     *
     * @param sessionId session ID
     * @param operationId operation ID (must not be null)
     * @return a fresh context
     */
    public DiagnosticContext openForTesting(String sessionId, String operationId) {
        return new DiagnosticContext(this,
            config,
            sessionId,
            operationId == null ? UUID.randomUUID().toString() : operationId,
            Instant.now());
    }

    /** @return the underlying file writer (visible for tests) */
    DiagnosticFileWriter writer() {
        return writer;
    }

    /** Drops cached per-session counters. */
    public void resetSession(String sessionId) {
        writer.reset(sessionId);
    }
}
