package com.thunderduck.diag;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * Immutable configuration record for query-translation diagnostics.
 *
 * <p>Resolution order (high to low): CLI flag -&gt; system property -&gt; env
 * variable -&gt; default. Per-call gRPC tags and session conf overlay this at
 * request time and are NOT part of the static config — see
 * {@code DiagnosticManager.openIfEnabled} for the layered activation logic.
 *
 * <p>Field meanings:
 * <ul>
 *   <li>{@link #enabled} — master switch resolved from CLI/sysprop/env at boot.
 *   <li>{@link #jsonDir} — root directory under which per-session subdirs are created.
 *   <li>{@link #sampleN} — capture 1 in every N queries when global enable is on;
 *       1 means "capture every query"; values &lt; 1 fall back to 1.
 *   <li>{@link #maxRecords} — per-session record cap; overflow logs a single
 *       WARN and silently drops further records.
 *   <li>{@link #redactPaths} — when {@code true}, {@code TableScanSnapshot.source}
 *       is replaced with a SHA-256 hex digest of the original path.
 * </ul>
 */
public record DiagnosticConfig(
    boolean enabled,
    Path jsonDir,
    int sampleN,
    int maxRecords,
    boolean redactPaths
) {

    /** Default JSON directory ({@code ./thunderduck_diag/}) — relative to JVM cwd. */
    public static final String DEFAULT_DIR = "./thunderduck_diag";

    /** Default sample rate (capture every query). */
    public static final int DEFAULT_SAMPLE_N = 1;

    /** Default per-session record cap. */
    public static final int DEFAULT_MAX_RECORDS = 1000;

    /**
     * Validates and normalizes the record at construction.
     *
     * @throws NullPointerException if {@code jsonDir} is null
     * @throws IllegalArgumentException if {@code sampleN} or {@code maxRecords} are negative
     */
    public DiagnosticConfig {
        Objects.requireNonNull(jsonDir, "jsonDir must not be null");
        if (sampleN < 1) {
            throw new IllegalArgumentException("sampleN must be >= 1, got " + sampleN);
        }
        if (maxRecords < 1) {
            throw new IllegalArgumentException("maxRecords must be >= 1, got " + maxRecords);
        }
    }

    /**
     * Returns the default "disabled" configuration. {@link #jsonDir} is set
     * to the default value so callers that flip {@link #enabled} on later
     * don't have to remember to re-set it.
     *
     * @return a disabled config with default jsonDir/sample/max
     */
    public static DiagnosticConfig disabled() {
        return new DiagnosticConfig(false, Paths.get(DEFAULT_DIR),
            DEFAULT_SAMPLE_N, DEFAULT_MAX_RECORDS, false);
    }

    /**
     * Resolves configuration from system properties and environment variables.
     *
     * <p>Precedence per field: system property > env var > default. CLI flags
     * are layered on top by {@link #withCliOverrides} after parsing.
     *
     * <p>Recognized keys:
     * <ul>
     *   <li>{@code thunderduck.diag.enabled} / {@code THUNDERDUCK_DIAG}
     *   <li>{@code thunderduck.diag.dir} / {@code THUNDERDUCK_DIAG_DIR}
     *   <li>{@code thunderduck.diag.sample} / {@code THUNDERDUCK_DIAG_SAMPLE}
     *   <li>{@code thunderduck.diag.max} / {@code THUNDERDUCK_DIAG_MAX}
     *   <li>{@code thunderduck.diag.redactPaths} / {@code THUNDERDUCK_DIAG_REDACT_PATHS}
     * </ul>
     *
     * @return the resolved config
     * @throws IllegalArgumentException if a numeric value cannot be parsed
     */
    public static DiagnosticConfig fromEnv() {
        boolean enabled = readBool("thunderduck.diag.enabled", "THUNDERDUCK_DIAG", false);
        String dir = readStr("thunderduck.diag.dir", "THUNDERDUCK_DIAG_DIR", DEFAULT_DIR);
        int sample = readInt("thunderduck.diag.sample", "THUNDERDUCK_DIAG_SAMPLE", DEFAULT_SAMPLE_N);
        int max = readInt("thunderduck.diag.max", "THUNDERDUCK_DIAG_MAX", DEFAULT_MAX_RECORDS);
        boolean redact = readBool("thunderduck.diag.redactPaths", "THUNDERDUCK_DIAG_REDACT_PATHS", false);
        return new DiagnosticConfig(enabled, Paths.get(dir), sample, max, redact);
    }

    /**
     * Returns a copy of this config with CLI overrides applied. Each parameter
     * may be {@code null}/sentinel-default to mean "no override".
     *
     * @param cliEnabled if non-null, overrides the enabled flag
     * @param cliDir if non-null, overrides {@link #jsonDir}
     * @param cliSample if &gt; 0, overrides {@link #sampleN}
     * @param cliMax if &gt; 0, overrides {@link #maxRecords}
     * @param cliRedact if non-null, overrides {@link #redactPaths}
     * @return a new config with overrides applied
     */
    public DiagnosticConfig withCliOverrides(Boolean cliEnabled, String cliDir,
                                              int cliSample, int cliMax, Boolean cliRedact) {
        return new DiagnosticConfig(
            cliEnabled != null ? cliEnabled : enabled,
            cliDir != null ? Paths.get(cliDir) : jsonDir,
            cliSample > 0 ? cliSample : sampleN,
            cliMax > 0 ? cliMax : maxRecords,
            cliRedact != null ? cliRedact : redactPaths
        );
    }

    private static String readStr(String sysprop, String env, String def) {
        String s = System.getProperty(sysprop);
        if (s != null && !s.isEmpty()) {
            return s;
        }
        String e = System.getenv(env);
        if (e != null && !e.isEmpty()) {
            return e;
        }
        return def;
    }

    private static boolean readBool(String sysprop, String env, boolean def) {
        String raw = readStr(sysprop, env, null);
        if (raw == null) {
            return def;
        }
        return switch (raw.trim().toLowerCase()) {
            case "1", "true", "yes", "on" -> true;
            case "0", "false", "no", "off" -> false;
            default -> throw new IllegalArgumentException(
                "Invalid boolean for " + sysprop + " / " + env + ": '" + raw + "'");
        };
    }

    private static int readInt(String sysprop, String env, int def) {
        String raw = readStr(sysprop, env, null);
        if (raw == null) {
            return def;
        }
        try {
            int v = Integer.parseInt(raw.trim());
            if (v < 1) {
                throw new IllegalArgumentException(
                    "Value for " + sysprop + " / " + env + " must be >= 1, got " + raw);
            }
            return v;
        } catch (NumberFormatException nfe) {
            throw new IllegalArgumentException(
                "Invalid integer for " + sysprop + " / " + env + ": '" + raw + "'", nfe);
        }
    }
}
