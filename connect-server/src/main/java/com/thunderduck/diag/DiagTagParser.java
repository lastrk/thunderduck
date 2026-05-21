package com.thunderduck.diag;

import java.util.HashMap;
import java.util.Map;

/**
 * Parses the {@code thdck.*} per-call tags carried on a Spark Connect
 * {@code ExecutePlanRequest}.
 *
 * <p>Spark clients attach tags via {@code spark.addTag("thdck.diag=on")}
 * (Scala) or {@code sc.setLocalProperty("spark.job.tags",
 * "thdck.diag=on,sample=10")} (PySpark). Each tag is one or more
 * {@code key=value} pairs separated by commas. Whitespace around keys / values
 * is stripped. Pairs with no {@code =} are ignored. Last-write-wins per key
 * when the same key appears multiple times.
 *
 * <p>Tags that do not start with the {@code thdck.} prefix are silently
 * skipped — Spark workflows often layer other tooling's tags on the same
 * call and we must not surface those.
 */
public final class DiagTagParser {

    /** Prefix that identifies a diag tag inside the broader Spark tag string. */
    public static final String PREFIX = "thdck.";

    /** The "enable for this call" subkey. */
    public static final String KEY_DIAG = "diag";

    /** The per-call sample override subkey. */
    public static final String KEY_SAMPLE = "sample";

    private DiagTagParser() { }

    /**
     * Parses a single tag string. Returns the key/value pairs that have the
     * {@link #PREFIX} stripped — so {@code "thdck.diag=on,sample=10"} yields
     * {@code {"diag": "on", "sample": "10"}}.
     *
     * @param tag the raw tag string; null or empty yields an empty map
     * @return the parsed pairs (never null; possibly empty)
     */
    public static Map<String, String> parse(String tag) {
        Map<String, String> out = new HashMap<>();
        if (tag == null || tag.isEmpty()) {
            return out;
        }
        for (String entry : tag.split(",")) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                // Malformed: no '=', or '=' at start/end.
                continue;
            }
            String rawKey = trimmed.substring(0, eq).trim();
            String value = trimmed.substring(eq + 1).trim();
            if (!rawKey.startsWith(PREFIX)) {
                continue;
            }
            String key = rawKey.substring(PREFIX.length());
            if (key.isEmpty()) {
                continue;
            }
            out.put(key, value);
        }
        return out;
    }

    /**
     * Reduces the parsed pairs to a per-call decision: should diag fire for
     * this request?
     *
     * <p>Rules:
     * <ul>
     *   <li>{@code diag=on} -&gt; {@code Boolean.TRUE} (forces on regardless of
     *       session conf / startup)
     *   <li>{@code diag=off} -&gt; {@code Boolean.FALSE} (opts this call out
     *       even when session conf is on)
     *   <li>no {@code diag} key -&gt; {@code null} (no per-call override)
     * </ul>
     *
     * @param parsed the result of {@link #parse(String)}
     * @return TRUE / FALSE / null per the rules above
     */
    public static Boolean diagOverride(Map<String, String> parsed) {
        if (parsed == null) {
            return null;
        }
        String value = parsed.get(KEY_DIAG);
        if (value == null) {
            return null;
        }
        return switch (value.trim().toLowerCase()) {
            case "on", "true", "1", "yes" -> Boolean.TRUE;
            case "off", "false", "0", "no" -> Boolean.FALSE;
            default -> null;
        };
    }

    /**
     * Extracts the per-call {@code sample} override from the parsed pairs.
     *
     * @param parsed the parsed pairs
     * @return the sample value, or {@code -1} if not set or malformed
     */
    public static int sampleOverride(Map<String, String> parsed) {
        if (parsed == null) {
            return -1;
        }
        String value = parsed.get(KEY_SAMPLE);
        if (value == null || value.isEmpty()) {
            return -1;
        }
        try {
            int v = Integer.parseInt(value.trim());
            return v >= 1 ? v : -1;
        } catch (NumberFormatException nfe) {
            return -1;
        }
    }
}
