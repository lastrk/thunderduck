package com.thunderduck.diag;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Writes one pretty-printed JSON file per query under
 * {@code <jsonDir>/<sessionId>/<timestamp>-<opId>.json}.
 *
 * <p>The writer enforces a per-session record cap. Once a session has written
 * {@code maxRecords} files, further writes log a single WARN (per session) and
 * are silently dropped. Disk-full and other IO errors are caught, logged once
 * per session, and degrade that session to log-only mode for the rest of the
 * process lifetime.
 *
 * <p>Thread-safe: each {@code write} call atomically increments the
 * per-session counter before touching the filesystem.
 */
public class DiagnosticFileWriter {

    private static final Logger LOG = LoggerFactory.getLogger(DiagnosticFileWriter.class);

    /** Stamp format used in record filenames — sortable, no locale, UTC. */
    static final DateTimeFormatter TIMESTAMP_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd-HHmmssX").withZone(ZoneOffset.UTC);

    private final ObjectMapper mapper;
    private final Path jsonDir;
    private final int maxRecords;

    private final Map<String, AtomicInteger> sessionCounts = new ConcurrentHashMap<>();
    private final Map<String, Boolean> sessionDisabled = new ConcurrentHashMap<>();

    /**
     * Builds a writer rooted at {@code jsonDir} with a per-session cap of
     * {@code maxRecords}. The directory is NOT created eagerly — it's only
     * created when the first record for a session is written.
     *
     * @param jsonDir the root directory for diagnostic files
     * @param maxRecords per-session cap before overflow drop
     */
    public DiagnosticFileWriter(Path jsonDir, int maxRecords) {
        this.jsonDir = jsonDir;
        this.maxRecords = maxRecords;
        this.mapper = buildMapper();
    }

    /** Visible for testing: how many records have been written for a given session so far. */
    int countFor(String sessionId) {
        AtomicInteger c = sessionCounts.get(sessionId);
        return c == null ? 0 : c.get();
    }

    private static ObjectMapper buildMapper() {
        return new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(SerializationFeature.INDENT_OUTPUT)
            .setSerializationInclusion(JsonInclude.Include.ALWAYS);
    }

    /**
     * Serializes a single record to JSON and writes it to a fresh file under
     * {@code jsonDir/sessionId/}.
     *
     * <p>Returns the file's absolute path on success, or {@code null} when
     * the session has hit its cap or has been disabled by a prior IO error.
     *
     * @param record the record to write (must not be null)
     * @return the path of the written file, or null on overflow / disabled
     */
    public Path write(DiagnosticRecord record) {
        String sessionId = record.sessionId();
        if (Boolean.TRUE.equals(sessionDisabled.get(sessionId))) {
            return null;
        }

        AtomicInteger counter = sessionCounts.computeIfAbsent(sessionId, k -> new AtomicInteger(0));
        int n = counter.incrementAndGet();
        if (n > maxRecords) {
            if (n == maxRecords + 1) {
                LOG.warn("Diag record cap reached for session {} (cap={}); further records dropped",
                    sessionId, maxRecords);
            }
            return null;
        }

        try {
            Path sessionDir = jsonDir.resolve(safeSegment(sessionId));
            // Defense-in-depth: even with sanitization, refuse to write outside jsonDir.
            Path jsonDirN = jsonDir.toAbsolutePath().normalize();
            Path sessionDirN = sessionDir.toAbsolutePath().normalize();
            if (!sessionDirN.startsWith(jsonDirN)) {
                LOG.warn("Diag write rejected for session {}: resolved path {} escapes root {}",
                    sessionId, sessionDirN, jsonDirN);
                return null;
            }
            Files.createDirectories(sessionDir);
            String stamp = TIMESTAMP_FMT.format(record.startedAt());
            String fileName = stamp + "-" + safeSegment(record.operationId()) + ".json";
            Path file = sessionDir.resolve(fileName);
            byte[] json = mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(record);
            Files.write(file, json);
            return file;
        } catch (IOException e) {
            sessionDisabled.put(sessionId, Boolean.TRUE);
            LOG.warn("Diag write failed for session {} (subsequent writes for this session will be skipped): {}",
                sessionId, e.getMessage());
            return null;
        } catch (RuntimeException e) {
            sessionDisabled.put(sessionId, Boolean.TRUE);
            LOG.warn("Diag serialization failed for session {} (further writes skipped): {}",
                sessionId, e.getMessage());
            throw new UncheckedIOException("diag write failed", new IOException(e));
        }
    }

    /**
     * Sanitizes a string for use as a path segment.
     *
     * <p>Stricter than the prior helper: drops {@code .} from the allowed character
     * set (so {@code "."} / {@code ".."} can't survive even after replacement),
     * collapses {@code null} and empty to {@code "_empty"}, and replaces any
     * remaining sanitized result that equals {@code "."} or {@code ".."} with
     * {@code "_"}. Used for both the session subdirectory and the operation-id
     * portion of the filename, since both are client-controlled.
     *
     * @param s untrusted input
     * @return a string safe to concatenate into a filesystem path
     */
    private static String safeSegment(String s) {
        if (s == null || s.isEmpty()) {
            return "_empty";
        }
        String clean = s.replaceAll("[^A-Za-z0-9_-]", "_");
        if (clean.isEmpty() || clean.equals(".") || clean.equals("..")) {
            return "_";
        }
        return clean;
    }

    /**
     * Drops any in-memory cap counters for the given session — useful when
     * the session is being permanently removed. The on-disk subdirectory is
     * left in place (operators are expected to reap it via the existing
     * session cleanup paths).
     *
     * @param sessionId the session being cleaned up
     */
    public void reset(String sessionId) {
        sessionCounts.remove(sessionId);
        sessionDisabled.remove(sessionId);
    }

    /**
     * Formats a record-filename timestamp for an instant. Exposed for tests.
     *
     * @param instant the moment to format
     * @return the formatted stamp (sortable, UTC)
     */
    public static String formatTimestamp(Instant instant) {
        return TIMESTAMP_FMT.format(instant);
    }
}
