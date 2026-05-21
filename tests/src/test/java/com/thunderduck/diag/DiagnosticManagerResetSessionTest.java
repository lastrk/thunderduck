package com.thunderduck.diag;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link DiagnosticManager#resetSession(String)} — both the direct
 * API and the {@link com.thunderduck.connect.session.Session#cleanup()} wiring
 * that calls it (H5).
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticManager resetSession Tests")
public class DiagnosticManagerResetSessionTest extends TestBase {

    private Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("diag-reset-");
    }

    @AfterEach
    void cleanUp() throws Exception {
        DiagnosticManager.resetForTesting();
        if (tempDir != null && Files.exists(tempDir)) {
            try (Stream<Path> stream = Files.walk(tempDir)) {
                stream.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (Exception ignore) {
                            // best-effort
                        }
                    });
            }
        }
    }

    private static DiagnosticRecord buildRecord(String sessionId, String opId) {
        return new DiagnosticRecord(
            sessionId, opId, Instant.parse("2026-05-19T12:00:00Z"),
            "RELAXED", false, null,
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(), Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
    }

    @Test
    @DisplayName("TC-DIAG-RS-001: resetSession clears per-session cap counter")
    void resetSessionClearsCapCounter() {
        logStep("Write up to cap; reset; verify next write succeeds");
        DiagnosticConfig cfg = DiagnosticConfig.disabled().withCliOverrides(
            true, tempDir.toString(), 1, /*max=*/2, false);
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(cfg);

        Path p1 = mgr.flush(buildRecord("sX", "op1"));
        Path p2 = mgr.flush(buildRecord("sX", "op2"));
        Path overflow = mgr.flush(buildRecord("sX", "op3"));
        assertThat(p1).isNotNull();
        assertThat(p2).isNotNull();
        assertThat(overflow).isNull();

        // Counter must be > 0 before reset.
        assertThat(mgr.writerCountFor("sX")).isGreaterThanOrEqualTo(2);

        mgr.resetSession("sX");
        assertThat(mgr.writerCountFor("sX")).isZero();

        // After reset, the next write succeeds (counter started fresh).
        Path afterReset = mgr.flush(buildRecord("sX", "op4"));
        assertThat(afterReset).isNotNull();
    }

    @Test
    @DisplayName("TC-DIAG-RS-002: Session.cleanup() calls resetSession via the current manager")
    void sessionCleanupClearsDiagState() throws Exception {
        logStep("Install a real manager, write a record, run Session.cleanup, verify counter cleared");
        DiagnosticConfig cfg = DiagnosticConfig.disabled().withCliOverrides(
            true, tempDir.toString(), 1, 100, false);
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(cfg);
        // Install as the process-wide manager so Session.cleanup() picks it up.
        DiagnosticManager.installForTesting(mgr);

        String sessionId = "session-h5-test";
        mgr.flush(buildRecord(sessionId, "op1"));
        assertThat(mgr.writerCountFor(sessionId)).isGreaterThanOrEqualTo(1);

        // Build a Session with an in-memory DuckDB and run cleanup().
        com.thunderduck.connect.session.Session session =
            new com.thunderduck.connect.session.Session(sessionId);
        session.cleanup();

        // resetSession must have fired, dropping the counter back to zero.
        assertThat(mgr.writerCountFor(sessionId)).isZero();
    }

}
