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
 * Tests for {@link DiagnosticFileWriter}:
 *
 * <ul>
 *   <li>One write yields one file under the session subdir.</li>
 *   <li>Multiple writes for the same session each produce a file
 *       (filename is timestamp + opId, so unique per call).</li>
 *   <li>Per-session cap is enforced; overflow returns null without writing.</li>
 *   <li>Reset clears the per-session counter so writes resume after cleanup.</li>
 * </ul>
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticFileWriter Tests")
public class DiagnosticFileWriterTest extends TestBase {

    private Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("diag-writer-test-");
    }

    @AfterEach
    void cleanUp() throws Exception {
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

    private static DiagnosticRecord buildRecord(String sessionId, String opId, Instant t) {
        return new DiagnosticRecord(
            sessionId, opId, t,
            "RELAXED", false, null,
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(), Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
    }

    @Test
    @DisplayName("TC-DIAG-FW-001: one record yields one file")
    void singleWriteYieldsOneFile() throws Exception {
        logStep("Write one record; expect one file under <dir>/<session>/");
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 100);
        Path written = writer.write(buildRecord("s1", "op1", Instant.parse("2026-05-19T12:00:00Z")));
        assertThat(written).isNotNull();
        assertThat(Files.exists(written)).isTrue();
        Path sessionDir = tempDir.resolve("s1");
        assertThat(Files.exists(sessionDir)).isTrue();
        try (Stream<Path> children = Files.list(sessionDir)) {
            assertThat(children.toList()).hasSize(1);
        }
    }

    @Test
    @DisplayName("TC-DIAG-FW-002: multiple writes for one session yield multiple files")
    void multipleWritesYieldMultipleFiles() throws Exception {
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 100);
        for (int i = 0; i < 5; i++) {
            Path p = writer.write(buildRecord("s2", "op" + i, Instant.parse("2026-05-19T12:00:0" + i + "Z")));
            assertThat(p).isNotNull();
        }
        Path sessionDir = tempDir.resolve("s2");
        try (Stream<Path> children = Files.list(sessionDir)) {
            assertThat(children.toList()).hasSize(5);
        }
    }

    @Test
    @DisplayName("TC-DIAG-FW-003: per-session cap is enforced (overflow returns null)")
    void perSessionCapEnforced() throws Exception {
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 3);
        // First 3 succeed
        for (int i = 0; i < 3; i++) {
            Path p = writer.write(buildRecord("s3", "op" + i, Instant.parse("2026-05-19T12:00:0" + i + "Z")));
            assertThat(p).as("write %d should succeed (cap=3)", i).isNotNull();
        }
        // 4th and beyond return null (no file written)
        for (int i = 3; i < 6; i++) {
            Path p = writer.write(buildRecord("s3", "op" + i, Instant.parse("2026-05-19T12:00:0" + i + "Z")));
            assertThat(p).as("write %d should be capped (cap=3)", i).isNull();
        }
        Path sessionDir = tempDir.resolve("s3");
        try (Stream<Path> children = Files.list(sessionDir)) {
            assertThat(children.toList()).hasSize(3);
        }
        assertThat(writer.countFor("s3")).isGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("TC-DIAG-FW-004: per-session caps are independent")
    void perSessionCapsAreIndependent() throws Exception {
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 2);
        // s4 caps at 2; s5 should still be at 0.
        writer.write(buildRecord("s4", "a", Instant.parse("2026-05-19T12:00:00Z")));
        writer.write(buildRecord("s4", "b", Instant.parse("2026-05-19T12:00:01Z")));
        Path overflow = writer.write(buildRecord("s4", "c", Instant.parse("2026-05-19T12:00:02Z")));
        assertThat(overflow).isNull();
        Path otherSession = writer.write(buildRecord("s5", "x", Instant.parse("2026-05-19T12:00:03Z")));
        assertThat(otherSession).isNotNull();
    }

    @Test
    @DisplayName("TC-DIAG-FW-005: reset clears the cap counter so writes resume")
    void resetClearsCounter() throws Exception {
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 1);
        Path first = writer.write(buildRecord("s6", "a", Instant.parse("2026-05-19T12:00:00Z")));
        assertThat(first).isNotNull();
        Path overflow = writer.write(buildRecord("s6", "b", Instant.parse("2026-05-19T12:00:01Z")));
        assertThat(overflow).isNull();
        writer.reset("s6");
        Path afterReset = writer.write(buildRecord("s6", "c", Instant.parse("2026-05-19T12:00:02Z")));
        assertThat(afterReset).isNotNull();
    }

    @Test
    @DisplayName("TC-DIAG-FW-006: formatTimestamp is sortable and UTC")
    void formatTimestampIsSortableUtc() {
        String t = DiagnosticFileWriter.formatTimestamp(Instant.parse("2026-05-19T12:34:56Z"));
        assertThat(t).startsWith("20260519-123456");
    }

    @Test
    @DisplayName("TC-DIAG-FW-007: sessionId='..' is sanitized; file lands inside jsonDir")
    void sessionIdTraversalIsBlocked() throws Exception {
        logStep("Use sessionId='..' and verify resolved path stays under jsonDir");
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 100);
        Path written = writer.write(buildRecord("..", "op1", Instant.parse("2026-05-19T12:00:00Z")));
        assertThat(written).isNotNull();
        // Critical invariant: the resolved write path stays under jsonDir.
        assertThat(written.toAbsolutePath().normalize())
            .startsWith(tempDir.toAbsolutePath().normalize());
        // Sanitization: each '.' is replaced with '_', so ".." becomes "__".
        // The session subdirectory is anything BUT the literal ".." (which would
        // escape jsonDir to its parent).
        Path parentEscape = tempDir.resolve("..");
        assertThat(written.getParent().toAbsolutePath().normalize())
            .isNotEqualTo(parentEscape.toAbsolutePath().normalize());
        // The parent of the written file is a direct child of tempDir.
        assertThat(written.getParent().toAbsolutePath().normalize().getParent())
            .isEqualTo(tempDir.toAbsolutePath().normalize());
    }

    @Test
    @DisplayName("TC-DIAG-FW-008: operationId path traversal is sanitized into filename")
    void operationIdTraversalIsBlocked() throws Exception {
        logStep("Use opId containing path separators and ..; assert file lands in session dir");
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 100);
        Path written = writer.write(buildRecord("good-session",
            "../../foo", Instant.parse("2026-05-19T12:00:00Z")));
        assertThat(written).isNotNull();
        assertThat(written.toAbsolutePath().normalize())
            .startsWith(tempDir.toAbsolutePath().normalize());
        // File must live under <tempDir>/good-session/, NOT escape via ..
        Path sessionDir = tempDir.resolve("good-session");
        assertThat(written.getParent().toAbsolutePath().normalize())
            .isEqualTo(sessionDir.toAbsolutePath().normalize());
        // The opId portion of the filename must not contain dots or slashes
        // (the timestamp prefix has hyphens; this fragment is what's after the stamp).
        String fileName = written.getFileName().toString();
        assertThat(fileName).endsWith(".json");
        assertThat(fileName).doesNotContain("/");
        // ".." cannot survive sanitization (dots are not in the allowed set).
        String stem = fileName.substring(0, fileName.length() - ".json".length());
        // stem = "<timestamp>-<sanitizedOpId>"; sanitized opId has no '.' / '/' / '\'
        assertThat(stem).doesNotContain("..");
    }

    @Test
    @DisplayName("TC-DIAG-FW-009: lone '.' sessionId is sanitized")
    void sessionIdLoneDotIsBlocked() throws Exception {
        DiagnosticFileWriter writer = new DiagnosticFileWriter(tempDir, 100);
        Path written = writer.write(buildRecord(".", "op", Instant.parse("2026-05-19T12:00:00Z")));
        assertThat(written).isNotNull();
        assertThat(written.toAbsolutePath().normalize())
            .startsWith(tempDir.toAbsolutePath().normalize());
        assertThat(Files.exists(tempDir.resolve("_"))).isTrue();
    }
}
