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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the join-path transition rule on {@link DiagnosticContext}:
 *
 * <ul>
 *   <li>{@code NONE -> SINGLE} stays {@code SINGLE}.</li>
 *   <li>{@code NONE -> FLAT_CHAIN} stays {@code FLAT_CHAIN}.</li>
 *   <li>Multiple identical transitions are idempotent.</li>
 *   <li>{@code SINGLE -> FLAT_CHAIN} becomes {@link JoinPath#MIXED}.</li>
 *   <li>{@code FLAT_CHAIN -> SINGLE} also becomes {@link JoinPath#MIXED}.</li>
 *   <li>Once {@code MIXED}, further recordings stay {@code MIXED}.</li>
 *   <li>{@code recordJoinPath(NONE)} is a no-op (does not reset).</li>
 * </ul>
 *
 * <p>The tests create a manager rooted in a temp dir (so the write does not
 * touch the project's default {@code ./thunderduck_diag/}), open a context
 * directly via {@code openForTesting}, drive transitions, and read the
 * resulting record via the package-private {@code buildRecordForTesting}
 * accessor on {@link DiagnosticContext}.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("JoinPath recording Tests")
public class JoinPathRecordingTest extends TestBase {

    private Path tempDir;
    private DiagnosticManager mgr;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("diag-jp-test-");
        DiagnosticConfig cfg = new DiagnosticConfig(true, tempDir, 1, 1000, false);
        mgr = DiagnosticManager.forTestingFromConfig(cfg);
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (tempDir != null && Files.exists(tempDir)) {
            try (var stream = Files.walk(tempDir)) {
                stream.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (Exception ignore) {
                            // Best-effort cleanup
                        }
                    });
            }
        }
    }

    private DiagnosticContext openContext() {
        return mgr.openForTesting("test-session", "op-" + Instant.now().toEpochMilli());
    }

    @Test
    @DisplayName("TC-DIAG-JP-001: single visitJoin call records SINGLE")
    void singleJoinIsSingle() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.SINGLE);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.SINGLE);
    }

    @Test
    @DisplayName("TC-DIAG-JP-002: three-way join records FLAT_CHAIN")
    void threeWayJoinIsFlatChain() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.FLAT_CHAIN);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.FLAT_CHAIN);
    }

    @Test
    @DisplayName("TC-DIAG-JP-003: repeated SINGLE remains SINGLE")
    void repeatedSingleIsIdempotent() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.SINGLE);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.SINGLE);
    }

    @Test
    @DisplayName("TC-DIAG-JP-004: SINGLE then FLAT_CHAIN becomes MIXED")
    void singleThenFlatChainBecomesMixed() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.FLAT_CHAIN);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.MIXED);
    }

    @Test
    @DisplayName("TC-DIAG-JP-005: FLAT_CHAIN then SINGLE becomes MIXED")
    void flatChainThenSingleBecomesMixed() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.FLAT_CHAIN);
        ctx.recordJoinPath(JoinPath.SINGLE);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.MIXED);
    }

    @Test
    @DisplayName("TC-DIAG-JP-006: MIXED is sticky")
    void mixedIsSticky() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.FLAT_CHAIN);
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.FLAT_CHAIN);
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.MIXED);
    }

    @Test
    @DisplayName("TC-DIAG-JP-007: recordJoinPath(NONE) is a no-op")
    void recordNoneIsNoop() {
        DiagnosticContext ctx = openContext();
        ctx.recordJoinPath(JoinPath.SINGLE);
        ctx.recordJoinPath(JoinPath.NONE);   // must not reset
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.SINGLE);
    }

    @Test
    @DisplayName("TC-DIAG-JP-008: no joins recorded means NONE")
    void noRecordsIsNone() {
        DiagnosticContext ctx = openContext();
        assertThat(ctx.buildRecordForTesting().generatedSql().joinPath())
            .isEqualTo(JoinPath.NONE);
    }
}
