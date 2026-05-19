package com.thunderduck.diag;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link DiagnosticContext#close()} strips CR/LF from the
 * client-controlled {@code sessionId} / {@code operationId} before they reach
 * the SLF4J log line, blocking log-injection attacks (H6).
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticContext log-injection sanitization Tests")
public class DiagnosticContextLogInjectionTest extends TestBase {

    private Path tempDir;
    private ListAppender<ILoggingEvent> appender;
    private ch.qos.logback.classic.Logger diagLogger;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("diag-loginj-");
        LoggerContext lc = (LoggerContext) LoggerFactory.getILoggerFactory();
        diagLogger = lc.getLogger("com.thunderduck.diag");
        appender = new ListAppender<>();
        appender.setContext(lc);
        appender.start();
        diagLogger.addAppender(appender);
        diagLogger.setLevel(Level.INFO);
        diagLogger.setAdditive(false);  // don't bubble up to console — keep test output clean
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (appender != null && diagLogger != null) {
            diagLogger.detachAppender(appender);
        }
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

    @Test
    @DisplayName("TC-DIAG-LOGINJ-001: CRLF in operationId is replaced before logging")
    void crlfInOperationIdIsStripped() throws Exception {
        logStep("Open a context with newline-bearing opId; close; assert no raw newline in 'diag captured' line");
        DiagnosticConfig cfg = DiagnosticConfig.disabled().withCliOverrides(
            true, tempDir.toString(), 1, 100, false);
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(cfg);

        try (DiagnosticContext ctx = mgr.openForTesting("good-session", "foo\nbar\rbaz")) {
            ctx.recordGeneratedSql("SELECT 1");
        }

        ILoggingEvent captured = findCapturedLog();
        assertThat(captured).isNotNull();
        String formatted = captured.getFormattedMessage();
        // The literal opId must have its CR/LF replaced with '_'.
        assertThat(formatted).contains("foo_bar_baz");
        assertThat(formatted).doesNotContain("foo\nbar");
        assertThat(formatted).doesNotContain("bar\r");
    }

    @Test
    @DisplayName("TC-DIAG-LOGINJ-002: CRLF in sessionId is replaced before logging")
    void crlfInSessionIdIsStripped() throws Exception {
        DiagnosticConfig cfg = DiagnosticConfig.disabled().withCliOverrides(
            true, tempDir.toString(), 1, 100, false);
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(cfg);

        try (DiagnosticContext ctx = mgr.openForTesting("evil\nsession", "op-1")) {
            ctx.recordGeneratedSql("SELECT 1");
        }

        ILoggingEvent captured = findCapturedLog();
        assertThat(captured).isNotNull();
        String formatted = captured.getFormattedMessage();
        assertThat(formatted).contains("evil_session");
        assertThat(formatted).doesNotContain("evil\nsession");
    }

    private ILoggingEvent findCapturedLog() {
        return appender.list.stream()
            .filter(e -> e.getFormattedMessage().startsWith("diag captured:"))
            .findFirst()
            .orElse(null);
    }
}
