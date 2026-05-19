package com.thunderduck.diag;

import com.thunderduck.connect.service.QueryTimingStats;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the recorder methods on {@link DiagnosticContext} that
 * close the H2 (result meta) and H3 (timings on SparkSQL path) wiring gaps.
 *
 * <p>These tests verify that the data model carries the values through to
 * the built {@link DiagnosticRecord}. The call-site wiring in
 * {@code SparkConnectServiceImpl.executeSQLStreaming} is exercised by the
 * integration tests.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticContext recording Tests")
public class DiagnosticContextRecordingTest extends TestBase {

    @Test
    @DisplayName("TC-DIAG-CTX-001: recordResultMeta populates result_row_count / result_column_count")
    void resultMetaPropagatesToRecord() {
        logStep("Open context, record meta, snapshot record; expect non-default values");
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(DiagnosticConfig.disabled());
        DiagnosticContext ctx = mgr.openForTesting("s1", "op1");
        try {
            ctx.recordResultMeta(42L, 7);
            DiagnosticRecord rec = ctx.buildRecordForTesting();
            assertThat(rec.resultRowCount()).isEqualTo(42L);
            assertThat(rec.resultColumnCount()).isEqualTo(7);
        } finally {
            ctx.close();
        }
    }

    @Test
    @DisplayName("TC-DIAG-CTX-002: recordResultMeta default is -1 / -1 when never called")
    void resultMetaDefaultsToMinusOne() {
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(DiagnosticConfig.disabled());
        DiagnosticContext ctx = mgr.openForTesting("s1", "op1");
        try {
            DiagnosticRecord rec = ctx.buildRecordForTesting();
            assertThat(rec.resultRowCount()).isEqualTo(-1L);
            assertThat(rec.resultColumnCount()).isEqualTo(-1);
        } finally {
            ctx.close();
        }
    }

    @Test
    @DisplayName("TC-DIAG-CTX-003: recordTimings on SparkSQL-style flow yields non-zero totals")
    void timingsPropagateToRecord() throws Exception {
        logStep("Build a QueryTimingStats with real elapsed time; push to context; assert non-ZERO");
        QueryTimingStats stats = new QueryTimingStats();
        stats.startTotal();
        // Force at least one millisecond to elapse so totalMs() > 0.
        Thread.sleep(2);
        stats.stopTotal();

        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(DiagnosticConfig.disabled());
        DiagnosticContext ctx = mgr.openForTesting("s1", "op1");
        try {
            ctx.recordTimings(stats);
            DiagnosticRecord rec = ctx.buildRecordForTesting();
            // Was the H3 bug: SparkSQL branch never called recordTimings, so timings stayed ZERO.
            assertThat(rec.timings()).isNotEqualTo(Timings.ZERO);
            assertThat(rec.timings().totalMs()).isGreaterThan(0.0);
        } finally {
            ctx.close();
        }
    }

    @Test
    @DisplayName("TC-DIAG-CTX-004: timings default to ZERO when never recorded")
    void timingsDefaultIsZero() {
        DiagnosticManager mgr = DiagnosticManager.forTestingFromConfig(DiagnosticConfig.disabled());
        DiagnosticContext ctx = mgr.openForTesting("s1", "op1");
        try {
            DiagnosticRecord rec = ctx.buildRecordForTesting();
            assertThat(rec.timings()).isEqualTo(Timings.ZERO);
        } finally {
            ctx.close();
        }
    }
}
