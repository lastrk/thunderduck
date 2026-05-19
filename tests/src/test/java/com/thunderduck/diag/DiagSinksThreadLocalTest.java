package com.thunderduck.diag;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link DiagSinks} {@code ThreadLocal} contract:
 *
 * <ul>
 *   <li>Default (no install) returns {@link DiagSink#NOOP}.</li>
 *   <li>Set / clear are symmetric.</li>
 *   <li>{@code clear()} runs even when the body throws — verified by the
 *       canonical try/finally usage.</li>
 *   <li>Concurrent threads see independent sinks.</li>
 *   <li>Null sinks are rejected.</li>
 * </ul>
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagSinks ThreadLocal Tests")
public class DiagSinksThreadLocalTest extends TestBase {

    @Test
    @DisplayName("TC-DIAG-TL-001: default returns NOOP, not null")
    void defaultIsNoop() {
        DiagSinks.clear(); // belt-and-suspenders: ensure clean state for this thread
        assertThat(DiagSinks.current()).isSameAs(DiagSink.NOOP);
    }

    @Test
    @DisplayName("TC-DIAG-TL-002: set then clear restores NOOP")
    void setClearRestoresNoop() {
        CountingSink sink = new CountingSink();
        DiagSinks.set(sink);
        try {
            assertThat(DiagSinks.current()).isSameAs(sink);
        } finally {
            DiagSinks.clear();
        }
        assertThat(DiagSinks.current()).isSameAs(DiagSink.NOOP);
    }

    @Test
    @DisplayName("TC-DIAG-TL-003: finally-clear runs even when body throws")
    void clearRunsOnException() {
        CountingSink sink = new CountingSink();
        DiagSinks.set(sink);
        try {
            assertThatThrownBy(() -> {
                try {
                    throw new RuntimeException("boom");
                } finally {
                    DiagSinks.clear();
                }
            }).isInstanceOf(RuntimeException.class);
        } finally {
            // safety net for any unhandled path
            DiagSinks.clear();
        }
        assertThat(DiagSinks.current()).isSameAs(DiagSink.NOOP);
    }

    @Test
    @DisplayName("TC-DIAG-TL-004: null sink rejected")
    void nullSinkRejected() {
        assertThatThrownBy(() -> DiagSinks.set(null))
            .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("TC-DIAG-TL-005: concurrent threads see independent sinks")
    void concurrentThreadsHaveIndependentSinks() throws Exception {
        CountingSink sinkA = new CountingSink();
        CountingSink sinkB = new CountingSink();

        CountDownLatch startAB = new CountDownLatch(2);
        CountDownLatch holdSinks = new CountDownLatch(1);
        AtomicReference<DiagSink> observedA = new AtomicReference<>();
        AtomicReference<DiagSink> observedB = new AtomicReference<>();

        Thread tA = new Thread(() -> {
            DiagSinks.set(sinkA);
            try {
                startAB.countDown();
                holdSinks.await();
                observedA.set(DiagSinks.current());
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } finally {
                DiagSinks.clear();
            }
        }, "diag-sink-test-A");

        Thread tB = new Thread(() -> {
            DiagSinks.set(sinkB);
            try {
                startAB.countDown();
                holdSinks.await();
                observedB.set(DiagSinks.current());
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } finally {
                DiagSinks.clear();
            }
        }, "diag-sink-test-B");

        tA.start();
        tB.start();
        startAB.await();
        holdSinks.countDown();
        tA.join(5_000);
        tB.join(5_000);

        assertThat(observedA.get()).isSameAs(sinkA);
        assertThat(observedB.get()).isSameAs(sinkB);
    }

    /**
     * Minimal sink that just counts invocations. Used here only to give us a
     * sink-identity to compare with {@code assertThat(...).isSameAs(...)}.
     */
    private static class CountingSink implements DiagSink {
        final Map<String, Integer> calls = new ConcurrentHashMap<>();
        @Override public void recordJoinPath(JoinPath path) {
            calls.merge("joinPath", 1, Integer::sum);
        }
        @Override public void recordCompatMode(boolean strict, boolean extensionLoaded) {
            calls.merge("compatMode", 1, Integer::sum);
        }
        @Override public void recordTableScan(String source, String format,
                                              Map<String, String> options,
                                              String schemaPretty, TableScanOrigin origin) {
            calls.merge("tableScan", 1, Integer::sum);
        }
    }
}
