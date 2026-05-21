package com.thunderduck.diag;

import java.util.Map;

/**
 * Adapter from the {@code core} {@link DiagSink} SPI to a request-scoped
 * {@link DiagnosticContext}.
 *
 * <p>The {@code SQLGenerator} (in {@code core}) and the SparkSQL parser
 * (also in {@code core}) read {@code DiagSinks.current()} and push events
 * through this object, which forwards them to the per-request context.
 *
 * <p>Holds a strong reference to its context; one bridge instance per
 * {@code DiagnosticContext}.
 */
public class DiagBridgeSink implements DiagSink {

    private final DiagnosticContext context;

    /**
     * @param context the per-request recorder to forward to
     */
    public DiagBridgeSink(DiagnosticContext context) {
        this.context = context;
    }

    @Override
    public void recordJoinPath(JoinPath path) {
        context.recordJoinPath(path);
    }

    @Override
    public void recordCompatMode(boolean strict, boolean extensionLoaded) {
        context.recordCompatMode(strict, extensionLoaded);
    }

    @Override
    public void recordTableScan(String source, String format, Map<String, String> options,
                                String schemaPretty, TableScanOrigin origin) {
        context.recordTableScan(source, format, options, schemaPretty, origin);
    }
}
