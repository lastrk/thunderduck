package com.thunderduck.diag;

import java.util.Map;

/**
 * SPI for pushing per-query diagnostic events from {@code core} to the
 * request-scoped recorder owned by the {@code connect-server} module.
 *
 * <p>Implementations live in {@code connect-server}. The {@code core} module
 * sees only this interface, plus the {@link #NOOP} singleton that serves as
 * the default when no diagnostic context is active. This keeps the dependency
 * direction one-way (connect-server depends on core, not the other way around)
 * while still letting deep-call-stack code in {@code SQLGenerator} and the
 * SparkSQL parser report join-path / compat-mode / table-scan events without
 * having to thread a recorder argument through every call site.
 *
 * <p>All methods on the {@link #NOOP} instance are guaranteed cheap (empty
 * bodies). Callers are expected to invoke {@link DiagSinks#current()} once at
 * the point they have something to report and pass the result through to the
 * appropriate method.
 */
public interface DiagSink {

    /**
     * Records which SQL-generation path produced a join.
     *
     * <p>See {@link JoinPath} for the semantics of each value. The recorder is
     * expected to follow the transition rule
     * {@code NONE -> SINGLE | FLAT_CHAIN} and {@code anything-else -> MIXED};
     * implementations may also short-circuit no-op transitions
     * ({@code SINGLE -> SINGLE} stays {@code SINGLE}).
     *
     * @param path the path taken by the join just generated
     */
    void recordJoinPath(JoinPath path);

    /**
     * Records the compatibility mode active when SQL generation started.
     *
     * <p>This is read once per request from
     * {@code SparkCompatMode.isStrictMode()} /
     * {@code SparkCompatMode.isExtensionLoaded()}; subsequent calls within the
     * same request typically overwrite with identical values and are harmless.
     *
     * @param strict whether the extension is loaded and strict-mode behavior is active
     * @param extensionLoaded whether the {@code thdck_spark_funcs} extension is loaded
     */
    void recordCompatMode(boolean strict, boolean extensionLoaded);

    /**
     * Records a single table scan node as it is materialized.
     *
     * <p>Multiple calls per request are expected — one per
     * {@code TableScan} the planner creates. The recorder appends; nothing is
     * deduplicated.
     *
     * @param source the file path or table reference (caller's responsibility to redact, see
     *               {@code DiagnosticConfig.redactPaths})
     * @param format the {@code TableScan.TableFormat} name (PARQUET / DELTA / ICEBERG / TABLE)
     * @param options the options map (may be empty, never null)
     * @param schemaPretty a multi-line schema string (e.g. {@code StructType.toString()});
     *                     may be {@code null} when the planner has no schema yet
     * @param origin where the schema came from (PLAN_PROVIDED / DESCRIBE_INFERRED /
     *               DELTA_METADATA / UNKNOWN)
     */
    void recordTableScan(String source, String format, Map<String, String> options,
                         String schemaPretty, TableScanOrigin origin);

    /**
     * Singleton no-op sink. Used by {@link DiagSinks#current()} whenever the
     * caller has not installed a real sink. All methods are empty.
     */
    DiagSink NOOP = new DiagSink() {
        @Override public void recordJoinPath(JoinPath path) { }
        @Override public void recordCompatMode(boolean strict, boolean extensionLoaded) { }
        @Override public void recordTableScan(String source, String format,
                                              Map<String, String> options,
                                              String schemaPretty, TableScanOrigin origin) { }
    };
}
