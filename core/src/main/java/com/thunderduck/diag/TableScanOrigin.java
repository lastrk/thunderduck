package com.thunderduck.diag;

/**
 * Where the schema attached to a {@code TableScan} record came from.
 *
 * <p>Lives in {@code core} so the parser / planner can attach the origin tag
 * at the point the schema is resolved, without taking a {@code connect-server}
 * dependency. Mirrored by {@code TableScanSnapshot.Origin} in the
 * connect-server data-model record.
 */
public enum TableScanOrigin {
    /** The planner had a non-null schema available via {@code plan.inferSchema()}. */
    PLAN_PROVIDED,
    /** The diag layer issued a {@code DESCRIBE} against DuckDB to populate it. */
    DESCRIBE_INFERRED,
    /** A delta metadata round-trip populated it (delta_kernel / delta_scan). */
    DELTA_METADATA,
    /** No schema was available. */
    UNKNOWN
}
