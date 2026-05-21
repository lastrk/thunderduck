package com.thunderduck.diag;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Top-level JSON shape produced by the diag layer for a single query.
 *
 * <p>One record per {@code executePlan} call. Fields with no meaningful value
 * stay at their zero / null default — Jackson is configured to emit them
 * anyway (the shape is stable for downstream tooling).
 *
 * @param sessionId Spark Connect session identifier
 * @param operationId client-supplied operation id if present, else a locally
 *                    generated UUID
 * @param startedAt request start time, captured at
 *                  {@code DiagnosticContext.open}
 * @param compatMode "STRICT" or "RELAXED" — resolved at {@code close()} from
 *                   {@code SparkCompatMode.isStrictMode()}
 * @param extensionLoaded whether {@code thdck_spark_funcs} loaded
 *                        successfully (false when not requested or load failed)
 * @param sparkSqlInput the raw Spark SQL string for the
 *                      {@code root.hasSql() / sqlCommand} branches; null on
 *                      DataFrame API requests
 * @param generatedSql the generated DuckDB SQL plus join-path metadata
 * @param tableScans every TableScan the planner materialized, in plan order
 * @param timings per-phase wall-clock timings
 * @param resultRowCount total rows streamed back to the client (-1 if unknown)
 * @param resultColumnCount columns in the final result (-1 if unknown)
 * @param errors any exceptions encountered during the request
 */
public record DiagnosticRecord(
    String sessionId,
    String operationId,
    Instant startedAt,
    String compatMode,
    boolean extensionLoaded,
    String sparkSqlInput,
    GeneratedSQL generatedSql,
    List<TableScanSnapshot> tableScans,
    Timings timings,
    long resultRowCount,
    int resultColumnCount,
    DiagErrors errors
) {
    /**
     * Defensive constructor: normalizes the list fields and rejects required
     * nulls (sessionId, operationId, startedAt). String fields like
     * {@code compatMode} are tolerated as null to make tests cheaper to write.
     */
    public DiagnosticRecord {
        Objects.requireNonNull(sessionId, "sessionId must not be null");
        Objects.requireNonNull(operationId, "operationId must not be null");
        Objects.requireNonNull(startedAt, "startedAt must not be null");
        tableScans = tableScans == null
            ? Collections.emptyList()
            : List.copyOf(tableScans);
        if (timings == null) {
            timings = Timings.ZERO;
        }
        if (errors == null) {
            errors = DiagErrors.EMPTY;
        }
    }
}
