package com.thunderduck.diag;

import com.thunderduck.connect.service.QueryTimingStats;

/**
 * Per-phase timings (in milliseconds) for a single query, mirroring the
 * existing {@link QueryTimingStats} structure but as an immutable record
 * suitable for JSON serialization.
 *
 * @param sqlParseMs Spark SQL parse / transform (ANTLR + AST builder)
 * @param planConvertMs protobuf-plan to LogicalPlan conversion
 * @param sqlGenerateMs LogicalPlan to DuckDB SQL string
 * @param schemaResolveMs schema resolution / UnresolvedType resolution
 * @param duckdbExecuteMs DuckDB execution (time to first Arrow batch)
 * @param resultStreamMs streaming all Arrow batches to the gRPC client
 * @param totalMs end-to-end wall-clock time
 */
public record Timings(
    double sqlParseMs,
    double planConvertMs,
    double sqlGenerateMs,
    double schemaResolveMs,
    double duckdbExecuteMs,
    double resultStreamMs,
    double totalMs
) {

    /** A record with all fields zero — used when no timing data has been collected. */
    public static final Timings ZERO = new Timings(0, 0, 0, 0, 0, 0, 0);

    /**
     * Builds a {@code Timings} record from a {@link QueryTimingStats} instance.
     *
     * <p>Returns {@link #ZERO} when {@code stats} is {@code null}, so callers
     * can safely pass through the stats slot of the diagnostic context.
     *
     * @param stats the existing per-request timing collector, or null
     * @return an immutable Timings record
     */
    public static Timings fromQueryTimingStats(QueryTimingStats stats) {
        if (stats == null) {
            return ZERO;
        }
        return new Timings(
            stats.getSqlParseMs(),
            stats.getPlanConvertMs(),
            stats.getSqlGenerateMs(),
            stats.getSchemaResolveMs(),
            stats.getDuckdbExecuteMs(),
            stats.getResultStreamMs(),
            stats.getTotalMs()
        );
    }
}
