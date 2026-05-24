package com.thunderduck.connect.sql;

/**
 * Detects SparkSQL metadata statements ({@code DESCRIBE}, {@code DESC},
 * {@code SHOW}, {@code EXPLAIN}) that DuckDB understands natively but that
 * the Thunderduck SparkSQL parser does not model as a {@code LogicalPlan}.
 *
 * <p>These statements must bypass {@code SparkSQLParser+SQLGenerator} and run
 * against DuckDB verbatim — otherwise the parser returns {@code null} and
 * downstream code (SQL generation, {@code RelationConverter.convert}) fails
 * with an opaque {@link NullPointerException}.
 *
 * <p>Used by both {@code SparkConnectServiceImpl} (executePlan/analyzePlan
 * top-level routing) and {@code RelationConverter.convertSQL} (when the SQL
 * relation is nested under DataFrame ops like {@code .limit(N)} /
 * {@code .offset(N)} which PySpark inserts for {@code .collect()} /
 * {@code .toPandas()}).
 */
public final class MetadataStatements {

    private MetadataStatements() {}

    public static boolean isMetadataStatement(String sql) {
        if (sql == null || sql.isEmpty()) {
            return false;
        }
        String trimmed = sql.trim().toUpperCase();
        return matchesKeyword(trimmed, "DESCRIBE")
            || matchesKeyword(trimmed, "DESC")
            || matchesKeyword(trimmed, "SHOW")
            || matchesKeyword(trimmed, "EXPLAIN");
    }

    private static boolean matchesKeyword(String trimmedUpperSql, String keyword) {
        if (!trimmedUpperSql.startsWith(keyword)) {
            return false;
        }
        return trimmedUpperSql.length() == keyword.length()
            || Character.isWhitespace(trimmedUpperSql.charAt(keyword.length()));
    }
}
