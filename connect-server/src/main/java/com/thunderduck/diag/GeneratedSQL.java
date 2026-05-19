package com.thunderduck.diag;

/**
 * The generated DuckDB SQL string for a query, together with which
 * SQL-generation path was used for any {@code Join} nodes.
 *
 * @param duckdbSql the final DuckDB SQL string that gets sent to the engine;
 *                  may be {@code null} when SQL generation failed (the
 *                  failure is captured separately under {@code DiagErrors})
 * @param joinPath which SQL-generation path was taken — see {@link JoinPath}
 */
public record GeneratedSQL(String duckdbSql, JoinPath joinPath) {
}
