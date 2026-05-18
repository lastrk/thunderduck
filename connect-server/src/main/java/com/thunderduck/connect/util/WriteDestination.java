package com.thunderduck.connect.util;

/**
 * Decides whether a Spark Connect {@code WriteOperation} destination should
 * be treated as a directory (one or more part files inside) or a single file.
 *
 * <p>Spark's {@code df.write.parquet("s3://bucket/dir")} writes part files
 * (e.g. {@code part-00000.parquet}) into a directory. DuckDB's default
 * {@code COPY ... TO '<path>'} instead writes a single object at the literal
 * path. To bridge this convention gap, thunderduck enables DuckDB's
 * {@code PER_THREAD_OUTPUT} option when the destination "looks like" a
 * directory — i.e. the path lacks the format extension.
 *
 * <p>The heuristic mirrors the read side
 * ({@code RelationConverter.resolveParquetPath}): a path is a directory
 * when it does not end in {@code .<format>} or {@code .gz.<format>}.
 * When {@code PARTITION_BY} is used, DuckDB already controls layout, and
 * {@code PER_THREAD_OUTPUT} is mutually exclusive with partitioning — so
 * we report the destination as "not a directory" and let the partitioning
 * machinery do its job.
 */
public final class WriteDestination {

    private WriteDestination() {}

    /**
     * Returns true when {@code path} should be treated as a directory
     * destination (caller should enable {@code PER_THREAD_OUTPUT}).
     *
     * @param path the destination path (already S3-scheme-normalized)
     * @param format the write format (parquet, csv, json) — case-insensitive
     * @param hasPartitioning whether the WriteOperation has PARTITION_BY columns
     * @return true if the destination should be written as a directory
     */
    public static boolean isDirectory(String path, String format, boolean hasPartitioning) {
        if (hasPartitioning) {
            return false;
        }
        String fmt = format.toLowerCase();
        String lower = path.toLowerCase();
        return !(lower.endsWith("." + fmt) || lower.endsWith(".gz." + fmt));
    }
}
