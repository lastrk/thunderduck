package com.thunderduck.connect.util;

/**
 * Normalizes URL schemes on storage paths so they reach DuckDB in a form its
 * native handlers understand.
 *
 * <p>Spark clients commonly emit Hadoop-style {@code s3a://} URLs for S3
 * locations (this is the scheme handled by Hadoop's S3A FileSystem). DuckDB's
 * httpfs extension only recognizes {@code s3://}. Without normalization,
 * thunderduck receives an {@code s3a://...} path, embeds it verbatim in a
 * {@code COPY ... TO} or {@code read_parquet(...)} call, and DuckDB falls
 * through to its generic HTTP handler — which responds to the S3 endpoint with
 * an HTTP 301 ("Moved Permanently") and fails.
 *
 * <p>The two schemes refer to the same bucket; the difference is purely a
 * Spark/Hadoop convention vs. DuckDB convention. Translating
 * {@code s3a://bucket/key} to {@code s3://bucket/key} is safe and
 * round-trippable: the resulting path is the canonical S3 form.
 *
 * <p>This class only normalizes the S3A → S3 case. Other Hadoop schemes
 * (s3n://, hdfs://, file://) are left untouched — if and when those need
 * support, add a case here.
 */
public final class PathSchemeNormalizer {

    private PathSchemeNormalizer() {}

    /**
     * Rewrites the Hadoop S3A scheme to the canonical S3 scheme.
     *
     * @param path a storage path, possibly {@code null}
     * @return the input path with an {@code s3a://} prefix rewritten to
     *         {@code s3://}; otherwise the input is returned unchanged.
     *         {@code null} input returns {@code null}.
     */
    public static String normalizeS3Scheme(String path) {
        if (path == null) {
            return null;
        }
        if (path.startsWith("s3a://")) {
            return "s3://" + path.substring("s3a://".length());
        }
        return path;
    }
}
