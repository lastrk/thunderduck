package com.thunderduck.connect.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@DisplayName("PathSchemeNormalizer Tests")
class PathSchemeNormalizerTest {

    @Test
    @DisplayName("s3a:// prefix is rewritten to s3:// preserving bucket and key")
    void s3aPrefixIsRewrittenToS3() {
        String input  = "s3a://nu-data-lake-non-incremental-tables-data-staging/aa/bb/cc";
        String output = PathSchemeNormalizer.normalizeS3Scheme(input);
        assertEquals("s3://nu-data-lake-non-incremental-tables-data-staging/aa/bb/cc", output);
    }

    @Test
    @DisplayName("s3:// prefix is left unchanged")
    void s3PrefixUnchanged() {
        String input = "s3://my-bucket/some/key";
        assertEquals(input, PathSchemeNormalizer.normalizeS3Scheme(input));
    }

    @Test
    @DisplayName("Paths with other schemes are left unchanged")
    void otherSchemesUnchanged() {
        assertEquals("hdfs://nn/path",      PathSchemeNormalizer.normalizeS3Scheme("hdfs://nn/path"));
        assertEquals("file:///tmp/data",    PathSchemeNormalizer.normalizeS3Scheme("file:///tmp/data"));
        assertEquals("/local/relative/path", PathSchemeNormalizer.normalizeS3Scheme("/local/relative/path"));
        assertEquals("s3n://bucket/key",    PathSchemeNormalizer.normalizeS3Scheme("s3n://bucket/key"));
    }

    @Test
    @DisplayName("null input returns null")
    void nullPassThrough() {
        assertNull(PathSchemeNormalizer.normalizeS3Scheme(null));
    }

    @Test
    @DisplayName("Empty string is left unchanged")
    void emptyStringUnchanged() {
        assertEquals("", PathSchemeNormalizer.normalizeS3Scheme(""));
    }

    @Test
    @DisplayName("Bare 's3a://' rewrites to 's3://' (no bucket)")
    void s3aPrefixOnly() {
        assertEquals("s3://", PathSchemeNormalizer.normalizeS3Scheme("s3a://"));
    }

    @Test
    @DisplayName("Scheme match is case-sensitive: 'S3A://' is left unchanged")
    void schemeMatchIsCaseSensitive() {
        // DuckDB and S3 URLs are conventionally lowercase. We don't paper over
        // upper-case variants — those would indicate a different problem.
        assertEquals("S3A://bucket/key", PathSchemeNormalizer.normalizeS3Scheme("S3A://bucket/key"));
    }

    @Test
    @DisplayName("Embedded 's3a://' substring is NOT rewritten — only prefix")
    void onlyPrefixIsRewritten() {
        String input = "s3://bucket/path/with/s3a://embedded/text";
        assertEquals(input, PathSchemeNormalizer.normalizeS3Scheme(input));
    }
}
