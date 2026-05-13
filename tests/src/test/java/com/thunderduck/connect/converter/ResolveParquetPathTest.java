package com.thunderduck.connect.converter;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

/**
 * Tests for RelationConverter.resolveParquetPath() — directory-to-glob resolution.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("Parquet Directory Path Resolution Tests")
public class ResolveParquetPathTest extends TestBase {

    @Test
    @DisplayName("S3 directory path gets glob appended")
    void testS3DirectoryPath() {
        assertThat(RelationConverter.resolveParquetPath("s3://bucket/tpch/sf1/customer"))
            .isEqualTo("s3://bucket/tpch/sf1/customer/**/*.parquet");
    }

    @Test
    @DisplayName("S3 directory with trailing slash gets glob appended")
    void testS3DirectoryTrailingSlash() {
        assertThat(RelationConverter.resolveParquetPath("s3://bucket/tpch/sf1/customer/"))
            .isEqualTo("s3://bucket/tpch/sf1/customer/**/*.parquet");
    }

    @Test
    @DisplayName("Local directory path gets glob appended")
    void testLocalDirectoryPath() {
        assertThat(RelationConverter.resolveParquetPath("/data/tpch/customer"))
            .isEqualTo("/data/tpch/customer/**/*.parquet");
    }

    @Test
    @DisplayName("Explicit .parquet file is unchanged")
    void testExplicitParquetFile() {
        assertThat(RelationConverter.resolveParquetPath("s3://bucket/data/file.parquet"))
            .isEqualTo("s3://bucket/data/file.parquet");
    }

    @Test
    @DisplayName("Gzipped parquet file is unchanged")
    void testGzipParquetFile() {
        assertThat(RelationConverter.resolveParquetPath("/data/part-00000.gz.parquet"))
            .isEqualTo("/data/part-00000.gz.parquet");
    }

    @Test
    @DisplayName("s3a:// directory path is normalized to s3:// before glob is appended")
    void testS3aDirectoryPath() {
        // s3a:// is the Hadoop S3A scheme; DuckDB's httpfs only handles s3://.
        // PathSchemeNormalizer.normalizeS3Scheme runs at the top of
        // resolveParquetPath so all downstream consumers (glob expansion,
        // schema inference, read_parquet SQL) see the canonical s3:// form.
        assertThat(RelationConverter.resolveParquetPath("s3a://bucket/dir"))
            .isEqualTo("s3://bucket/dir/**/*.parquet");
    }

    @Test
    @DisplayName("s3a:// explicit parquet file is normalized to s3:// (unchanged path otherwise)")
    void testS3aExplicitParquetFile() {
        assertThat(RelationConverter.resolveParquetPath("s3a://bucket/data/file.parquet"))
            .isEqualTo("s3://bucket/data/file.parquet");
    }
}
