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
    @DisplayName("s3a:// directory path gets glob appended")
    void testS3aDirectoryPath() {
        assertThat(RelationConverter.resolveParquetPath("s3a://bucket/dir"))
            .isEqualTo("s3a://bucket/dir/**/*.parquet");
    }
}
