package com.thunderduck.connect.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("WriteDestination Tests")
class WriteDestinationTest {

    @Test
    @DisplayName(".parquet extension is a file destination")
    void parquetExtensionIsFile() {
        assertFalse(WriteDestination.isDirectory("s3://bucket/data/file.parquet", "parquet", false));
    }

    @Test
    @DisplayName(".csv extension is a file destination")
    void csvExtensionIsFile() {
        assertFalse(WriteDestination.isDirectory("/tmp/out.csv", "csv", false));
    }

    @Test
    @DisplayName(".json extension is a file destination")
    void jsonExtensionIsFile() {
        assertFalse(WriteDestination.isDirectory("/tmp/out.json", "json", false));
    }

    @Test
    @DisplayName(".gz.parquet (compressed extension) is a file destination")
    void gzParquetIsFile() {
        assertFalse(WriteDestination.isDirectory("/data/part-00000.gz.parquet", "parquet", false));
    }

    @Test
    @DisplayName("Path without extension is a directory destination")
    void noExtensionIsDirectory() {
        assertTrue(WriteDestination.isDirectory("s3://bucket/output_dir", "parquet", false));
    }

    @Test
    @DisplayName("Path with trailing slash is a directory destination")
    void trailingSlashIsDirectory() {
        assertTrue(WriteDestination.isDirectory("s3://bucket/output_dir/", "parquet", false));
    }

    @Test
    @DisplayName("Partitioning forces directory semantics off (DuckDB owns layout)")
    void partitioningOverridesPredicate() {
        // PARTITION_BY already controls layout; PER_THREAD_OUTPUT is mutually exclusive.
        assertFalse(WriteDestination.isDirectory("s3://bucket/output_dir", "parquet", true));
        assertFalse(WriteDestination.isDirectory("s3://bucket/output.parquet", "parquet", true));
    }

    @Test
    @DisplayName("Format check is case-insensitive")
    void formatCaseInsensitive() {
        assertFalse(WriteDestination.isDirectory("/data/out.PARQUET", "parquet", false));
        assertFalse(WriteDestination.isDirectory("/data/out.parquet", "PARQUET", false));
    }

    @Test
    @DisplayName("Path with .parquet in middle is still a directory")
    void parquetInMiddleIsDirectory() {
        assertTrue(WriteDestination.isDirectory("/data/foo.parquet.bak", "parquet", false));
    }
}
