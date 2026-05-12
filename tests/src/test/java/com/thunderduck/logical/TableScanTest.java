package com.thunderduck.logical;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.generator.SQLGenerator;

import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for TableScan — verifies SQL generation for parquet reads,
 * including directory path expansion for S3.
 *
 * @see TableScan
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("TableScan Unit Tests")
public class TableScanTest extends TestBase {

    private SQLGenerator generator;

    @Override
    protected void doSetUp() {
        generator = new SQLGenerator();
    }

    @Nested
    @DisplayName("Parquet directory expansion")
    class DirectoryExpansionTests {

        @Test
        @DisplayName("S3 directory path gets glob appended")
        void testS3DirectoryPath() {
            var scan = new TableScan("s3://bucket/tpch/sf1/customer",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('s3://bucket/tpch/sf1/customer/**/*.parquet')");
        }

        @Test
        @DisplayName("S3 directory path with trailing slash gets glob appended")
        void testS3DirectoryPathTrailingSlash() {
            var scan = new TableScan("s3://bucket/tpch/sf1/customer/",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('s3://bucket/tpch/sf1/customer/**/*.parquet')");
        }

        @Test
        @DisplayName("Local directory path gets glob appended")
        void testLocalDirectoryPath() {
            var scan = new TableScan("/data/tpch/customer",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('/data/tpch/customer/**/*.parquet')");
        }

        @Test
        @DisplayName("Explicit .parquet file path is unchanged")
        void testExplicitParquetFile() {
            var scan = new TableScan("s3://bucket/data/file.parquet",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('s3://bucket/data/file.parquet')");
            assertThat(sql).doesNotContain("**");
        }

        @Test
        @DisplayName("Gzipped parquet file path is unchanged")
        void testGzipParquetFile() {
            var scan = new TableScan("/data/part-00000.gz.parquet",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('/data/part-00000.gz.parquet')");
            assertThat(sql).doesNotContain("**");
        }
    }

    @Nested
    @DisplayName("Non-parquet formats unchanged")
    class OtherFormatsTests {

        @Test
        @DisplayName("Delta format uses delta_scan without glob")
        void testDeltaFormat() {
            var scan = new TableScan("s3://bucket/delta-table",
                TableScan.TableFormat.DELTA, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("delta_scan('s3://bucket/delta-table')");
            assertThat(sql).doesNotContain("**");
        }

        @Test
        @DisplayName("Table format uses identifier quoting")
        void testTableFormat() {
            var scan = new TableScan("my_table",
                TableScan.TableFormat.TABLE, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("FROM \"my_table\"");
            assertThat(sql).doesNotContain("read_parquet");
        }
    }
}
