package com.thunderduck.logical;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.generator.SQLGenerator;

import java.util.Map;

import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for TableScan — verifies SQL generation for parquet reads.
 * Directory path resolution is tested in RelationConverterTest since it
 * happens at conversion time (before TableScan construction).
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
    @DisplayName("Parquet SQL generation")
    class ParquetTests {

        @Test
        @DisplayName("Pre-resolved glob path is passed through to read_parquet")
        void testGlobPathPassedThrough() {
            var scan = new TableScan("s3://bucket/tpch/sf1/customer/**/*.parquet",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('s3://bucket/tpch/sf1/customer/**/*.parquet')");
        }

        @Test
        @DisplayName("Explicit .parquet file path is unchanged")
        void testExplicitParquetFile() {
            var scan = new TableScan("s3://bucket/data/file.parquet",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('s3://bucket/data/file.parquet')");
        }

        @Test
        @DisplayName("Gzipped parquet file path is unchanged")
        void testGzipParquetFile() {
            var scan = new TableScan("/data/part-00000.gz.parquet",
                TableScan.TableFormat.PARQUET, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("read_parquet('/data/part-00000.gz.parquet')");
        }
    }

    @Nested
    @DisplayName("Non-parquet formats")
    class OtherFormatsTests {

        @Test
        @DisplayName("Delta format uses delta_scan")
        void testDeltaFormat() {
            var scan = new TableScan("s3://bucket/delta-table",
                TableScan.TableFormat.DELTA, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("delta_scan('s3://bucket/delta-table')");
        }

        @Test
        @DisplayName("Delta with version option emits unquoted numeric version")
        void testDeltaWithVersion() {
            var scan = new TableScan("s3://bucket/delta-table",
                TableScan.TableFormat.DELTA,
                Map.of("version", "42"),
                null);
            String sql = scan.toSQL(generator);
            assertThat(sql).isEqualTo(
                "SELECT * FROM delta_scan('s3://bucket/delta-table', version => 42)");
        }

        @Test
        @DisplayName("Delta with timestamp option emits quoted ISO-8601 literal")
        void testDeltaWithTimestamp() {
            var scan = new TableScan("/data/delta-table",
                TableScan.TableFormat.DELTA,
                Map.of("timestamp", "2025-10-14T10:00:00Z"),
                null);
            String sql = scan.toSQL(generator);
            assertThat(sql).isEqualTo(
                "SELECT * FROM delta_scan('/data/delta-table', timestamp => '2025-10-14T10:00:00Z')");
        }

        @Test
        @DisplayName("Delta with empty options is identical to no-options form")
        void testDeltaWithEmptyOptions() {
            var scan = new TableScan("/tmp/delta-table",
                TableScan.TableFormat.DELTA,
                Map.of("version", "", "timestamp", ""),
                null);
            String sql = scan.toSQL(generator);
            assertThat(sql).isEqualTo("SELECT * FROM delta_scan('/tmp/delta-table')");
        }

        @Test
        @DisplayName("Delta with both version+timestamp prefers version (mutex enforced upstream)")
        void testDeltaVersionTakesPrecedenceOverTimestamp() {
            var scan = new TableScan("/tmp/delta-table",
                TableScan.TableFormat.DELTA,
                Map.of("version", "7", "timestamp", "2025-10-14T10:00:00Z"),
                null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("version => 7");
            assertThat(sql).doesNotContain("timestamp =>");
        }

        @Test
        @DisplayName("Table format uses identifier quoting")
        void testTableFormat() {
            var scan = new TableScan("my_table",
                TableScan.TableFormat.TABLE, null);
            String sql = scan.toSQL(generator);
            assertThat(sql).contains("FROM \"my_table\"");
        }
    }
}
