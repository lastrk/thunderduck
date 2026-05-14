package com.thunderduck.connect.converter;

import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.TableScan;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.apache.spark.connect.proto.Read;
import org.apache.spark.connect.proto.Relation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the delta branch of RelationConverter.convertRead — covers
 * format dispatch + Spark's versionAsOf / timestampAsOf time-travel options.
 *
 * <p>The converter is constructed without a SchemaInferrer here so the tests
 * stay hermetic (no DuckDB connection). Schema inference is exercised in the
 * Python differential tests instead.
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter Delta Read Tests")
public class RelationConverterReadDeltaTest extends TestBase {

    private RelationConverter converter;

    @Override
    protected void doSetUp() {
        converter = new RelationConverter(new ExpressionConverter());
    }

    private static Relation deltaRead(String path, java.util.Map<String, String> options) {
        Read.DataSource.Builder dataSource = Read.DataSource.newBuilder()
            .setFormat("delta")
            .addPaths(path);
        options.forEach(dataSource::putOptions);
        return Relation.newBuilder()
            .setRead(Read.newBuilder().setDataSource(dataSource).build())
            .build();
    }

    @Nested
    @DisplayName("Format dispatch")
    class FormatDispatch {

        @Test
        @DisplayName("TC-READ-DELTA-001: format=delta produces a TableScan in DELTA format")
        void testDeltaFormatDispatch() {
            LogicalPlan plan = converter.convert(deltaRead("/data/delta-tbl", java.util.Map.of()));

            assertThat(plan).isInstanceOf(TableScan.class);
            TableScan scan = (TableScan) plan;
            assertThat(scan.format()).isEqualTo(TableScan.TableFormat.DELTA);
            assertThat(scan.source()).isEqualTo("/data/delta-tbl");
            assertThat(scan.options()).doesNotContainKeys("version", "timestamp");
        }

        @Test
        @DisplayName("TC-READ-DELTA-002: missing path raises PlanConversionException")
        void testNoPathThrows() {
            Read.DataSource dataSource = Read.DataSource.newBuilder()
                .setFormat("delta")
                .build();
            Relation relation = Relation.newBuilder()
                .setRead(Read.newBuilder().setDataSource(dataSource).build())
                .build();

            assertThatThrownBy(() -> converter.convert(relation))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("No path specified for delta read");
        }
    }

    @Nested
    @DisplayName("Time travel options")
    class TimeTravel {

        @Test
        @DisplayName("TC-READ-DELTA-003: versionAsOf flows into TableScan options as 'version'")
        void testVersionAsOfFlow() {
            LogicalPlan plan = converter.convert(
                deltaRead("s3://bkt/tbl", java.util.Map.of("versionAsOf", "42")));

            TableScan scan = (TableScan) plan;
            assertThat(scan.options()).containsEntry("version", "42");
            assertThat(scan.options()).doesNotContainKey("timestamp");
        }

        @Test
        @DisplayName("TC-READ-DELTA-004: timestampAsOf flows into TableScan options as 'timestamp'")
        void testTimestampAsOfFlow() {
            LogicalPlan plan = converter.convert(
                deltaRead("s3://bkt/tbl",
                    java.util.Map.of("timestampAsOf", "2026-01-15T10:00:00Z")));

            TableScan scan = (TableScan) plan;
            assertThat(scan.options()).containsEntry("timestamp", "2026-01-15T10:00:00Z");
            assertThat(scan.options()).doesNotContainKey("version");
        }

        @Test
        @DisplayName("TC-READ-DELTA-005: setting both versionAsOf and timestampAsOf throws")
        void testBothTimeTravelOptionsThrows() {
            Relation relation = deltaRead("s3://bkt/tbl", java.util.Map.of(
                "versionAsOf", "5",
                "timestampAsOf", "2026-01-15T10:00:00Z"));

            assertThatThrownBy(() -> converter.convert(relation))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("Cannot specify both versionAsOf and timestampAsOf");
        }

        @Test
        @DisplayName("TC-READ-DELTA-006: non-numeric versionAsOf throws with descriptive message")
        void testBadVersionAsOfThrows() {
            Relation relation = deltaRead("s3://bkt/tbl",
                java.util.Map.of("versionAsOf", "not-a-number"));

            assertThatThrownBy(() -> converter.convert(relation))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("versionAsOf must be a non-negative integer")
                .hasMessageContaining("not-a-number");
        }

        @Test
        @DisplayName("TC-READ-DELTA-007: negative versionAsOf rejected by DeltaLakeReader.atVersion")
        void testNegativeVersionRejected() {
            Relation relation = deltaRead("s3://bkt/tbl",
                java.util.Map.of("versionAsOf", "-1"));

            // DeltaLakeReader.atVersion enforces version >= 0; the IllegalArgumentException
            // propagates through convert() since we don't catch it.
            assertThatThrownBy(() -> converter.convert(relation))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version must be >= 0");
        }
    }
}
