package com.thunderduck.connect.converter;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.apache.spark.connect.proto.Read;
import org.apache.spark.connect.proto.Relation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for case-insensitive parquet format matching in
 * {@link RelationConverter#convertRead}.
 *
 * <p>Spark's {@code DataFrameReader.format(...)} accepts any casing
 * ({@code "parquet"}, {@code "Parquet"}, {@code "PARQUET"}) and the Spark
 * Connect proto preserves the user's literal casing on the wire. Without
 * a case-insensitive match, jobs that call {@code .format("PARQUET")}
 * fail with {@code "Unsupported data source format: PARQUET"} even though
 * parquet is supported.
 *
 * <p>Tests use the "no path" branch to assert that the case check passes
 * (we get past line 202 to the path validation at line 234) without
 * actually hitting parquet schema inference, which would require a real
 * file on disk.
 *
 * <p>Test ID prefix: TC-CONN-READ-FORMAT-*
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter Read Format Case Sensitivity")
public class RelationConverterReadFormatTest extends TestBase {

    private RelationConverter converter;

    @Override
    protected void doSetUp() {
        converter = new RelationConverter(new ExpressionConverter());
    }

    private Relation readWithFormat(String format) {
        Read.DataSource dataSource = Read.DataSource.newBuilder()
            .setFormat(format)
            .build();
        Read read = Read.newBuilder().setDataSource(dataSource).build();
        return Relation.newBuilder().setRead(read).build();
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-001: format=\"parquet\" passes the case check")
    void testLowercaseParquetMatches() {
        // Without a path, the converter throws "No path specified for parquet read"
        // — confirming we got past the format check on line 202.
        assertThatThrownBy(() -> converter.convert(readWithFormat("parquet")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("No path specified for parquet read");
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-002: format=\"PARQUET\" (upper) passes the case check")
    void testUppercaseParquetMatches() {
        assertThatThrownBy(() -> converter.convert(readWithFormat("PARQUET")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("No path specified for parquet read");
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-003: format=\"Parquet\" (title) passes the case check")
    void testTitlecaseParquetMatches() {
        assertThatThrownBy(() -> converter.convert(readWithFormat("Parquet")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("No path specified for parquet read");
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-004: format=\"PaRqUeT\" (mixed) passes the case check")
    void testMixedCaseParquetMatches() {
        assertThatThrownBy(() -> converter.convert(readWithFormat("PaRqUeT")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("No path specified for parquet read");
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-005: unsupported format still throws with format name")
    void testUnsupportedFormatStillThrows() {
        // Regression guard: the case-insensitive fix must not accidentally
        // accept other formats. csv (not yet supported) should still error
        // out with the existing message.
        assertThatThrownBy(() -> converter.convert(readWithFormat("csv")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("Unsupported data source format: csv");
    }

    @Test
    @DisplayName("TC-CONN-READ-FORMAT-006: empty format defaults to parquet handler")
    void testEmptyFormatDefaultsToParquet() {
        // Existing behavior preserved: empty/null format is treated as parquet
        // (Spark's DataFrameReader.load() with no .format() call).
        assertThatThrownBy(() -> converter.convert(readWithFormat("")))
            .isInstanceOf(PlanConversionException.class)
            .hasMessageContaining("No path specified for parquet read");
    }
}
