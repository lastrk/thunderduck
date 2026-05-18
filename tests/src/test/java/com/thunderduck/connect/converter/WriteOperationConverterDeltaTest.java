package com.thunderduck.connect.converter;

import com.thunderduck.connect.session.DeltaAttachManager;
import com.thunderduck.logical.DeltaAppendCommand;
import com.thunderduck.logical.DeltaCreateTableCommand;
import com.thunderduck.logical.SaveCommand;
import com.thunderduck.runtime.DuckDBRuntime;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.apache.spark.connect.proto.Range;
import org.apache.spark.connect.proto.Relation;
import org.apache.spark.connect.proto.WriteOperation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("WriteOperationConverter Delta Tests")
public class WriteOperationConverterDeltaTest extends TestBase {

    private DuckDBRuntime runtime;
    private WriteOperationConverter converter;

    @BeforeEach
    @Override
    public void setUp(org.junit.jupiter.api.TestInfo testInfo) {
        super.setUp(testInfo);
        runtime = DuckDBRuntime.create(
            "jdbc:duckdb::memory:write_op_converter_test_" + System.nanoTime());
        DeltaAttachManager attachManager =
            new DeltaAttachManager(runtime.getConnection(), "test-session");
        RelationConverter relationConverter =
            new RelationConverter(new ExpressionConverter());
        converter = new WriteOperationConverter(relationConverter, attachManager);
    }

    @AfterEach
    @Override
    public void tearDown(org.junit.jupiter.api.TestInfo testInfo) {
        if (runtime != null) {
            runtime.close();
        }
        super.tearDown(testInfo);
    }

    /** Builds a WriteOperation for a delta path with the given mode and partition columns. */
    private static WriteOperation deltaWriteOp(
            String path,
            WriteOperation.SaveMode mode,
            String... partitionCols) {
        WriteOperation.Builder builder = WriteOperation.newBuilder()
            .setSource("delta")
            .setPath(path)
            .setMode(mode)
            .setInput(rangeRelation());
        for (String col : partitionCols) {
            builder.addPartitioningColumns(col);
        }
        return builder.build();
    }

    /** Builds a simple Range(0..10, step=1) as the input relation. */
    private static Relation rangeRelation() {
        return Relation.newBuilder()
            .setRange(Range.newBuilder().setEnd(10).setStep(1).build())
            .build();
    }

    @Nested
    @DisplayName("Non-Delta Formats")
    class NonDeltaFormats {

        @Test
        @DisplayName("TC-001: Non-delta format returns null (signals legacy path)")
        void testParquetReturnsNull() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = WriteOperation.newBuilder()
                .setSource("parquet")
                .setPath("/path/to/file")
                .setMode(WriteOperation.SaveMode.SAVE_MODE_APPEND)
                .setInput(rangeRelation())
                .build();

            logStep("Act");
            SaveCommand result = converter.convert(writeOp);

            logStep("Assert");
            assertThat(result).isNull();
        }
    }

    @Nested
    @DisplayName("CTAS routing (ERROR_IF_EXISTS / UNSPECIFIED)")
    class CtasRouting {

        @Test
        @DisplayName("TC-NEW-01: ERROR_IF_EXISTS returns DeltaCreateTableCommand")
        void testErrorIfExistsReturnsCtas() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/new_tbl_error",
                WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS);

            logStep("Act");
            SaveCommand cmd = converter.convert(writeOp);

            logStep("Assert");
            assertThat(cmd).isInstanceOf(DeltaCreateTableCommand.class);
        }

        @Test
        @DisplayName("TC-NEW-02: UNSPECIFIED returns DeltaCreateTableCommand")
        void testUnspecifiedReturnsCtas() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/new_tbl_unspecified",
                WriteOperation.SaveMode.SAVE_MODE_UNSPECIFIED);

            logStep("Act");
            SaveCommand cmd = converter.convert(writeOp);

            logStep("Assert");
            assertThat(cmd).isInstanceOf(DeltaCreateTableCommand.class);
        }

        @Test
        @DisplayName("TC-NEW-03: ERROR_IF_EXISTS with partition columns yields correct columns on cmd")
        void testErrorIfExistsWithPartitions() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/new_partitioned",
                WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS,
                "region", "year");

            logStep("Act");
            SaveCommand cmd = converter.convert(writeOp);

            logStep("Assert");
            assertThat(cmd).isInstanceOf(DeltaCreateTableCommand.class);
            DeltaCreateTableCommand ctasCmd = (DeltaCreateTableCommand) cmd;
            assertThat(ctasCmd.partitionColumns()).containsExactly("region", "year");
        }

        @Test
        @DisplayName("TC-NEW-04: ERROR_IF_EXISTS without partitions yields empty partition list")
        void testErrorIfExistsNoPartitions() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/new_tbl_no_parts",
                WriteOperation.SaveMode.SAVE_MODE_ERROR_IF_EXISTS);

            logStep("Act");
            SaveCommand cmd = converter.convert(writeOp);

            logStep("Assert");
            DeltaCreateTableCommand ctasCmd = (DeltaCreateTableCommand) cmd;
            assertThat(ctasCmd.partitionColumns()).isEmpty();
        }
    }

    @Nested
    @DisplayName("Unsupported mode rejection")
    class UnsupportedModes {

        @Test
        @DisplayName("TC-NEW-05: OVERWRITE still throws UnsupportedWriteException")
        void testOverwriteThrows() {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/existing",
                WriteOperation.SaveMode.SAVE_MODE_OVERWRITE);

            logStep("Act & Assert");
            assertThatThrownBy(() -> converter.convert(writeOp))
                .isInstanceOf(UnsupportedWriteException.class)
                .hasMessageContaining("not supported");
        }

        @Test
        @DisplayName("TC-NEW-06: IGNORE still throws UnsupportedWriteException")
        void testIgnoreThrows() {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/existing",
                WriteOperation.SaveMode.SAVE_MODE_IGNORE);

            logStep("Act & Assert");
            assertThatThrownBy(() -> converter.convert(writeOp))
                .isInstanceOf(UnsupportedWriteException.class)
                .hasMessageContaining("IGNORE");
        }

        @Test
        @DisplayName("TC-NEW-07: APPEND with partition columns throws UnsupportedWriteException")
        void testAppendWithPartitionColumnsThrows() {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/existing",
                WriteOperation.SaveMode.SAVE_MODE_APPEND,
                "region");

            logStep("Act & Assert");
            assertThatThrownBy(() -> converter.convert(writeOp))
                .isInstanceOf(UnsupportedWriteException.class)
                .hasMessageContaining("Partition columns cannot be specified on append");
        }
    }

    @Nested
    @DisplayName("APPEND routing")
    class AppendRouting {

        @Test
        @DisplayName("TC-APP-01: APPEND without partitions returns DeltaAppendCommand")
        void testAppendReturnsDeltaAppendCommand() throws Exception {
            logStep("Arrange");
            WriteOperation writeOp = deltaWriteOp(
                "/fixtures/existing_append",
                WriteOperation.SaveMode.SAVE_MODE_APPEND);

            logStep("Act");
            SaveCommand cmd = converter.convert(writeOp);

            logStep("Assert");
            assertThat(cmd).isInstanceOf(DeltaAppendCommand.class);
        }
    }

    @Nested
    @DisplayName("UnsupportedWriteException")
    class ExceptionHandling {

        @Test
        @DisplayName("TC-201: UnsupportedWriteException with message")
        void testExceptionMessage() {
            logStep("Arrange");
            String message = "Test unsupported operation";

            logStep("Act");
            UnsupportedWriteException ex = new UnsupportedWriteException(message);

            logStep("Assert");
            assertThat(ex.getMessage()).isEqualTo(message);
        }

        @Test
        @DisplayName("TC-202: UnsupportedWriteException with cause")
        void testExceptionWithCause() {
            logStep("Arrange");
            String message = "Test unsupported operation";
            Throwable cause = new RuntimeException("Root cause");

            logStep("Act");
            UnsupportedWriteException ex = new UnsupportedWriteException(message, cause);

            logStep("Assert");
            assertThat(ex.getMessage()).isEqualTo(message);
            assertThat(ex.getCause()).isSameAs(cause);
        }
    }
}
