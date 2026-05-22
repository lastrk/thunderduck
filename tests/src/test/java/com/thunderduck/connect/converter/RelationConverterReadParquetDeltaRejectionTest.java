package com.thunderduck.connect.converter;

import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.TableScan;
import com.thunderduck.schema.SchemaInferrer;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.apache.spark.connect.proto.Read;
import org.apache.spark.connect.proto.Relation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the Delta-vs-parquet rejection in
 * {@link RelationConverter#convertRead}.
 *
 * <p>When a Spark client issues {@code spark.read.parquet("...")} against a
 * directory that is actually a Delta table (contains {@code _delta_log/}),
 * thunderduck must refuse with a clear error rather than silently scanning
 * tombstoned files and returning stale rows. This matches Databricks, Trino,
 * and Snowflake behavior.
 *
 * <p>The probe uses DuckDB's {@code glob()} against the shared SchemaInferrer
 * connection, which works for both local filesystem paths (used here for
 * hermeticity) and S3 paths (used in production via httpfs).
 *
 * <p>Test ID prefix: TC-CONN-READ-DELTA-REJECT-*
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter parquet-format rejection of Delta tables")
public class RelationConverterReadParquetDeltaRejectionTest extends TestBase {

    private Connection connection;
    private SchemaInferrer schemaInferrer;
    private RelationConverter converter;

    @Override
    protected void doSetUp() {
        try {
            connection = DriverManager.getConnection("jdbc:duckdb:");
            // delta_scan() lives in the delta extension; load it so the probe
            // mirrors the production connection (which loads delta at startup).
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("INSTALL delta");
                stmt.execute("LOAD delta");
            }
            schemaInferrer = new SchemaInferrer(connection);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        converter = new RelationConverter(
            new ExpressionConverter(),
            schemaInferrer,
            Collections.emptyMap(),
            null);
    }

    private static Relation parquetRead(String path) {
        Read.DataSource dataSource = Read.DataSource.newBuilder()
            .setFormat("parquet")
            .addPaths(path)
            .build();
        return Relation.newBuilder()
            .setRead(Read.newBuilder().setDataSource(dataSource).build())
            .build();
    }

    /** Creates a minimal Delta table layout that DuckDB's delta extension
     *  accepts: a single 00000000000000000000.json commit with both a
     *  protocol action and a metaData action (with schemaString). */
    private static Path createDeltaTableLayout(Path root) throws IOException {
        Path deltaLog = root.resolve("_delta_log");
        Files.createDirectories(deltaLog);
        String schemaString = "{\\\"type\\\":\\\"struct\\\","
            + "\\\"fields\\\":[{\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\","
            + "\\\"nullable\\\":true,\\\"metadata\\\":{}}]}";
        Files.writeString(deltaLog.resolve("00000000000000000000.json"),
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
            + "{\"metaData\":{\"id\":\"test-table-1234\",\"format\":"
            + "{\"provider\":\"parquet\",\"options\":{}},"
            + "\"schemaString\":\"" + schemaString + "\","
            + "\"partitionColumns\":[],\"configuration\":{},"
            + "\"createdTime\":1700000000000}}\n");
        return root;
    }

    @Nested
    @DisplayName("Rejects parquet reads against Delta tables")
    class Rejects {

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-001: path with _delta_log/*.json is rejected")
        void rejectsPathWithDeltaLog(@TempDir Path tempDir) throws Exception {
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));

            assertThatThrownBy(() -> converter.convert(parquetRead(tablePath.toString())))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("is a Delta table")
                .hasMessageContaining("spark.read.format(\"delta\").load")
                .hasMessageContaining(tablePath.toString());
        }

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-002: trailing slash on path still rejects")
        void rejectsPathWithTrailingSlash(@TempDir Path tempDir) throws Exception {
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));
            String pathWithSlash = tablePath.toString() + "/";

            assertThatThrownBy(() -> converter.convert(parquetRead(pathWithSlash)))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("is a Delta table");
        }

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-003: empty format string also rejects (default=parquet)")
        void rejectsWhenFormatEmpty(@TempDir Path tempDir) throws Exception {
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));
            Read.DataSource dataSource = Read.DataSource.newBuilder()
                .setFormat("")
                .addPaths(tablePath.toString())
                .build();
            Relation rel = Relation.newBuilder()
                .setRead(Read.newBuilder().setDataSource(dataSource).build())
                .build();

            assertThatThrownBy(() -> converter.convert(rel))
                .isInstanceOf(PlanConversionException.class)
                .hasMessageContaining("is a Delta table");
        }
    }

    @Nested
    @DisplayName("Accepts genuine parquet reads")
    class Accepts {

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-010: plain parquet directory passes (no _delta_log)")
        void acceptsPlainParquetDirectory(@TempDir Path tempDir) throws Exception {
            Path parquetDir = tempDir.resolve("plain");
            Files.createDirectories(parquetDir);
            // Write a valid parquet file so schema inference doesn't fail downstream.
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("COPY (SELECT 1 AS id, 'a' AS name) TO '"
                    + parquetDir.resolve("part-0.parquet").toString().replace("'", "''")
                    + "' (FORMAT PARQUET)");
            }

            LogicalPlan plan = converter.convert(parquetRead(parquetDir.toString()));
            assertThat(plan).isInstanceOf(TableScan.class);
            TableScan scan = (TableScan) plan;
            assertThat(scan.format()).isEqualTo(TableScan.TableFormat.PARQUET);
        }

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-011: explicit glob skips the probe")
        void explicitGlobBypassesProbe(@TempDir Path tempDir) throws Exception {
            // Create a Delta table; but the user passes an explicit glob, which
            // signals "I know what I'm doing — read these files as parquet."
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("COPY (SELECT 1 AS id) TO '"
                    + tablePath.resolve("part-0.parquet").toString().replace("'", "''")
                    + "' (FORMAT PARQUET)");
            }
            String glob = tablePath.toString() + "/*.parquet";

            // Should succeed (not throw the delta-reject error). Path validation
            // by downstream parquet schema inference is fine either way.
            LogicalPlan plan = converter.convert(parquetRead(glob));
            assertThat(plan).isInstanceOf(TableScan.class);
            assertThat(((TableScan) plan).format()).isEqualTo(TableScan.TableFormat.PARQUET);
        }

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-012: direct .parquet file reference skips the probe")
        void directParquetFileBypassesProbe(@TempDir Path tempDir) throws Exception {
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));
            Path fileRef = tablePath.resolve("part-0.parquet");
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("COPY (SELECT 1 AS id) TO '"
                    + fileRef.toString().replace("'", "''")
                    + "' (FORMAT PARQUET)");
            }

            LogicalPlan plan = converter.convert(parquetRead(fileRef.toString()));
            assertThat(plan).isInstanceOf(TableScan.class);
            assertThat(((TableScan) plan).format()).isEqualTo(TableScan.TableFormat.PARQUET);
        }

        @Test
        @DisplayName("TC-CONN-READ-DELTA-REJECT-013: no SchemaInferrer skips the probe (cannot probe → don't block)")
        void noSchemaInferrerSkipsProbe(@TempDir Path tempDir) throws Exception {
            // A converter without a SchemaInferrer cannot probe; we degrade
            // gracefully rather than block legitimate parquet reads.
            Path tablePath = createDeltaTableLayout(tempDir.resolve("orders"));
            RelationConverter bareConverter = new RelationConverter(new ExpressionConverter());

            // No throw from the delta-reject branch. The downstream parquet
            // schema inference is a no-op (null inferrer), so we get a
            // TableScan with no schema, not a PlanConversionException.
            LogicalPlan plan = bareConverter.convert(parquetRead(tablePath.toString()));
            assertThat(plan).isInstanceOf(TableScan.class);
            assertThat(((TableScan) plan).format()).isEqualTo(TableScan.TableFormat.PARQUET);
        }
    }
}
