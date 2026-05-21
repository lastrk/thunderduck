package com.thunderduck.diag;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link TableScanSnapshot} construction and serialization:
 *
 * <ul>
 *   <li>PARQUET / DELTA / TABLE serialize with the correct {@code Origin} enum.</li>
 *   <li>{@code Origin.fromSpi} maps SPI values 1:1 to data-model values.</li>
 *   <li>Null SPI value maps to UNKNOWN.</li>
 * </ul>
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("TableScanSnapshot Tests")
public class TableScanSnapshotTest extends TestBase {

    @Test
    @DisplayName("TC-DIAG-TS-001: PARQUET snapshot serializes with origin=PLAN_PROVIDED")
    void parquetSnapshotSerializes() throws Exception {
        TableScanSnapshot scan = new TableScanSnapshot(
            "/tmp/users.parquet", "PARQUET",
            Collections.emptyMap(),
            "StructType(StructField(id, IntegerType, true))",
            TableScanSnapshot.Origin.PLAN_PROVIDED
        );
        String json = new ObjectMapper().writeValueAsString(scan);
        assertThat(json).contains("\"format\":\"PARQUET\"");
        assertThat(json).contains("\"origin\":\"PLAN_PROVIDED\"");
        assertThat(json).contains("/tmp/users.parquet");
    }

    @Test
    @DisplayName("TC-DIAG-TS-002: DELTA snapshot with version option serializes correctly")
    void deltaSnapshotSerializes() throws Exception {
        TableScanSnapshot scan = new TableScanSnapshot(
            "/tmp/delta-table", "DELTA",
            Map.of("version", "42"),
            "StructType(...)",
            TableScanSnapshot.Origin.DELTA_METADATA
        );
        String json = new ObjectMapper().writeValueAsString(scan);
        assertThat(json).contains("\"format\":\"DELTA\"");
        assertThat(json).contains("\"origin\":\"DELTA_METADATA\"");
        assertThat(json).contains("\"version\":\"42\"");
    }

    @Test
    @DisplayName("TC-DIAG-TS-003: TABLE snapshot with DESCRIBE-inferred origin")
    void tableSnapshotSerializes() throws Exception {
        TableScanSnapshot scan = new TableScanSnapshot(
            "users", "TABLE",
            Collections.emptyMap(),
            "StructType(StructField(id, IntegerType, true))",
            TableScanSnapshot.Origin.DESCRIBE_INFERRED
        );
        String json = new ObjectMapper().writeValueAsString(scan);
        assertThat(json).contains("\"source\":\"users\"");
        assertThat(json).contains("\"format\":\"TABLE\"");
        assertThat(json).contains("\"origin\":\"DESCRIBE_INFERRED\"");
    }

    @Test
    @DisplayName("TC-DIAG-TS-004: null schema is allowed")
    void nullSchemaAllowed() throws Exception {
        TableScanSnapshot scan = new TableScanSnapshot(
            "/tmp/x.parquet", "PARQUET",
            Collections.emptyMap(),
            null,
            TableScanSnapshot.Origin.UNKNOWN
        );
        String json = new ObjectMapper().writeValueAsString(scan);
        // null fields serialize as JSON null with our INCLUDE.ALWAYS settings
        assertThat(json).contains("\"schemaPretty\"");
    }

    @Test
    @DisplayName("TC-DIAG-TS-005: Origin.fromSpi maps each SPI value 1:1")
    void originFromSpiMaps() {
        assertThat(TableScanSnapshot.Origin.fromSpi(TableScanOrigin.PLAN_PROVIDED))
            .isEqualTo(TableScanSnapshot.Origin.PLAN_PROVIDED);
        assertThat(TableScanSnapshot.Origin.fromSpi(TableScanOrigin.DESCRIBE_INFERRED))
            .isEqualTo(TableScanSnapshot.Origin.DESCRIBE_INFERRED);
        assertThat(TableScanSnapshot.Origin.fromSpi(TableScanOrigin.DELTA_METADATA))
            .isEqualTo(TableScanSnapshot.Origin.DELTA_METADATA);
        assertThat(TableScanSnapshot.Origin.fromSpi(TableScanOrigin.UNKNOWN))
            .isEqualTo(TableScanSnapshot.Origin.UNKNOWN);
    }

    @Test
    @DisplayName("TC-DIAG-TS-006: Origin.fromSpi(null) maps to UNKNOWN")
    void originFromSpiNullIsUnknown() {
        assertThat(TableScanSnapshot.Origin.fromSpi(null))
            .isEqualTo(TableScanSnapshot.Origin.UNKNOWN);
    }
}
