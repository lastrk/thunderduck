package com.thunderduck.diag;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Round-trip tests for {@link DiagnosticRecord} serialization via Jackson.
 *
 * <p>The diag layer writes files using its own {@code DiagnosticFileWriter} —
 * these tests cover the pure record-to-JSON path directly so failures surface
 * before the writer ever runs, and so we can assert on the JSON shape.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticRecord serialization Tests")
public class DiagnosticRecordSerializationTest extends TestBase {

    private static ObjectMapper buildMapper() {
        return new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(SerializationFeature.INDENT_OUTPUT)
            .setSerializationInclusion(JsonInclude.Include.ALWAYS);
    }

    @Test
    @DisplayName("TC-DIAG-REC-001: minimal record serializes round-trip")
    void minimalRecordRoundTrip() throws Exception {
        logStep("Build a minimal DiagnosticRecord and round-trip through Jackson");
        DiagnosticRecord rec = new DiagnosticRecord(
            "session-1",
            "op-1",
            Instant.parse("2026-05-19T12:00:00Z"),
            "RELAXED",
            false,
            null,                                             // sparkSqlInput
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(),
            Timings.ZERO,
            0L,
            0,
            DiagErrors.EMPTY
        );
        ObjectMapper m = buildMapper();
        String json = m.writeValueAsString(rec);
        DiagnosticRecord back = m.readValue(json, DiagnosticRecord.class);
        assertThat(back.sessionId()).isEqualTo(rec.sessionId());
        assertThat(back.operationId()).isEqualTo(rec.operationId());
        assertThat(back.startedAt()).isEqualTo(rec.startedAt());
        assertThat(back.generatedSql().duckdbSql()).isEqualTo("SELECT 1");
        assertThat(back.generatedSql().joinPath()).isEqualTo(JoinPath.NONE);
    }

    @Test
    @DisplayName("TC-DIAG-REC-002: pretty-printer emits indented JSON")
    void prettyPrintedJsonContainsIndentation() throws Exception {
        DiagnosticRecord rec = new DiagnosticRecord(
            "s", "o", Instant.parse("2026-05-19T12:00:00Z"),
            "RELAXED", false, null,
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(), Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
        ObjectMapper m = buildMapper();
        String json = m.writerWithDefaultPrettyPrinter().writeValueAsString(rec);
        assertThat(json).contains("\n");
        assertThat(json).contains("  ");
    }

    @Test
    @DisplayName("TC-DIAG-REC-003: non-ASCII strings round-trip safely")
    void nonAsciiRoundTrips() throws Exception {
        String sparkSql = "SELECT 'café / 中文' AS s";
        DiagnosticRecord rec = new DiagnosticRecord(
            "s", "o", Instant.parse("2026-05-19T12:00:00Z"),
            "STRICT", true, sparkSql,
            new GeneratedSQL(sparkSql, JoinPath.NONE),
            List.of(), Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
        ObjectMapper m = buildMapper();
        String json = m.writeValueAsString(rec);
        DiagnosticRecord back = m.readValue(json, DiagnosticRecord.class);
        assertThat(back.sparkSqlInput()).isEqualTo(sparkSql);
    }

    @Test
    @DisplayName("TC-DIAG-REC-004: null sparkSqlInput serializes as JSON null, not omitted")
    void nullSparkSqlInputSerializesAsNull() throws Exception {
        DiagnosticRecord rec = new DiagnosticRecord(
            "s", "o", Instant.parse("2026-05-19T12:00:00Z"),
            "RELAXED", false, null,
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(), Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
        ObjectMapper m = buildMapper();
        String json = m.writeValueAsString(rec);
        assertThat(json).contains("\"sparkSqlInput\" : null");
    }

    @Test
    @DisplayName("TC-DIAG-REC-005: file written by DiagnosticFileWriter contains generatedSql")
    void fileWriterProducesValidJson() throws Exception {
        Path dir = Files.createTempDirectory("diag-test-");
        DiagnosticFileWriter writer = new DiagnosticFileWriter(dir, 100);
        DiagnosticRecord rec = new DiagnosticRecord(
            "session-x", "op-x", Instant.parse("2026-05-19T12:00:00Z"),
            "RELAXED", false, "SELECT 1",
            new GeneratedSQL("SELECT 1", JoinPath.NONE),
            List.of(new TableScanSnapshot(
                "/tmp/t.parquet", "PARQUET", Map.of(), "StructType([])",
                TableScanSnapshot.Origin.PLAN_PROVIDED)),
            Timings.ZERO, 0L, 0, DiagErrors.EMPTY
        );
        Path file = writer.write(rec);
        assertThat(file).isNotNull();
        assertThat(Files.exists(file)).isTrue();
        String content = Files.readString(file);
        assertThat(content).contains("\"duckdbSql\"");
        assertThat(content).contains("SELECT 1");
        assertThat(content).contains("\"tableScans\"");
        assertThat(content).contains("/tmp/t.parquet");
    }
}
