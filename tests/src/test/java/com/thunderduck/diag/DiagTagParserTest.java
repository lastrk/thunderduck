package com.thunderduck.diag;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link DiagTagParser}: the per-call activation override carried
 * on a Spark Connect {@code ExecutePlanRequest}'s {@code tags} field.
 *
 * <ul>
 *   <li>{@code thdck.diag=on}: forces diag on for this call.</li>
 *   <li>{@code thdck.diag=off}: opts out even when session conf is on.</li>
 *   <li>Multi-pair tags like {@code thdck.diag=on,sample=10}: both parsed.</li>
 *   <li>Tags without the {@code thdck.} prefix are ignored.</li>
 *   <li>Malformed entries (no '=', empty key, etc.) are dropped silently.</li>
 *   <li>Whitespace around keys / values is trimmed.</li>
 * </ul>
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagTagParser Tests")
public class DiagTagParserTest extends TestBase {

    @Test
    @DisplayName("TC-DIAG-TAG-001: thdck.diag=on parses to TRUE")
    void diagOnParsesTrue() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=on");
        assertThat(parsed).containsEntry("diag", "on");
        assertThat(DiagTagParser.diagOverride(parsed)).isEqualTo(Boolean.TRUE);
    }

    @Test
    @DisplayName("TC-DIAG-TAG-002: thdck.diag=off parses to FALSE")
    void diagOffParsesFalse() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=off");
        assertThat(DiagTagParser.diagOverride(parsed)).isEqualTo(Boolean.FALSE);
    }

    @Test
    @DisplayName("TC-DIAG-TAG-003: multi-key tag (diag + sample)")
    void multiKeyTag() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=on,thdck.sample=10");
        assertThat(parsed).containsEntry("diag", "on").containsEntry("sample", "10");
        assertThat(DiagTagParser.diagOverride(parsed)).isEqualTo(Boolean.TRUE);
        assertThat(DiagTagParser.sampleOverride(parsed)).isEqualTo(10);
    }

    @Test
    @DisplayName("TC-DIAG-TAG-004: comma-separated form without prefix on second key")
    void commaSeparatedWithoutPrefixIgnored() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=on,sample=10");
        assertThat(parsed).containsKey("diag").doesNotContainKey("sample");
    }

    @Test
    @DisplayName("TC-DIAG-TAG-005: malformed entries are skipped")
    void malformedSkipped() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=on,no-equals,thdck.=missing-key");
        assertThat(parsed).hasSize(1).containsKey("diag");
    }

    @Test
    @DisplayName("TC-DIAG-TAG-006: empty / null tag yields empty map")
    void emptyTagYieldsEmpty() {
        assertThat(DiagTagParser.parse(null)).isEmpty();
        assertThat(DiagTagParser.parse("")).isEmpty();
    }

    @Test
    @DisplayName("TC-DIAG-TAG-007: whitespace around keys/values is trimmed")
    void whitespaceTrimmed() {
        Map<String, String> parsed = DiagTagParser.parse(" thdck.diag = on ");
        assertThat(parsed).containsEntry("diag", "on");
    }

    @Test
    @DisplayName("TC-DIAG-TAG-008: case-insensitive diag values (TRUE, On, YES, 1)")
    void diagValueIsCaseInsensitive() {
        for (String truthy : new String[] {"TRUE", "On", "YES", "1"}) {
            Map<String, String> parsed = DiagTagParser.parse("thdck.diag=" + truthy);
            assertThat(DiagTagParser.diagOverride(parsed))
                .as("value '%s' should be TRUE", truthy)
                .isEqualTo(Boolean.TRUE);
        }
    }

    @Test
    @DisplayName("TC-DIAG-TAG-009: unknown diag value returns null (no override)")
    void unknownDiagValueIsNull() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=banana");
        assertThat(DiagTagParser.diagOverride(parsed)).isNull();
    }

    @Test
    @DisplayName("TC-DIAG-TAG-010: missing diag key yields null override")
    void missingDiagKeyYieldsNullOverride() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.sample=10");
        assertThat(DiagTagParser.diagOverride(parsed)).isNull();
        assertThat(DiagTagParser.sampleOverride(parsed)).isEqualTo(10);
    }

    @Test
    @DisplayName("TC-DIAG-TAG-011: invalid sample value returns -1")
    void invalidSampleReturnsMinusOne() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.sample=banana");
        assertThat(DiagTagParser.sampleOverride(parsed)).isEqualTo(-1);
    }

    @Test
    @DisplayName("TC-DIAG-TAG-012: non-thdck tags ignored entirely")
    void nonThdckTagsIgnored() {
        Map<String, String> parsed = DiagTagParser.parse("user.experiment=A,job.tag=X");
        assertThat(parsed).isEmpty();
    }

    @Test
    @DisplayName("TC-DIAG-TAG-013: last-write-wins for duplicate keys")
    void lastWriteWins() {
        Map<String, String> parsed = DiagTagParser.parse("thdck.diag=on,thdck.diag=off");
        assertThat(parsed).containsEntry("diag", "off");
        assertThat(DiagTagParser.diagOverride(parsed)).isEqualTo(Boolean.FALSE);
    }
}
