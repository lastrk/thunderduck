package com.thunderduck.connect.service;

import com.thunderduck.connect.session.SessionManager;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link SparkConnectServiceImpl#isMetadataStatement(String)}.
 *
 * <p>The helper is used to route DESCRIBE / DESC / SHOW / EXPLAIN statements
 * past {@link SparkConnectServiceImpl#transformSparkSQLWithPlan} (which is
 * undefined for non-SELECT shapes — the parser returns a null LogicalPlan
 * and {@code SQLGenerator.generate} then NPEs on its non-null precondition).
 *
 * <p>Bug-fix reference: docs/pending_design/2026-05-22-spark-sql-leak-and-describe-npe-bug-report.md (Bug #4).
 *
 * <p>Test ID prefix: TC-CONN-METADATA-STMT-*
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("SparkConnectServiceImpl.isMetadataStatement")
public class IsMetadataStatementTest extends TestBase {

    private SparkConnectServiceImpl service;

    @Override
    protected void doSetUp() {
        service = new SparkConnectServiceImpl(new SessionManager());
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-001 — DESCRIBE matches")
    void describeMatches() {
        assertThat(service.isMetadataStatement("DESCRIBE customers")).isTrue();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-002 — leading whitespace + lowercase matches")
    void leadingWhitespaceLowercaseMatches() {
        assertThat(service.isMetadataStatement("  describe customers  ")).isTrue();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-003 — DESC matches")
    void descMatches() {
        assertThat(service.isMetadataStatement("DESC t")).isTrue();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-004 — SHOW TABLES matches")
    void showMatches() {
        assertThat(service.isMetadataStatement("SHOW TABLES")).isTrue();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-005 — EXPLAIN matches")
    void explainMatches() {
        assertThat(service.isMetadataStatement("EXPLAIN SELECT 1")).isTrue();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-006 — SELECT does NOT match")
    void selectDoesNotMatch() {
        assertThat(service.isMetadataStatement("SELECT 1")).isFalse();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-007 — CREATE does NOT match")
    void createDoesNotMatch() {
        assertThat(service.isMetadataStatement("CREATE TABLE x(a INT)")).isFalse();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-008 — DESCRIBED does NOT match (word boundary)")
    void wordBoundaryRejectsPrefix() {
        assertThat(service.isMetadataStatement("DESCRIBED")).isFalse();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-009 — empty string does NOT match")
    void emptyDoesNotMatch() {
        assertThat(service.isMetadataStatement("")).isFalse();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-010 — null does NOT match")
    void nullDoesNotMatch() {
        assertThat(service.isMetadataStatement(null)).isFalse();
    }

    @Test
    @DisplayName("TC-CONN-METADATA-STMT-011 — DESC at end-of-string matches")
    void descKeywordOnlyMatches() {
        assertThat(service.isMetadataStatement("DESC")).isTrue();
    }
}
