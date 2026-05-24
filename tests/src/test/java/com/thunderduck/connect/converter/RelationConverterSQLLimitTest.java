package com.thunderduck.connect.converter;

import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.schema.SchemaInferrer;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.apache.spark.connect.proto.Limit;
import org.apache.spark.connect.proto.Offset;
import org.apache.spark.connect.proto.Relation;
import org.apache.spark.connect.proto.SQL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link RelationConverter#convertSQL} when the SQL relation is
 * wrapped by DataFrame ops (e.g. {@code spark.sql(...).limit(N)}).
 *
 * <p>Bug-fix reference:
 * {@code docs/pending_design/2026-05-22-spark-sql-leak-and-describe-npe-bug-report.md} (Bug #3).
 *
 * <p>Before the fix, the {@code plan.hasRoot()} non-SQL branch in
 * {@code SparkConnectServiceImpl} bypassed {@code SparkSQLParser}, so backticks
 * and other Spark-dialect tokens survived into DuckDB and produced
 * {@code Parser Error: syntax error at or near "`"}. The fix routes the raw
 * SparkSQL through {@code SparkSQLParser} inside {@code convertSQL} whenever
 * a JDBC connection is available on the converter.
 *
 * <p>Test ID prefix: TC-CONN-SQL-LIMIT-*
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter.convertSQL — SparkSQL transform under LIMIT wrapper")
public class RelationConverterSQLLimitTest extends TestBase {

    private Connection connection;
    private SchemaInferrer schemaInferrer;

    @Override
    protected void doSetUp() {
        try {
            connection = DriverManager.getConnection("jdbc:duckdb:");
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE customers (account__id INTEGER)");
                stmt.execute("INSERT INTO customers VALUES (1)");
            }
            schemaInferrer = new SchemaInferrer(connection);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @AfterEach
    void closeConnection() throws SQLException {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    private static Relation limitWrappedSql(String sparkSql, int limit) {
        Relation sqlRel = Relation.newBuilder()
            .setSql(SQL.newBuilder().setQuery(sparkSql))
            .build();
        return Relation.newBuilder()
            .setLimit(Limit.newBuilder().setInput(sqlRel).setLimit(limit).build())
            .build();
    }

    /**
     * Builds the {@code Root → Limit → Offset → SQL} plan shape that PySpark
     * emits for {@code spark.sql(...).collect()} / {@code .toPandas()}. This is
     * the exact shape that produced the NPE in
     * {@code 2026-05-24-v2-describe-customers-dataframe-path-npe.md}.
     */
    private static Relation limitOffsetWrappedSql(String sparkSql, int limit, int offset) {
        Relation sqlRel = Relation.newBuilder()
            .setSql(SQL.newBuilder().setQuery(sparkSql))
            .build();
        Relation offsetRel = Relation.newBuilder()
            .setOffset(Offset.newBuilder().setInput(sqlRel).setOffset(offset).build())
            .build();
        return Relation.newBuilder()
            .setLimit(Limit.newBuilder().setInput(offsetRel).setLimit(limit).build())
            .build();
    }

    @Test
    @DisplayName("TC-CONN-SQL-LIMIT-001 — backticked SparkSQL under LIMIT is normalized (no backticks leak)")
    void backtickedSqlUnderLimitIsNormalized() {
        RelationConverter converter = new RelationConverter(
            new ExpressionConverter(),
            schemaInferrer,
            Collections.emptyMap(),
            null);

        Relation rel = limitWrappedSql("SELECT account__id FROM `customers`", 100);
        LogicalPlan plan = converter.convert(rel);

        String generated = new SQLGenerator().generate(plan);

        assertThat(generated)
            .as("Generated DuckDB SQL must not contain SparkSQL backticks")
            .doesNotContain("`");
        assertThat(generated)
            .as("Generated DuckDB SQL must include the table reference")
            .containsIgnoringCase("customers");
        assertThat(generated)
            .as("Outer LIMIT wrapper must be preserved")
            .containsIgnoringCase("LIMIT 100");
    }

    @Test
    @DisplayName("TC-CONN-SQL-LIMIT-002 — no-connection path preserves SQLRelation fallback")
    void noConnectionFallsBackToSqlRelation() {
        // Without a SchemaInferrer/connection, convertSQL keeps the legacy
        // behavior of wrapping the query verbatim. This guards against
        // regressing unit-test code paths that never had a connection.
        RelationConverter converter = new RelationConverter(new ExpressionConverter());

        Relation rel = limitWrappedSql("SELECT account__id FROM `customers`", 100);
        LogicalPlan plan = converter.convert(rel);

        String generated = new SQLGenerator().generate(plan);

        // Backticks survive in this no-connection path — that's the documented
        // fallback contract, not a regression.
        assertThat(generated).contains("`customers`");
    }

    @Test
    @DisplayName("TC-CONN-SQL-LIMIT-003 — CTE under LIMIT renders the CTE body and main SELECT exactly once each")
    void cteUnderLimitDoesNotDuplicate() throws SQLException {
        // Bug A regression: see
        // docs/pending_design/2026-05-24-spark-sql-followup-duplicated-cte-and-describe-analyze.md
        //
        // After TC-CONN-SQL-LIMIT-001's fix routed the raw SparkSQL through
        // SparkSQLParser, queries containing a WITH clause were still rejected
        // by DuckDB because the generator emitted the CTE body and main SELECT
        // twice (once raw, once inside the WITH framing) when WithCTE was
        // nested under a Limit subquery wrapper.
        RelationConverter converter = new RelationConverter(
            new ExpressionConverter(),
            schemaInferrer,
            Collections.emptyMap(),
            null);

        String cteQuery =
            "WITH frequencies AS (" +
            "  SELECT account__id FROM `customers` t " +
            "  WHERE account__id IS NOT NULL " +
            "  GROUP BY account__id HAVING COUNT(*) > 1) " +
            "SELECT main.* FROM `customers` main " +
            "JOIN frequencies ON main.account__id = frequencies.account__id";

        Relation rel = limitWrappedSql(cteQuery, 100);
        LogicalPlan plan = converter.convert(rel);
        String generated = new SQLGenerator().generate(plan);

        assertThat(generated)
            .as("WITH framing must appear exactly once")
            .containsOnlyOnce("WITH ");
        assertThat(generated)
            .as("HAVING-clause from the CTE body must appear exactly once")
            .containsOnlyOnce("HAVING");
        assertThat(generated)
            .as("Outer LIMIT wrapper must be preserved")
            .endsWith("LIMIT 100");

        // End-to-end: the SQL must parse and execute cleanly in DuckDB. Before
        // the fix DuckDB rejected this with "Parser Error: syntax error at or
        // near \"SELECT\"" because the unframed CTE body and main SELECT were
        // concatenated together with no separator.
        try (Statement stmt = connection.createStatement()) {
            assertThat(stmt.execute(generated))
                .as("DuckDB must be able to execute the generated SQL")
                .isTrue();
        }
    }

    @Test
    @DisplayName("TC-CONN-SQL-LIMIT-004 — DESCRIBE under Limit→Offset wrapper does not NPE and renders runnable SQL")
    void describeUnderLimitOffsetDoesNotNpe() throws SQLException {
        // Regression: see
        // docs/pending_design/2026-05-24-v2-describe-customers-dataframe-path-npe.md
        //
        // PySpark's spark.sql("DESCRIBE customers").collect() / .toPandas() send
        // a Root → Limit → Offset → SQL("DESCRIBE customers") plan to executePlan.
        // Before the fix, SparkSQLParser had no AST visitor for DESCRIBE and
        // returned null; convertSQL passed that null up to RelationConverter.convert
        // which NPE'd on result.setPlanId(...). DuckDB itself accepts
        // "SELECT * FROM (DESCRIBE customers) AS s LIMIT N" natively, so the fix
        // is to treat DESCRIBE/DESC/SHOW/EXPLAIN as a pass-through SQLRelation
        // inside convertSQL — symmetric with the existing isMetadataStatement
        // short-circuits at the executePlan SqlCommand and analyzePlan paths.
        RelationConverter converter = new RelationConverter(
            new ExpressionConverter(),
            schemaInferrer,
            Collections.emptyMap(),
            null);

        Relation rel = limitOffsetWrappedSql("DESCRIBE customers", 100, 0);
        LogicalPlan plan = converter.convert(rel);
        String generated = new SQLGenerator().generate(plan);

        assertThat(generated)
            .as("Generated SQL must inline DESCRIBE as a subquery, not lose it")
            .containsIgnoringCase("DESCRIBE customers");
        assertThat(generated)
            .as("Outer LIMIT wrapper must be preserved")
            .containsIgnoringCase("LIMIT 100");

        // End-to-end: DuckDB must accept the generated SQL.
        try (Statement stmt = connection.createStatement()) {
            assertThat(stmt.execute(generated))
                .as("DuckDB must be able to execute DESCRIBE-under-LIMIT/OFFSET")
                .isTrue();
        }
    }

    @Test
    @DisplayName("TC-CONN-SQL-LIMIT-005 — SHOW TABLES under Limit wrapper does not NPE")
    void showTablesUnderLimitDoesNotNpe() throws SQLException {
        // Same pattern as TC-CONN-SQL-LIMIT-004 for SHOW. isMetadataStatement
        // covers DESCRIBE/DESC/SHOW/EXPLAIN; the fix must cover all four so
        // any of them under a DataFrame wrapper survives.
        RelationConverter converter = new RelationConverter(
            new ExpressionConverter(),
            schemaInferrer,
            Collections.emptyMap(),
            null);

        Relation rel = limitWrappedSql("SHOW TABLES", 100);
        LogicalPlan plan = converter.convert(rel);
        String generated = new SQLGenerator().generate(plan);

        assertThat(generated)
            .as("Generated SQL must inline SHOW TABLES, not lose it")
            .containsIgnoringCase("SHOW TABLES");
        assertThat(generated)
            .as("Outer LIMIT wrapper must be preserved")
            .containsIgnoringCase("LIMIT 100");

        try (Statement stmt = connection.createStatement()) {
            assertThat(stmt.execute(generated))
                .as("DuckDB must be able to execute SHOW-TABLES-under-LIMIT")
                .isTrue();
        }
    }
}
