package com.thunderduck.generator;

import com.thunderduck.logical.Limit;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.TableScan;
import com.thunderduck.logical.WithCTE;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.types.IntegerType;
import com.thunderduck.types.StructField;
import com.thunderduck.types.StructType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link SQLGenerator#generate(LogicalPlan)} when a
 * {@link WithCTE} node is wrapped by another logical operator such as
 * {@link Limit} / {@link com.thunderduck.logical.Filter}.
 *
 * <p>Bug-fix reference:
 * {@code docs/pending_design/2026-05-24-spark-sql-followup-duplicated-cte-and-describe-analyze.md}
 * (Bug A — Duplicate / un-framed CTE in {@code Generated SQL from plan}).
 *
 * <p>Before the fix, {@code SQLGenerator.visitWithCTE} dispatched to
 * {@code WithCTE.toSQL(this)}, which in turn called {@code generator.generate(...)}
 * on each CTE definition and on the body. {@code generator.generate} mutates the
 * shared {@code sql} buffer as a side-effect while ALSO returning the new content
 * as a string. When the WithCTE was rendered at the top level the buffer was
 * cleared between recursive calls (because {@code isRecursive} evaluated to
 * {@code false}), so the bug was invisible. But when WithCTE was nested inside
 * another operator (e.g. {@code Limit.visit} had already appended
 * "SELECT * FROM (" to the buffer), the recursive {@code generate} calls were
 * detected as recursive, the buffer was NOT cleared between them, and the
 * returned framed string was then appended a second time by
 * {@code visitWithCTE}. The result was the CTE body and the CTE main SELECT
 * both rendered twice: once "raw" (no WITH framing) and once inside the proper
 * {@code WITH name AS (...) body} framing, with no separator — producing
 * invalid DuckDB SQL.
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("SQL Generator — WithCTE rendering when wrapped by another operator")
public class SQLGeneratorWithCTETest extends TestBase {

    private static final StructType SCHEMA = new StructType(List.of(
        new StructField("account__id", IntegerType.get(), true)
    ));

    private SQLGenerator generator;

    @Override
    protected void doSetUp() {
        generator = new SQLGenerator();
    }

    @Test
    @DisplayName("Top-level WithCTE renders WITH framing exactly once")
    void topLevelWithCTE() {
        // Baseline: this case is known to work — establish the expected shape.
        WithCTE plan = simpleWithCTE();

        String sql = generator.generate(plan);

        assertThat(sql).containsOnlyOnce("WITH ");
        assertThat(sql).containsOnlyOnce("freq AS (");
        assertThat(sql).containsOnlyOnce("\"inner_t\"");
        assertThat(sql).containsOnlyOnce("\"main_t\"");
    }

    @Test
    @DisplayName("Limit-wrapped WithCTE must not duplicate the CTE body or main SELECT")
    void limitWrappedWithCTE() {
        // Repro: this is the exact structure produced by spark.sql("WITH ...").limit(N)
        // on the plan-deserialization branch, after the prior fix routes the SparkSQL
        // through the parser. Before this bug is fixed, the generated SQL contains
        // the CTE body twice and the main SELECT twice, concatenated with no
        // separator inside the LIMIT wrapper, which DuckDB rejects.
        Limit plan = new Limit(simpleWithCTE(), 100);

        String sql = generator.generate(plan);

        // Each table reference must appear exactly once. Any duplication is the
        // bug — the buffer was mutated twice with the same content.
        assertThat(sql)
            .as("\"inner_t\" should be referenced exactly once (CTE body)")
            .containsOnlyOnce("\"inner_t\"");
        assertThat(sql)
            .as("\"main_t\" should be referenced exactly once (CTE main SELECT)")
            .containsOnlyOnce("\"main_t\"");
        assertThat(sql)
            .as("CTE framing should appear exactly once")
            .containsOnlyOnce("WITH ");
        assertThat(sql)
            .as("Limit wrapper must enclose the WHOLE CTE, not concatenate raw fragments")
            .matches("(?s)SELECT \\* FROM \\(WITH .* LIMIT 100");
    }

    /**
     * Builds a minimal {@code WITH freq AS (SELECT * FROM inner_t) SELECT * FROM main_t}
     * plan tree. Concrete table names matter only as markers we can count.
     */
    private static WithCTE simpleWithCTE() {
        TableScan inner = new TableScan("inner_t", TableScan.TableFormat.TABLE, SCHEMA);
        TableScan main = new TableScan("main_t", TableScan.TableFormat.TABLE, SCHEMA);
        WithCTE.CTEDefinition def = new WithCTE.CTEDefinition(
            "freq", inner, Collections.emptyList());
        return new WithCTE(List.of(def), main);
    }
}
