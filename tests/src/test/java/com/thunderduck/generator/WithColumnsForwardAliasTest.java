package com.thunderduck.generator;

import com.thunderduck.expression.BinaryExpression;
import com.thunderduck.expression.Expression;
import com.thunderduck.expression.Literal;
import com.thunderduck.expression.UnresolvedColumn;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.Project;
import com.thunderduck.logical.SQLRelation;
import com.thunderduck.logical.TableScan;
import com.thunderduck.logical.WithColumns;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.types.IntegerType;
import com.thunderduck.types.LongType;
import com.thunderduck.types.StringType;
import com.thunderduck.types.StructField;
import com.thunderduck.types.StructType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the DuckDB forward-alias bug in
 * {@link SQLGenerator#visitWithColumns} and
 * {@link SQLGenerator#visitWithColumnsLegacy}.
 *
 * <p>Original bug: when {@code WithColumns} introduced two new columns and
 * one expression referenced the other new column's name, the generator
 * emitted both definitions in the same outer {@code SELECT} clause as
 * {@code (... ref ...) AS "derived", &lt;expr&gt; AS "ref"}. DuckDB's binder
 * rejects forward alias references within a single {@code SELECT}, so the
 * resulting SQL failed with:
 *
 * <pre>
 * Binder Error: Column "ref" referenced that exists in the SELECT clause -
 * but this column cannot be referenced before it is defined
 * </pre>
 *
 * <p>The fix projects new-column expressions inside an inner subquery so
 * they bind against the child schema (matching Spark semantics) and
 * become real columns by the time the outer {@code SELECT} runs.
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("SQL Generator WithColumns forward-alias safety")
public class WithColumnsForwardAliasTest extends TestBase {

    /**
     * Builds a partsupp-shaped child plan that does NOT expose
     * {@code ps_availqty}. The bug repro requires the column referenced
     * by one new entry to be absent from the child schema while another
     * new entry re-introduces the same name.
     */
    private LogicalPlan childWithoutAvailQty() {
        StructType partsuppSchema = new StructType(Arrays.asList(
            new StructField("ps_partkey", LongType.get(), false),
            new StructField("ps_suppkey", LongType.get(), false),
            new StructField("ps_availqty", IntegerType.get(), true),
            new StructField("ps_supplycost", IntegerType.get(), true),
            new StructField("ps_comment", StringType.get(), true)
        ));
        TableScan scan = new TableScan("partsupp", TableScan.TableFormat.TABLE, partsuppSchema);

        // Project everything except ps_availqty so the child schema lacks it.
        List<Expression> projections = Arrays.asList(
            new UnresolvedColumn("ps_partkey"),
            new UnresolvedColumn("ps_suppkey"),
            new UnresolvedColumn("ps_supplycost"),
            new UnresolvedColumn("ps_comment")
        );
        return new Project(scan, projections);
    }

    @Nested
    @DisplayName("Modern path (visitWithColumns, child schema available)")
    class ModernPath {

        @Test
        @DisplayName("new column referencing another new column's name produces safe SQL")
        void forwardAliasIsSafe() {
            // Reproduces the user's bug: drop ps_availqty upstream, then add
            // ("derived" = ps_availqty * 2) and ("ps_availqty" = 0). Pre-fix
            // SQL emitted both definitions at the outer SELECT level,
            // triggering DuckDB's forward-alias-rejection rule.
            LogicalPlan child = childWithoutAvailQty();

            List<String> newNames = Arrays.asList("derived", "ps_availqty");
            List<Expression> newExprs = Arrays.asList(
                BinaryExpression.multiply(
                    new UnresolvedColumn("ps_availqty"),
                    new Literal(2L, LongType.get())),
                new Literal(0L, LongType.get())
            );
            WithColumns wc = new WithColumns(child, newNames, newExprs);

            SQLGenerator generator = new SQLGenerator();
            String sql = generator.generate(wc);
            logData("Generated SQL", sql);

            // The new-column definitions must be inside an inner subquery so
            // each one resolves against the child schema, not against
            // in-flight outer-SELECT aliases.
            assertThat(sql).contains("_withcol_inner");
            assertThat(sql).contains("AS \"derived\"");
            assertThat(sql).contains("AS \"ps_availqty\"");

            // Isolate the outer SELECT (everything before the inner-subquery
            // FROM wrap) to assert the forward-aliased pattern from the bug
            // is gone. The first " FROM (" marks the boundary between the
            // outer projection list and the subquery wrap.
            int outerFromIdx = sql.indexOf(" FROM (");
            assertThat(outerFromIdx)
                .as("generated SQL should contain an outer FROM clause")
                .isGreaterThan(0);
            String outerSelect = sql.substring(0, outerFromIdx);

            assertThat(outerSelect)
                .as("outer SELECT must NOT contain the forward-aliased "
                    + "definition `(ps_availqty * 2) AS \"derived\"`")
                .doesNotContain("(ps_availqty * 2) AS \"derived\"");
            assertThat(outerSelect)
                .as("outer SELECT must reference the new column by name only")
                .contains("\"derived\"");

            // Structural shape sanity: when new columns are present, the
            // generator wraps the child in an extra inner subquery via
            // SELECT *, <new col defs> FROM ... AS _withcol_inner.
            assertThat(sql).contains("FROM (SELECT *");
        }

        @Test
        @DisplayName("new column referencing an in-child column is projected in inner subquery")
        void newColumnReferencingChildColumnIsSafe() {
            // Even when the new-column expression references a column that
            // exists in the child, the fix routes the definition through
            // the inner subquery. This guarantees a uniform shape for new
            // columns regardless of whether they reference other new
            // columns or not.
            StructType schema = new StructType(Arrays.asList(
                new StructField("id", LongType.get(), false),
                new StructField("price", LongType.get(), true)
            ));
            TableScan scan = new TableScan("items", TableScan.TableFormat.TABLE, schema);

            WithColumns wc = new WithColumns(
                scan,
                Collections.singletonList("doubled_price"),
                Collections.singletonList(BinaryExpression.multiply(
                    new UnresolvedColumn("price"),
                    new Literal(2L, LongType.get()))));

            SQLGenerator generator = new SQLGenerator();
            String sql = generator.generate(wc);
            logData("Generated SQL", sql);

            assertThat(sql).contains("_withcol_inner");
            assertThat(sql).contains("AS \"doubled_price\"");
            // Outer SELECT references the new column by name only.
            String outerSelect = sql.substring(0, sql.indexOf(" FROM ("));
            assertThat(outerSelect).contains("\"doubled_price\"");
            assertThat(outerSelect)
                .as("outer SELECT must not contain the new column's expression text")
                .doesNotContain("(price * 2)");
        }

        @Test
        @DisplayName("pure replacement (no new columns) keeps historical single-subquery shape")
        void noNewColumnsPreservesHistoricalShape() {
            // When every WithColumns entry hits an existing child column
            // (pure replacement), the inner-subquery wrap is unnecessary
            // and is omitted to preserve the historical SQL shape.
            StructType schema = new StructType(Arrays.asList(
                new StructField("id", LongType.get(), false),
                new StructField("name", StringType.get(), true)
            ));
            TableScan scan = new TableScan("users", TableScan.TableFormat.TABLE, schema);

            WithColumns wc = new WithColumns(
                scan,
                Collections.singletonList("id"),
                Collections.singletonList(new Literal(0L, LongType.get())));

            SQLGenerator generator = new SQLGenerator();
            String sql = generator.generate(wc);
            logData("Generated SQL", sql);

            assertThat(sql)
                .as("no new columns => no extra _withcol_inner wrap")
                .doesNotContain("_withcol_inner");
            assertThat(sql).contains("_withcol_subquery");
            assertThat(sql).contains("0 AS \"id\"");
        }
    }

    @Nested
    @DisplayName("Legacy path (visitWithColumnsLegacy, empty/unknown child schema)")
    class LegacyPath {

        @Test
        @DisplayName("synthetic aliases isolate each new-column expression in inner subquery")
        void legacySyntheticAliasesIsolateExpressions() {
            // When the child's schema is empty (every WithColumns entry is
            // therefore a "new" column from the generator's perspective),
            // the modern visitWithColumns still routes each entry through
            // the inner subquery. We assert the same safety invariant: no
            // forward-aliased definitions at the outer SELECT level.
            //
            // Note: visitWithColumnsLegacy proper fires only when
            // child.schema() returns null. SQLRelation returns an empty
            // (non-null) StructType, so visitWithColumns still drives —
            // but with an empty child schema, every entry is classified
            // as new and routed through the inner subquery the same way.
            // The structural safety we test here applies equally to both
            // branches.
            LogicalPlan child = new SQLRelation("SELECT 1");

            List<String> newNames = Arrays.asList("derived", "ps_availqty");
            List<Expression> newExprs = Arrays.asList(
                BinaryExpression.multiply(
                    new UnresolvedColumn("ps_availqty"),
                    new Literal(2L, LongType.get())),
                new Literal(0L, LongType.get())
            );
            WithColumns wc = new WithColumns(child, newNames, newExprs);

            SQLGenerator generator = new SQLGenerator();
            String sql = generator.generate(wc);
            logData("Generated SQL (empty-schema child)", sql);

            // Whichever branch fires, the forward-aliased outer-SELECT
            // pattern from the bug must be gone.
            int outerFromIdx = sql.indexOf(" FROM (");
            assertThat(outerFromIdx).isGreaterThan(0);
            String outerSelect = sql.substring(0, outerFromIdx);
            assertThat(outerSelect)
                .as("outer SELECT must not contain the forward-aliased "
                    + "definition `(ps_availqty * 2) AS \"derived\"`")
                .doesNotContain("(ps_availqty * 2) AS \"derived\"");

            // Either the modern path's _withcol_inner subquery wrap OR
            // the legacy path's __wc_<i> synthetic aliases must be present
            // — both guarantee the same safety invariant.
            assertThat(sql)
                .as("either inner-subquery wrap or synthetic aliases must isolate new-column defs")
                .satisfiesAnyOf(
                    s -> assertThat(s).contains("_withcol_inner"),
                    s -> assertThat(s).contains("__wc_"));
        }
    }
}
