package com.thunderduck.logical;

import com.thunderduck.expression.BinaryExpression;
import com.thunderduck.expression.BinaryExpression.Operator;
import com.thunderduck.expression.AliasExpression;
import com.thunderduck.expression.FunctionCall;
import com.thunderduck.expression.UnresolvedColumn;
import com.thunderduck.logical.Aggregate.AggregateExpression;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.generator.SQLGenerator;

import java.util.List;
import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

/**
 * Tests that chained joins flatten correctly so inner aliases remain in scope.
 *
 * <p>When Spark builds a chain like {@code supplier.join(n1).join(lineitem).join(n2)},
 * aliases "n1" and "n2" must be visible at the outermost level. Without flattening,
 * inner joins get wrapped in subqueries that hide their aliases.
 *
 * @see Join
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("Join Alias Flattening Tests")
public class JoinAliasFlatteningTest extends TestBase {

    private SQLGenerator generator;

    @Override
    protected void doSetUp() {
        generator = new SQLGenerator();
    }

    private BinaryExpression eq(String left, String right) {
        return new BinaryExpression(
            new UnresolvedColumn(left), Operator.EQUAL, new UnresolvedColumn(right));
    }

    @Test
    @DisplayName("Chained join preserves inner alias in flat SQL")
    void testChainedJoinPreservesAlias() {
        // supplier.join(n1, condition).join(lineitem, condition)
        var supplier = new TableScan("supplier", TableScan.TableFormat.TABLE, null);
        var nation = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var n1 = new AliasedRelation(nation, "n1", null);
        var lineitem = new TableScan("lineitem", TableScan.TableFormat.TABLE, null);

        var join1 = new Join(supplier, n1, Join.JoinType.INNER,
            eq("s_nationkey", "n1.n_nationkey"));
        var join2 = new Join(join1, lineitem, Join.JoinType.INNER,
            eq("s_suppkey", "l_suppkey"));

        String sql = generator.generate(join2);

        // n1 alias should be visible (not buried in a subquery)
        assertThat(sql).contains("\"n1\"");
        // The inner join (supplier JOIN n1) must NOT be wrapped in a subquery —
        // a closing paren followed by AS subquery_N would indicate wrapping.
        assertThat(sql).doesNotContain(") AS subquery");
    }

    @Test
    @DisplayName("Both n1 and n2 aliases visible in multi-join chain")
    void testBothAliasesVisibleInChain() {
        // Simulates TPC-H Q7 pattern:
        // supplier.join(n1).join(lineitem).join(orders).join(customer).join(n2)
        var supplier = new TableScan("supplier", TableScan.TableFormat.TABLE, null);
        var nation = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var n1 = new AliasedRelation(nation, "n1", null);
        var n2 = new AliasedRelation(nation, "n2", null);
        var lineitem = new TableScan("lineitem", TableScan.TableFormat.TABLE, null);
        var customer = new TableScan("customer", TableScan.TableFormat.TABLE, null);

        var j1 = new Join(supplier, n1, Join.JoinType.INNER,
            eq("s_nationkey", "n1.n_nationkey"));
        var j2 = new Join(j1, lineitem, Join.JoinType.INNER,
            eq("s_suppkey", "l_suppkey"));
        var j3 = new Join(j2, customer, Join.JoinType.INNER,
            eq("o_custkey", "c_custkey"));
        var j4 = new Join(j3, n2, Join.JoinType.INNER,
            eq("c_nationkey", "n2.n_nationkey"));

        String sql = generator.generate(j4);

        assertThat(sql).contains("\"n1\"");
        assertThat(sql).contains("\"n2\"");
    }

    @Test
    @DisplayName("Single join with alias still works")
    void testSingleJoinWithAlias() {
        var supplier = new TableScan("supplier", TableScan.TableFormat.TABLE, null);
        var nation = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var n1 = new AliasedRelation(nation, "n1", null);

        var join = new Join(supplier, n1, Join.JoinType.INNER,
            eq("s_nationkey", "n1.n_nationkey"));

        String sql = join.toSQL(generator);
        assertThat(sql).contains("\"n1\"");
    }

    @Test
    @DisplayName("Aggregate over WithColumns over Join inlines withColumn expressions (Q7 pattern)")
    void testAggregateOverWithColumnsInlinesExpressions() {
        // Simulates: join.withColumn("l_year", year(l_shipdate))
        //                .groupBy(col("n1.n_name").alias("supp_nation"), "l_year")
        //                .agg(sum("volume"))
        var supplier = new TableScan("supplier", TableScan.TableFormat.TABLE, null);
        var nation = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var n1 = new AliasedRelation(nation, "n1", null);

        var join = new Join(supplier, n1, Join.JoinType.INNER,
            eq("s_nationkey", "n1.n_nationkey"));

        var yearExpr = FunctionCall.of("year", new UnresolvedColumn("l_shipdate"),
            com.thunderduck.types.IntegerType.get());
        var withCols = new WithColumns(join, List.of("l_year"), List.of(yearExpr));

        var grouping = List.<com.thunderduck.expression.Expression>of(
            new AliasExpression(new UnresolvedColumn("n_name", "n1"), "supp_nation"),
            new UnresolvedColumn("l_year")
        );
        var agg = List.of(new AggregateExpression("sum",
            new UnresolvedColumn("l_extendedprice"), "revenue"));

        var aggregate = new Aggregate(withCols, grouping, agg);
        String sql = generator.generate(aggregate);

        // n1 alias must be visible — not buried in a subquery
        assertThat(sql).contains("\"n1\"");
        // No subquery wrapping for the withcol layer
        assertThat(sql).doesNotContain("_withcol_subquery");
        // l_year in GROUP BY must be inlined to year(...), not the synthetic column name
        assertThat(sql).contains("GROUP BY");
        assertThat(sql).satisfiesAnyOf(
            s -> assertThat(s).contains("year("),
            s -> assertThat(s).contains("year(\"l_shipdate\")")
        );
    }
}
