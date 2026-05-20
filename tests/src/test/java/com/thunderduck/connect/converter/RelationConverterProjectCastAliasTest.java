package com.thunderduck.connect.converter;

import com.thunderduck.expression.Expression;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.Project;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.apache.spark.connect.proto.DataType;
import org.apache.spark.connect.proto.Range;
import org.apache.spark.connect.proto.Relation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the {@link RelationConverter#convertProject} alias-preservation
 * rule for bare {@code Cast(UnresolvedColumn(c), T)} projections.
 *
 * <p>PySpark's Spark Connect client emits {@code df.select(col("c").cast(T))}
 * as a {@code Project} relation whose expression list contains a bare
 * {@code Cast} proto -- no surrounding {@code Alias}. Spark Catalyst itself
 * then auto-names the resulting column {@code CAST(c AS T)} via the cast's
 * pretty-name. When that projection is the input to a parquet write the
 * pretty-name becomes the on-disk column name, which makes the column
 * impossible to look up by its logical name on the read side. The TPC-H
 * pipeline at mri-sandbox-data-jobs reproduced this with the
 * {@code col("l_linenumber").cast("long")} schema-enforcement step (an
 * IntegerType -> LongType promotion driven by job_interface_scala's
 * {@code LogicalType.IntegerType.toSparkType = LongType}).
 *
 * <p>The converter now treats this shape as if it had been written
 * {@code df.select(col("c").cast(T).alias("c"))}: the source column name is
 * preserved as the projection alias. This deliberately diverges from Spark's
 * pretty-name behaviour (which is itself a footgun for this exact pattern)
 * and matches the natural user expectation of "cast this column in place".
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter: bare Cast(col(c), T) preserves source column name as alias")
public class RelationConverterProjectCastAliasTest extends TestBase {

    private RelationConverter converter;

    @Override
    protected void doSetUp() {
        converter = new RelationConverter(new ExpressionConverter());
    }

    /**
     * A tiny single-row {@code Range(0, 1)} so we can stand up a Project
     * without needing a real read or table scan. We only care about the
     * projection's structure -- this test never executes the resulting plan.
     */
    private static Relation noRowSource() {
        return Relation.newBuilder()
            .setRange(Range.newBuilder().setStart(0).setEnd(1).setStep(1))
            .build();
    }

    private static org.apache.spark.connect.proto.Expression unresolved(String name) {
        return org.apache.spark.connect.proto.Expression.newBuilder()
            .setUnresolvedAttribute(org.apache.spark.connect.proto.Expression
                .UnresolvedAttribute.newBuilder()
                .setUnparsedIdentifier(name))
            .build();
    }

    private static org.apache.spark.connect.proto.Expression castToLong(
            org.apache.spark.connect.proto.Expression inner) {
        return org.apache.spark.connect.proto.Expression.newBuilder()
            .setCast(org.apache.spark.connect.proto.Expression.Cast.newBuilder()
                .setExpr(inner)
                .setType(DataType.newBuilder()
                    .setLong(DataType.Long.newBuilder())))
            .build();
    }

    private static org.apache.spark.connect.proto.Expression aliased(
            org.apache.spark.connect.proto.Expression inner, String name) {
        return org.apache.spark.connect.proto.Expression.newBuilder()
            .setAlias(org.apache.spark.connect.proto.Expression.Alias.newBuilder()
                .setExpr(inner)
                .addName(name))
            .build();
    }

    private Project convertSingleColumnProject(
            org.apache.spark.connect.proto.Expression expr) {
        Relation rel = Relation.newBuilder()
            .setProject(org.apache.spark.connect.proto.Project.newBuilder()
                .setInput(noRowSource())
                .addExpressions(expr))
            .build();
        LogicalPlan plan = converter.convert(rel);
        assertThat(plan).isInstanceOf(Project.class);
        return (Project) plan;
    }

    @Test
    @DisplayName("Bare Cast(col(c), T) gets the source column name as alias")
    void bareCastOverColumnPreservesSourceName() {
        Project p = convertSingleColumnProject(castToLong(unresolved("l_linenumber")));

        assertThat(p.aliases()).containsExactly("l_linenumber");
        // The expression itself is preserved as a Cast -- only the alias is
        // synthesised. SQL-generation tests cover the resulting CAST(... AS
        // LONG) AS "l_linenumber" output.
        assertThat(p.projections())
            .singleElement()
            .isInstanceOf(com.thunderduck.expression.CastExpression.class);
    }

    @Test
    @DisplayName("Explicit Alias(Cast(...), name) still wins over the source name")
    void explicitAliasOverridesSourceName() {
        // df.select(col("c").cast(T).alias("custom_name"))
        org.apache.spark.connect.proto.Expression expr =
            aliased(castToLong(unresolved("l_linenumber")), "custom_name");

        Project p = convertSingleColumnProject(expr);

        assertThat(p.aliases()).containsExactly("custom_name");
    }

    @Test
    @DisplayName("Cast over a non-column expression keeps a null alias (Spark's pretty-name applies)")
    void castOverNonColumnHasNoAlias() {
        // df.select(col("a").cast(T).cast(U))  -- double cast, inner is not
        // an UnresolvedAttribute. We have no obvious source name to preserve,
        // so we fall through to the existing "complex expression without
        // alias" path and the auto-alias machinery names the column.
        org.apache.spark.connect.proto.Expression doubleCast =
            castToLong(castToLong(unresolved("a")));

        Project p = convertSingleColumnProject(doubleCast);

        assertThat(p.aliases()).containsExactly((String) null);
    }

    @Test
    @DisplayName("Mixed projection: bare cols, bare cast, explicit alias all get the right alias")
    void mixedProjectionPreservesEachAlias() {
        // Mirrors the actual failing TPC-H projection shape: 4 plain refs
        // and one cast in the middle, no explicit aliases on either kind.
        Relation rel = Relation.newBuilder()
            .setProject(org.apache.spark.connect.proto.Project.newBuilder()
                .setInput(noRowSource())
                .addExpressions(unresolved("l_orderkey"))
                .addExpressions(unresolved("l_partkey"))
                .addExpressions(unresolved("l_suppkey"))
                .addExpressions(castToLong(unresolved("l_linenumber")))
                .addExpressions(unresolved("l_quantity")))
            .build();

        Project p = (Project) converter.convert(rel);

        assertThat(p.aliases())
            .containsExactly("l_orderkey", "l_partkey", "l_suppkey",
                             "l_linenumber", "l_quantity");
    }
}
