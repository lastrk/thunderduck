package com.thunderduck.connect.converter;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.apache.spark.connect.proto.DataType;
import org.apache.spark.connect.proto.Expression;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link RelationConverter#summarizeProjectExpression}, the
 * DEBUG-level diagnostic helper used to inspect Spark Connect Project protos
 * when investigating column-naming / alias-loss issues.
 *
 * <p>The contract under test is the human-readable single-line summary
 * format -- not the full proto contents. Each test pins one shape so
 * regressions in the diagnostic surface immediately.
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("RelationConverter Project-proto diagnostics")
public class RelationConverterProjectDiagnosticsTest extends TestBase {

    @Test
    @DisplayName("UnresolvedAttribute surfaces its identifier")
    void unresolvedAttribute() {
        Expression e = Expression.newBuilder()
            .setUnresolvedAttribute(Expression.UnresolvedAttribute.newBuilder()
                .setUnparsedIdentifier("l_linenumber"))
            .build();

        assertThat(RelationConverter.summarizeProjectExpression(e))
            .isEqualTo("UNRESOLVED_ATTRIBUTE name=l_linenumber");
    }

    @Test
    @DisplayName("Cast over an UnresolvedAttribute surfaces both inner kind and name")
    void castOverColumn() {
        Expression inner = Expression.newBuilder()
            .setUnresolvedAttribute(Expression.UnresolvedAttribute.newBuilder()
                .setUnparsedIdentifier("l_linenumber"))
            .build();
        Expression cast = Expression.newBuilder()
            .setCast(Expression.Cast.newBuilder()
                .setExpr(inner)
                .setType(DataType.newBuilder()
                    .setLong(DataType.Long.newBuilder())))
            .build();

        // Documents the "bare cast" case: this is what we see when PySpark
        // sends a projection without an explicit Alias wrapper -- the
        // surrounding Project sets alias = null and the SQLGenerator's
        // auto-aliasing kicks in, naming the column after the cast SQL.
        assertThat(RelationConverter.summarizeProjectExpression(cast))
            .isEqualTo("CAST cast.inner=UNRESOLVED_ATTRIBUTE cast.inner.name=l_linenumber");
    }

    @Test
    @DisplayName("Alias wrapping a Cast surfaces the alias name(s) and the wrapped kind")
    void aliasOverCast() {
        Expression inner = Expression.newBuilder()
            .setUnresolvedAttribute(Expression.UnresolvedAttribute.newBuilder()
                .setUnparsedIdentifier("l_linenumber"))
            .build();
        Expression cast = Expression.newBuilder()
            .setCast(Expression.Cast.newBuilder()
                .setExpr(inner)
                .setType(DataType.newBuilder()
                    .setLong(DataType.Long.newBuilder())))
            .build();
        Expression aliased = Expression.newBuilder()
            .setAlias(Expression.Alias.newBuilder()
                .setExpr(cast)
                .addName("l_linenumber"))
            .build();

        // Documents the "explicit alias" case: PySpark wraps the cast in an
        // Alias proto, so convertProject preserves the alias and the
        // resulting parquet column name round-trips correctly.
        assertThat(RelationConverter.summarizeProjectExpression(aliased))
            .isEqualTo("ALIAS alias.name=[l_linenumber] inner=CAST");
    }

    @Test
    @DisplayName("UnresolvedFunction surfaces its function name")
    void unresolvedFunction() {
        Expression e = Expression.newBuilder()
            .setUnresolvedFunction(Expression.UnresolvedFunction.newBuilder()
                .setFunctionName("sum"))
            .build();

        assertThat(RelationConverter.summarizeProjectExpression(e))
            .isEqualTo("UNRESOLVED_FUNCTION func=sum");
    }

    @Test
    @DisplayName("Literal surfaces its kind without the value (keeps the line compact)")
    void literal() {
        Expression e = Expression.newBuilder()
            .setLiteral(Expression.Literal.newBuilder().setInteger(42))
            .build();

        assertThat(RelationConverter.summarizeProjectExpression(e))
            .isEqualTo("LITERAL literal.kind=INTEGER");
    }
}
