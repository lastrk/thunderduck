package com.thunderduck.logical;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.expression.StarExpression;

import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

import java.util.Collections;
import java.util.List;

/**
 * Tests that Project preserves user-provided DataFrame aliases.
 *
 * <p>When a Project wraps an AliasedRelation (e.g., {@code df.alias("n1").select("*")}),
 * the generated SQL should use the user's alias, not a generic "subquery" name.
 * This is critical for self-join queries like TPC-H Q7/Q8 that join the nation
 * table against itself with aliases "n1" and "n2".
 *
 * @see Project
 * @see AliasedRelation
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("Project Alias Preservation Tests")
public class ProjectAliasTest extends TestBase {

    private SQLGenerator generator;

    @Override
    protected void doSetUp() {
        generator = new SQLGenerator();
    }

    @Test
    @DisplayName("Project over AliasedRelation preserves user alias")
    void testProjectPreservesAlias() {
        // Simulate: df.alias("n1").select("*")
        var table = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var aliased = new AliasedRelation(table, "n1", null);
        var project = new Project(aliased,
            List.of(new StarExpression()),
            Collections.singletonList(null));

        String sql = project.toSQL(generator);
        assertThat(sql).contains("AS \"n1\"");
        assertThat(sql).doesNotContain("AS subquery");
    }

    @Test
    @DisplayName("Project over non-aliased child uses generic subquery name")
    void testProjectUsesSubqueryForPlainChild() {
        // Simulate: df.select("*") — no alias
        var table = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var project = new Project(table,
            List.of(new StarExpression()),
            Collections.singletonList(null));

        String sql = project.toSQL(generator);
        assertThat(sql).contains("AS subquery");
    }

    @Test
    @DisplayName("Project over AliasedRelation with special characters quotes alias")
    void testProjectQuotesSpecialAlias() {
        var table = new TableScan("nation", TableScan.TableFormat.TABLE, null);
        var aliased = new AliasedRelation(table, "my table", null);
        var project = new Project(aliased,
            List.of(new StarExpression()),
            Collections.singletonList(null));

        String sql = project.toSQL(generator);
        assertThat(sql).contains("AS \"my table\"");
    }
}
