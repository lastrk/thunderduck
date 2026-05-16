package com.thunderduck.logical;

import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DeltaAppendCommand Tests")
public class DeltaAppendCommandTest extends TestBase {

    @Nested
    @DisplayName("Construction")
    class Construction {
        @Test
        @DisplayName("TC-001: Create command with valid arguments")
        void testConstruction() {
            logStep("Arrange");
            LogicalPlan inputPlan = new SingleRowRelation();
            String tableRef = "thdck_delta_abc123.main.thdck_delta_abc123";
            String targetPath = "/path/to/delta";

            logStep("Act");
            DeltaAppendCommand cmd = new DeltaAppendCommand(
                inputPlan,
                tableRef,
                targetPath,
                Collections.emptyMap()
            );

            logStep("Assert");
            assertThat(cmd.input()).isSameAs(inputPlan);
            assertThat(cmd.tableRef()).isEqualTo(tableRef);
            assertThat(cmd.targetPath()).isEqualTo(targetPath);
            assertThat(cmd.options()).isEmpty();
        }

        @Test
        @DisplayName("TC-002: Null input plan throws NullPointerException")
        void testNullInput() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaAppendCommand(
                null,
                "alias.main.alias",
                "/path",
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("input must not be null");
        }

        @Test
        @DisplayName("TC-003: Null tableRef throws NullPointerException")
        void testNullTableRef() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaAppendCommand(
                new SingleRowRelation(),
                null,
                "/path",
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("tableRef must not be null");
        }

        @Test
        @DisplayName("TC-004: Null targetPath throws NullPointerException")
        void testNullTargetPath() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaAppendCommand(
                new SingleRowRelation(),
                "alias.main.alias",
                null,
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("targetPath must not be null");
        }

        @Test
        @DisplayName("TC-005: Null options map throws NullPointerException")
        void testNullOptions() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaAppendCommand(
                new SingleRowRelation(),
                "alias.main.alias",
                "/path",
                null
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("options must not be null");
        }
    }

    @Nested
    @DisplayName("SQL Generation")
    class SQLGeneration {
        @Test
        @DisplayName("TC-101: Generate INSERT INTO statement")
        void testSQLGeneration() {
            logStep("Arrange");
            LogicalPlan inputPlan = new SingleRowRelation();
            DeltaAppendCommand cmd = new DeltaAppendCommand(
                inputPlan,
                "thdck_delta_abc123.main.thdck_delta_abc123",
                "/path/to/delta",
                Collections.emptyMap()
            );
            SQLGenerator generator = new SQLGenerator();

            logStep("Act");
            String sql = cmd.toSQL(generator);

            logStep("Assert - should contain INSERT INTO and table reference");
            assertThat(sql).startsWith("INSERT INTO thdck_delta_abc123.main.thdck_delta_abc123");
        }
    }

    @Nested
    @DisplayName("Immutability")
    class Immutability {
        @Test
        @DisplayName("TC-201: Options map is defensive-copied")
        void testOptionsImmutable() {
            logStep("Arrange");
            java.util.Map<String, String> mutableOptions = new java.util.HashMap<>();
            mutableOptions.put("key", "value");

            logStep("Act");
            DeltaAppendCommand cmd = new DeltaAppendCommand(
                new SingleRowRelation(),
                "alias.main.alias",
                "/path",
                mutableOptions
            );

            logStep("Assert - cannot modify returned map");
            assertThatThrownBy(() -> cmd.options().put("newKey", "newValue"))
                .isInstanceOf(UnsupportedOperationException.class);
        }
    }
}
