package com.thunderduck.logical;

import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DeltaCreateTableCommand Tests")
public class DeltaCreateTableCommandTest extends TestBase {

    @Nested
    @DisplayName("Construction")
    class Construction {

        @Test
        @DisplayName("TC-001: Valid construction without partitions yields correct accessors")
        void testConstructionNoPartitions() {
            logStep("Arrange");
            LogicalPlan inputPlan = new SingleRowRelation();
            String alias = "thdck_delta_abc12345";
            String path = "/path/to/new_delta";

            logStep("Act");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                inputPlan,
                alias,
                path,
                Collections.emptyList(),
                Collections.emptyMap()
            );

            logStep("Assert");
            assertThat(cmd.input()).isSameAs(inputPlan);
            assertThat(cmd.attachedAlias()).isEqualTo(alias);
            assertThat(cmd.targetPath()).isEqualTo(path);
            assertThat(cmd.partitionColumns()).isEmpty();
            assertThat(cmd.options()).isEmpty();
        }

        @Test
        @DisplayName("TC-002: Valid construction with partition columns yields correct list")
        void testConstructionWithPartitions() {
            logStep("Arrange");
            List<String> partitionCols = Arrays.asList("region", "year");

            logStep("Act");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path/to/new_delta",
                partitionCols,
                Collections.emptyMap()
            );

            logStep("Assert");
            assertThat(cmd.partitionColumns()).containsExactly("region", "year");
        }

        @Test
        @DisplayName("TC-003: Null input plan throws NullPointerException")
        void testNullInput() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaCreateTableCommand(
                null,
                "thdck_delta_abc12345",
                "/path",
                Collections.emptyList(),
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("input must not be null");
        }

        @Test
        @DisplayName("TC-004: Null attachedAlias throws NullPointerException")
        void testNullAttachedAlias() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaCreateTableCommand(
                new SingleRowRelation(),
                null,
                "/path",
                Collections.emptyList(),
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("attachedAlias must not be null");
        }

        @Test
        @DisplayName("TC-005: Null targetPath throws NullPointerException")
        void testNullTargetPath() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                null,
                Collections.emptyList(),
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("targetPath must not be null");
        }

        @Test
        @DisplayName("TC-006: Null partitionColumns throws NullPointerException")
        void testNullPartitionColumns() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path",
                null,
                Collections.emptyMap()
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("partitionColumns must not be null");
        }

        @Test
        @DisplayName("TC-007: Null options map throws NullPointerException")
        void testNullOptions() {
            logStep("Act & Assert");
            assertThatThrownBy(() -> new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path",
                Collections.emptyList(),
                null
            )).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("options must not be null");
        }
    }

    @Nested
    @DisplayName("SQL Generation")
    class SQLGeneration {

        @Test
        @DisplayName("TC-101: Unpartitioned CTAS — CREATE TABLE with alias ref, no PARTITIONED BY")
        void testUnpartitionedCtas() {
            logStep("Arrange");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path/to/new_delta",
                Collections.emptyList(),
                Collections.emptyMap()
            );
            SQLGenerator generator = new SQLGenerator();

            logStep("Act");
            String sql = cmd.toSQL(generator);

            logStep("Assert");
            assertThat(sql).startsWith("CREATE TABLE ");
            assertThat(sql).contains("\"thdck_delta_abc12345\".\"main\".\"thdck_delta_abc12345\"");
            assertThat(sql).doesNotContain("PARTITIONED BY");
            assertThat(sql).contains(" AS ");
        }

        @Test
        @DisplayName("TC-102: One partition column — PARTITIONED BY clause with quoted column")
        void testOnePartitionColumn() {
            logStep("Arrange");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path/to/new_delta",
                Collections.singletonList("region"),
                Collections.emptyMap()
            );
            SQLGenerator generator = new SQLGenerator();

            logStep("Act");
            String sql = cmd.toSQL(generator);

            logStep("Assert");
            assertThat(sql).contains("PARTITIONED BY (\"region\")");
            assertThat(sql).contains("CREATE TABLE ");
            assertThat(sql).contains(" AS ");
        }

        @Test
        @DisplayName("TC-103: Multiple partition columns — all quoted and comma-separated")
        void testMultiplePartitionColumns() {
            logStep("Arrange");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path/to/new_delta",
                Arrays.asList("region", "year", "month"),
                Collections.emptyMap()
            );
            SQLGenerator generator = new SQLGenerator();

            logStep("Act");
            String sql = cmd.toSQL(generator);

            logStep("Assert");
            assertThat(sql).contains("PARTITIONED BY (\"region\", \"year\", \"month\")");
        }
    }

    @Nested
    @DisplayName("Immutability")
    class Immutability {

        @Test
        @DisplayName("TC-201: Options map is unmodifiable")
        void testOptionsImmutable() {
            logStep("Arrange");
            Map<String, String> mutableOptions = new HashMap<>();
            mutableOptions.put("key", "value");

            logStep("Act");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path",
                Collections.emptyList(),
                mutableOptions
            );

            logStep("Assert — returned map is unmodifiable");
            assertThatThrownBy(() -> cmd.options().put("newKey", "newValue"))
                .isInstanceOf(UnsupportedOperationException.class);
        }

        @Test
        @DisplayName("TC-202: Partition columns list is unmodifiable")
        void testPartitionColumnsImmutable() {
            logStep("Arrange");
            List<String> mutableCols = new java.util.ArrayList<>(Arrays.asList("region", "year"));

            logStep("Act");
            DeltaCreateTableCommand cmd = new DeltaCreateTableCommand(
                new SingleRowRelation(),
                "thdck_delta_abc12345",
                "/path",
                mutableCols,
                Collections.emptyMap()
            );

            logStep("Assert — returned list is unmodifiable");
            assertThatThrownBy(() -> cmd.partitionColumns().add("extra"))
                .isInstanceOf(UnsupportedOperationException.class);
        }
    }
}
