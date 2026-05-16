package com.thunderduck.logical;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("SaveMode Tests")
public class SaveModeTest extends TestBase {

    @Nested
    @DisplayName("Proto Conversion")
    class ProtoConversion {
        @Test
        @DisplayName("TC-001: Convert proto value 0 to UNSPECIFIED")
        void testConvertUnspecified() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(0);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.UNSPECIFIED);
        }

        @Test
        @DisplayName("TC-002: Convert proto value 1 to APPEND")
        void testConvertAppend() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(1);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.APPEND);
        }

        @Test
        @DisplayName("TC-003: Convert proto value 2 to OVERWRITE")
        void testConvertOverwrite() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(2);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.OVERWRITE);
        }

        @Test
        @DisplayName("TC-004: Convert proto value 3 to ERROR_IF_EXISTS")
        void testConvertErrorIfExists() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(3);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.ERROR_IF_EXISTS);
        }

        @Test
        @DisplayName("TC-005: Convert proto value 4 to IGNORE")
        void testConvertIgnore() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(4);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.IGNORE);
        }

        @Test
        @DisplayName("TC-006: Convert unknown proto value to UNSPECIFIED")
        void testConvertUnknown() {
            logStep("Act");
            SaveMode mode = SaveMode.fromProto(999);

            logStep("Assert");
            assertThat(mode).isEqualTo(SaveMode.UNSPECIFIED);
        }
    }
}
