package com.thunderduck.diag;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link DiagnosticConfig}: env / sysprop precedence, default-off behavior,
 * CLI overrides, and rejection of malformed values.
 *
 * <p>Each test isolates itself by clearing/setting only the system properties it
 * cares about; environment variables can't be mutated from a child JVM, but for
 * unit-test scope we exercise the sysprop branch which the parser reads first.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DiagnosticConfig Tests")
public class DiagnosticConfigTest extends TestBase {

    /**
     * The exact system-property keys read by {@link DiagnosticConfig#fromEnv()}.
     * Keep in lockstep — any rename of the runtime keys must reflect here too.
     */
    private static final String[] SYSPROP_KEYS = {
        "thunderduck.diag.enabled",
        "thunderduck.diag.dir",
        "thunderduck.diag.sample",
        "thunderduck.diag.max",
        "thunderduck.diag.redactPaths"
    };

    private final List<String> savedValues = new ArrayList<>();

    @BeforeEach
    void saveAndClearSysprops(TestInfo info) {
        savedValues.clear();
        for (String k : SYSPROP_KEYS) {
            savedValues.add(System.getProperty(k));
            System.clearProperty(k);
        }
    }

    @AfterEach
    void restoreSysprops(TestInfo info) {
        for (int i = 0; i < SYSPROP_KEYS.length; i++) {
            String prev = savedValues.get(i);
            if (prev == null) {
                System.clearProperty(SYSPROP_KEYS[i]);
            } else {
                System.setProperty(SYSPROP_KEYS[i], prev);
            }
        }
    }

    @Nested
    @DisplayName("Defaults")
    class Defaults {

        @Test
        @DisplayName("TC-DIAG-CFG-001: disabled() yields a usable config with sane defaults")
        void disabledConfigHasDefaults() {
            logStep("Construct DiagnosticConfig.disabled() and inspect each field");
            DiagnosticConfig cfg = DiagnosticConfig.disabled();
            assertThat(cfg.enabled()).isFalse();
            assertThat(cfg.jsonDir()).isEqualTo(Paths.get(DiagnosticConfig.DEFAULT_DIR));
            assertThat(cfg.sampleN()).isEqualTo(DiagnosticConfig.DEFAULT_SAMPLE_N);
            assertThat(cfg.maxRecords()).isEqualTo(DiagnosticConfig.DEFAULT_MAX_RECORDS);
            assertThat(cfg.redactPaths()).isFalse();
        }

        @Test
        @DisplayName("TC-DIAG-CFG-002: fromEnv() with no sysprops yields disabled")
        void fromEnvNoSyspropsYieldsDisabled() {
            logStep("Call fromEnv with no overrides; expect enabled=false");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.enabled()).isFalse();
            assertThat(cfg.sampleN()).isEqualTo(DiagnosticConfig.DEFAULT_SAMPLE_N);
        }
    }

    @Nested
    @DisplayName("System property precedence")
    class SyspropPrecedence {

        @Test
        @DisplayName("TC-DIAG-CFG-010: enabled sysprop turns the master switch on")
        void enabledSyspropTurnsOn() {
            System.setProperty("thunderduck.diag.enabled", "true");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.enabled()).isTrue();
        }

        @Test
        @DisplayName("TC-DIAG-CFG-011: 'off' / '0' / 'no' all read as false")
        void falsyValuesParseFalse() {
            for (String falsy : new String[] {"off", "0", "no", "false"}) {
                System.setProperty("thunderduck.diag.enabled", falsy);
                assertThat(DiagnosticConfig.fromEnv().enabled())
                    .as("falsy value '%s' should yield enabled=false", falsy)
                    .isFalse();
            }
        }

        @Test
        @DisplayName("TC-DIAG-CFG-012: dir sysprop is reflected in jsonDir")
        void dirSyspropIsApplied() {
            System.setProperty("thunderduck.diag.dir", "/tmp/diag-out");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.jsonDir()).isEqualTo(Paths.get("/tmp/diag-out"));
        }

        @Test
        @DisplayName("TC-DIAG-CFG-013: sample sysprop is reflected in sampleN")
        void sampleSyspropIsApplied() {
            System.setProperty("thunderduck.diag.sample", "7");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.sampleN()).isEqualTo(7);
        }

        @Test
        @DisplayName("TC-DIAG-CFG-014: max sysprop is reflected in maxRecords")
        void maxSyspropIsApplied() {
            System.setProperty("thunderduck.diag.max", "42");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.maxRecords()).isEqualTo(42);
        }

        @Test
        @DisplayName("TC-DIAG-CFG-015: redactPaths sysprop is reflected")
        void redactPathsSyspropIsApplied() {
            System.setProperty("thunderduck.diag.redactPaths", "1");
            DiagnosticConfig cfg = DiagnosticConfig.fromEnv();
            assertThat(cfg.redactPaths()).isTrue();
        }
    }

    @Nested
    @DisplayName("CLI override layering")
    class CliOverrides {

        @Test
        @DisplayName("TC-DIAG-CFG-020: CLI enabled override beats sysprop default")
        void cliEnabledBeatsEnvDefault() {
            DiagnosticConfig base = DiagnosticConfig.fromEnv();
            DiagnosticConfig overridden = base.withCliOverrides(Boolean.TRUE, null, -1, -1, null);
            assertThat(overridden.enabled()).isTrue();
            assertThat(base.enabled()).isFalse();
        }

        @Test
        @DisplayName("TC-DIAG-CFG-021: CLI dir override replaces sysprop dir")
        void cliDirOverrides() {
            System.setProperty("thunderduck.diag.dir", "/from/env");
            DiagnosticConfig base = DiagnosticConfig.fromEnv();
            DiagnosticConfig overridden = base.withCliOverrides(null, "/from/cli", -1, -1, null);
            assertThat(overridden.jsonDir()).isEqualTo(Path.of("/from/cli"));
            assertThat(base.jsonDir()).isEqualTo(Path.of("/from/env"));
        }

        @Test
        @DisplayName("TC-DIAG-CFG-022: -1 sentinels in CLI override leave numeric fields alone")
        void cliMinusOneSentinelKeepsField() {
            System.setProperty("thunderduck.diag.sample", "9");
            DiagnosticConfig base = DiagnosticConfig.fromEnv();
            DiagnosticConfig overridden = base.withCliOverrides(null, null, -1, -1, null);
            assertThat(overridden.sampleN()).isEqualTo(9);
        }
    }

    @Nested
    @DisplayName("Malformed values")
    class Malformed {

        @Test
        @DisplayName("TC-DIAG-CFG-030: invalid boolean rejected with IllegalArgumentException")
        void invalidBooleanRejected() {
            System.setProperty("thunderduck.diag.enabled", "maybe");
            assertThatThrownBy(DiagnosticConfig::fromEnv)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maybe");
        }

        @Test
        @DisplayName("TC-DIAG-CFG-031: invalid integer rejected with IllegalArgumentException")
        void invalidIntegerRejected() {
            System.setProperty("thunderduck.diag.sample", "twelve");
            assertThatThrownBy(DiagnosticConfig::fromEnv)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("twelve");
        }

        @Test
        @DisplayName("TC-DIAG-CFG-032: negative integer rejected (must be >= 1)")
        void negativeIntegerRejected() {
            System.setProperty("thunderduck.diag.max", "-1");
            assertThatThrownBy(DiagnosticConfig::fromEnv)
                .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        @DisplayName("TC-DIAG-CFG-033: zero is rejected (must be >= 1)")
        void zeroRejected() {
            System.setProperty("thunderduck.diag.sample", "0");
            assertThatThrownBy(DiagnosticConfig::fromEnv)
                .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        @DisplayName("TC-DIAG-CFG-034: constructor rejects sampleN < 1")
        void constructorRejectsNonPositiveSample() {
            assertThatThrownBy(() -> new DiagnosticConfig(true, Paths.get("./d"), 0, 100, false))
                .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        @DisplayName("TC-DIAG-CFG-035: constructor rejects null jsonDir")
        void constructorRejectsNullDir() {
            assertThatThrownBy(() -> new DiagnosticConfig(true, null, 1, 100, false))
                .isInstanceOf(NullPointerException.class);
        }
    }
}
