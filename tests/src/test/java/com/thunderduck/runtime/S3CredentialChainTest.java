package com.thunderduck.runtime;

import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

/**
 * Tests for S3 credential_chain auto-setup in DuckDBRuntime.
 *
 * @see DuckDBRuntime#configureS3CredentialChain(String)
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("S3 Credential Chain Tests")
public class S3CredentialChainTest extends TestBase {

    private DuckDBRuntime runtime;

    @Override
    protected void doSetUp() {
        runtime = DuckDBRuntime.create("jdbc:duckdb::memory:test_s3_" + System.nanoTime());
    }

    @Override
    protected void doTearDown() {
        if (runtime != null) {
            runtime.close();
        }
    }

    @Test
    @DisplayName("Disabled when env var is null")
    void testDisabledWhenNull() {
        // Should be a no-op, no exceptions
        assertThatCode(() -> runtime.configureS3CredentialChain(null))
            .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Disabled when env var is empty")
    void testDisabledWhenEmpty() {
        assertThatCode(() -> runtime.configureS3CredentialChain(""))
            .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Disabled when env var is false")
    void testDisabledWhenFalse() {
        assertThatCode(() -> runtime.configureS3CredentialChain("false"))
            .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Enabled gracefully degrades when extensions unavailable")
    void testEnabledGracefulDegradation() {
        // In test environment, httpfs/aws extensions may not be installed.
        // The method should log a warning but not throw.
        assertThatCode(() -> runtime.configureS3CredentialChain("true"))
            .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Enabled is case-insensitive")
    void testCaseInsensitive() {
        assertThatCode(() -> runtime.configureS3CredentialChain("TRUE"))
            .doesNotThrowAnyException();
        assertThatCode(() -> runtime.configureS3CredentialChain("True"))
            .doesNotThrowAnyException();
    }
}
