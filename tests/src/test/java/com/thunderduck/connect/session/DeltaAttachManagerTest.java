package com.thunderduck.connect.session;

import com.thunderduck.runtime.DuckDBRuntime;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the per-session delta ATTACH manager. Relies on the bundled
 * {@code duckdb_delta} extension being loaded by the in-memory {@link
 * DuckDBRuntime} — i.e. the build had {@code -Pbuild-extension} so the binary
 * sits in {@code core/src/main/resources/extensions/<platform>/delta.duckdb_extension}.
 *
 * <p>{@code ATTACH '...' (TYPE DELTA, VERSION N)} is <em>lazy</em>: path/version
 * validation is deferred until a SELECT actually reads from the attached
 * catalog. That lets us exercise the manager's cache contract — same key
 * reuses the alias, distinct keys produce distinct aliases — without needing
 * a real fixture delta table on disk.
 *
 * <p>The end-to-end ATTACH/SELECT/DETACH path is covered by the differential
 * tests in {@code tests/integration/differential/test_delta_read_differential.py}.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("DeltaAttachManager Tests")
public class DeltaAttachManagerTest extends TestBase {

    private DuckDBRuntime runtime;
    private DeltaAttachManager manager;

    @BeforeEach
    public void setUp() {
        runtime = DuckDBRuntime.create("jdbc:duckdb::memory:delta_attach_test_" + System.nanoTime());
        manager = new DeltaAttachManager(runtime.getConnection(), "test-session");
    }

    @AfterEach
    public void tearDown() {
        if (runtime != null) {
            runtime.close();
        }
    }

    @Test
    @DisplayName("tableRef static helper produces <alias>.main.<alias>")
    void testTableRef() {
        assertThat(DeltaAttachManager.tableRef("thdck_delta_a1b2c3d4"))
            .isEqualTo("thdck_delta_a1b2c3d4.main.thdck_delta_a1b2c3d4");
    }

    @Test
    @DisplayName("ATTACH adds a catalog entry; same (path, version) is idempotent")
    void testIdempotentForSameKey() throws SQLException {
        // Bundle is lazy — these paths don't need to exist, ATTACH just records them.
        String alias1 = manager.attachAndGetAlias("/fixtures/tbl-x", 0L, null);
        String alias1Again = manager.attachAndGetAlias("/fixtures/tbl-x", 0L, null);

        assertThat(alias1).isEqualTo(alias1Again);
        assertThat(alias1).startsWith("thdck_delta_");
        assertThat(alias1).matches("thdck_delta_[0-9a-f]{8}");
        assertThat(manager.attachedAliasesForTest()).hasSize(1);

        // Exactly one new catalog entry was added under our alias.
        assertThat(listAttachedCatalogs()).contains(alias1);
    }

    @Test
    @DisplayName("distinct (path, version, timestamp) tuples produce distinct aliases")
    void testDistinctKeysDistinctAliases() throws SQLException {
        String a0 = manager.attachAndGetAlias("/fixtures/tbl-x", 0L, null);
        String a1 = manager.attachAndGetAlias("/fixtures/tbl-x", 1L, null);
        String aTs = manager.attachAndGetAlias("/fixtures/tbl-x", null, "2026-05-15T10:00:00Z");
        String aOther = manager.attachAndGetAlias("/fixtures/tbl-y", 0L, null);

        assertThat(Set.of(a0, a1, aTs, aOther)).hasSize(4);
        assertThat(manager.attachedAliasesForTest()).hasSize(4);
        Set<String> attached = listAttachedCatalogs();
        assertThat(attached).contains(a0, a1, aTs, aOther);
    }

    @Test
    @DisplayName("detachAll removes every alias the manager created")
    void testDetachAllClearsCatalog() throws SQLException {
        String a1 = manager.attachAndGetAlias("/fixtures/p1", 0L, null);
        String a2 = manager.attachAndGetAlias("/fixtures/p2", 5L, null);
        assertThat(listAttachedCatalogs()).contains(a1, a2);

        manager.detachAll();

        assertThat(manager.attachedAliasesForTest()).isEmpty();
        Set<String> after = listAttachedCatalogs();
        assertThat(after).doesNotContain(a1, a2);
    }

    @Test
    @DisplayName("detachAll on an empty manager is a no-op")
    void testDetachAllEmpty() {
        manager.detachAll();
        assertThat(manager.attachedAliasesForTest()).isEmpty();
    }

    @Test
    @DisplayName("detachAll swallows failures (used from Session.close teardown path)")
    void testDetachAllSwallowsErrors() throws SQLException {
        manager.attachAndGetAlias("/fixtures/p", 0L, null);
        // Close the connection so the DETACH statement errors. detachAll must NOT
        // throw — Session.close calls it from a teardown path where any throw
        // would mask the original error.
        runtime.close();
        runtime = null;
        manager.detachAll();
    }

    // --- attachForCreate tests (TC-NEW-01 through TC-NEW-04) ---

    @Test
    @DisplayName("TC-NEW-01: attachForCreate adds alias to DuckDB catalog")
    void testAttachForCreateAddsAlias() throws SQLException {
        String alias = manager.attachForCreate("/fixtures/new_tbl");

        assertThat(alias).startsWith("thdck_delta_");
        assertThat(alias).matches("thdck_delta_[0-9a-f]{8}");
        assertThat(manager.attachedCreateAliasesForTest()).hasSize(1);
        assertThat(listAttachedCatalogs()).contains(alias);
    }

    @Test
    @DisplayName("TC-NEW-02: attachForCreate is idempotent for the same path")
    void testAttachForCreateIdempotent() throws SQLException {
        String alias1 = manager.attachForCreate("/fixtures/new_tbl");
        String alias2 = manager.attachForCreate("/fixtures/new_tbl");

        assertThat(alias1).isEqualTo(alias2);
        assertThat(manager.attachedCreateAliasesForTest()).hasSize(1);
    }

    @Test
    @DisplayName("TC-NEW-03: Same path via attachAndGetAlias and attachForCreate produce distinct aliases")
    void testReadPathAndCreatePathDistinctAliases() throws SQLException {
        String readAlias = manager.attachAndGetAlias("/fixtures/shared", 0L, null);
        String createAlias = manager.attachForCreate("/fixtures/shared");

        assertThat(readAlias).isNotEqualTo(createAlias);
        Set<String> attached = listAttachedCatalogs();
        assertThat(attached).contains(readAlias, createAlias);
    }

    @Test
    @DisplayName("TC-NEW-04: detachAll removes both read-path and create-path aliases")
    void testDetachAllRemovesCreateAliases() throws SQLException {
        String readAlias = manager.attachAndGetAlias("/fixtures/p1", 0L, null);
        String createAlias = manager.attachForCreate("/fixtures/p2");

        assertThat(listAttachedCatalogs()).contains(readAlias, createAlias);

        manager.detachAll();

        assertThat(manager.attachedAliasesForTest()).isEmpty();
        assertThat(manager.attachedCreateAliasesForTest()).isEmpty();
        Set<String> after = listAttachedCatalogs();
        assertThat(after).doesNotContain(readAlias, createAlias);
    }

    private Set<String> listAttachedCatalogs() throws SQLException {
        Set<String> out = new HashSet<>();
        try (Statement stmt = runtime.getConnection().createStatement();
             ResultSet rs = stmt.executeQuery("SELECT database_name FROM duckdb_databases()")) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }
}
