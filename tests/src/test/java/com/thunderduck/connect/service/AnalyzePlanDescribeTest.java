package com.thunderduck.connect.service;

import com.thunderduck.connect.session.Session;
import com.thunderduck.connect.session.SessionManager;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;

import io.grpc.stub.StreamObserver;
import org.apache.spark.connect.proto.AnalyzePlanRequest;
import org.apache.spark.connect.proto.AnalyzePlanResponse;
import org.apache.spark.connect.proto.Command;
import org.apache.spark.connect.proto.Plan;
import org.apache.spark.connect.proto.Relation;
import org.apache.spark.connect.proto.SQL;
import org.apache.spark.connect.proto.SqlCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for {@link SparkConnectServiceImpl#analyzePlan} when the
 * SparkSQL is a metadata statement (DESCRIBE / DESC / SHOW / EXPLAIN).
 *
 * <p>Bug-fix reference:
 * {@code docs/pending_design/2026-05-24-spark-sql-followup-duplicated-cte-and-describe-analyze.md}
 * (Bug B — {@code analyzePlan} for {@code DESCRIBE customers} still throws).
 *
 * <p>Before the fix, the prior {@code executePlan} short-circuit for metadata
 * statements ({@link SparkConnectServiceImpl#isMetadataStatement(String)})
 * was not mirrored on the analyze side. analyzePlan continued to call
 * {@code transformSparkSQLWithPlan(sparkSQL, ...)}, which now throws
 * {@code IllegalStateException} for statement kinds the parser does not model
 * as a {@code LogicalPlan} ({@code DESCRIBE} is one). Clients that asked for
 * the schema of a {@code DESCRIBE} (e.g. PySpark's {@code .schema} / lazy
 * resolution before {@code .collect()}) got a 500 instead of the 6-column
 * {@code (column_name, column_type, null, key, default, extra)} shape that
 * executePlan returns.
 *
 * <p>Test ID prefix: TC-CONN-ANALYZE-DESCRIBE-*
 */
@TestCategories.Unit
@TestCategories.Tier1
@DisplayName("SparkConnectServiceImpl.analyzePlan — metadata statements (DESCRIBE/SHOW)")
public class AnalyzePlanDescribeTest extends TestBase {

    private SessionManager sessionManager;
    private SparkConnectServiceImpl service;
    private String sessionId;

    @Override
    protected void doSetUp() {
        sessionManager = new SessionManager();
        service = new SparkConnectServiceImpl(sessionManager);
        sessionId = UUID.randomUUID().toString();

        // Pre-create a session with a "customers" table so DESCRIBE has something to inspect.
        Session session = sessionManager.getOrCreateSessionForMetadata(sessionId);
        try (Statement stmt = session.getRuntime().getConnection().createStatement()) {
            stmt.execute("CREATE TABLE customers (account__id INTEGER, name VARCHAR)");
        } catch (java.sql.SQLException e) {
            throw new RuntimeException("Failed to create test table", e);
        }
    }

    @AfterEach
    void closeSession() {
        if (sessionManager != null && sessionId != null) {
            try {
                Session s = sessionManager.getOrCreateSessionForMetadata(sessionId);
                s.cleanup();
            } catch (Exception ignored) {
                // Best-effort cleanup
            }
        }
    }

    @Test
    @DisplayName("TC-CONN-ANALYZE-DESCRIBE-001 — analyzePlan(DESCRIBE) via SqlCommand.sql returns DuckDB schema, not IllegalStateException")
    void describeViaDeprecatedSqlCommandSchema() throws Exception {
        // This mirrors the staging-environment failure exactly: PySpark sends
        // DESCRIBE through the deprecated SqlCommand.sql field, and PySpark's
        // subsequent schema resolution call lands on analyzePlan with the
        // same plan shape.
        AnalyzePlanRequest request = analyzeSchemaRequest(
            sessionId,
            Plan.newBuilder()
                .setCommand(Command.newBuilder()
                    .setSqlCommand(SqlCommand.newBuilder().setSql("DESCRIBE customers"))
                    .build())
                .build());

        CapturingObserver observer = new CapturingObserver();
        service.analyzePlan(request, observer);
        observer.awaitCompletion();

        assertThat(observer.errors)
            .as("analyzePlan must not surface an error for DESCRIBE")
            .isEmpty();
        assertThat(observer.responses).hasSize(1);
        AnalyzePlanResponse response = observer.responses.get(0);
        assertThat(response.hasSchema())
            .as("response must include a Schema")
            .isTrue();
        // DuckDB's DESCRIBE shape: 6 columns
        // (column_name, column_type, null, key, default, extra). Match exactly
        // what executePlan would emit — the client must not see a different
        // shape between analyze and execute.
        assertThat(response.getSchema().getSchema().getStruct().getFieldsCount())
            .as("DESCRIBE schema should have 6 fields (DuckDB shape)")
            .isEqualTo(6);
    }

    @Test
    @DisplayName("TC-CONN-ANALYZE-DESCRIBE-002 — analyzePlan(DESCRIBE) via root.hasSql() returns DuckDB schema")
    void describeViaRootHasSqlSchema() throws Exception {
        AnalyzePlanRequest request = analyzeSchemaRequest(
            sessionId,
            Plan.newBuilder()
                .setRoot(Relation.newBuilder()
                    .setSql(SQL.newBuilder().setQuery("DESCRIBE customers"))
                    .build())
                .build());

        CapturingObserver observer = new CapturingObserver();
        service.analyzePlan(request, observer);
        observer.awaitCompletion();

        assertThat(observer.errors).isEmpty();
        assertThat(observer.responses).hasSize(1);
        assertThat(observer.responses.get(0).hasSchema()).isTrue();
        assertThat(observer.responses.get(0).getSchema().getSchema().getStruct().getFieldsCount())
            .isEqualTo(6);
    }

    @Test
    @DisplayName("TC-CONN-ANALYZE-DESCRIBE-003 — analyzePlan(SHOW TABLES) does not throw")
    void showTablesSchema() throws Exception {
        AnalyzePlanRequest request = analyzeSchemaRequest(
            sessionId,
            Plan.newBuilder()
                .setRoot(Relation.newBuilder()
                    .setSql(SQL.newBuilder().setQuery("SHOW TABLES"))
                    .build())
                .build());

        CapturingObserver observer = new CapturingObserver();
        service.analyzePlan(request, observer);
        observer.awaitCompletion();

        assertThat(observer.errors).isEmpty();
        assertThat(observer.responses).hasSize(1);
        assertThat(observer.responses.get(0).hasSchema()).isTrue();
        // SHOW TABLES in DuckDB returns a single "name" column.
        assertThat(observer.responses.get(0).getSchema().getSchema().getStruct().getFieldsCount())
            .isEqualTo(1);
    }

    /** Builds an AnalyzePlanRequest for the schema kind, around the given plan. */
    private static AnalyzePlanRequest analyzeSchemaRequest(String sessionId, Plan plan) {
        return AnalyzePlanRequest.newBuilder()
            .setSessionId(sessionId)
            .setSchema(AnalyzePlanRequest.Schema.newBuilder().setPlan(plan).build())
            .build();
    }

    /**
     * A minimal {@link StreamObserver} that records emitted responses and errors
     * so the test can assert against them after the (synchronous) service call.
     */
    private static final class CapturingObserver implements StreamObserver<AnalyzePlanResponse> {
        final List<AnalyzePlanResponse> responses = new ArrayList<>();
        final List<Throwable> errors = new ArrayList<>();
        private final CountDownLatch done = new CountDownLatch(1);

        @Override
        public void onNext(AnalyzePlanResponse value) {
            responses.add(value);
        }

        @Override
        public void onError(Throwable t) {
            errors.add(t);
            done.countDown();
        }

        @Override
        public void onCompleted() {
            done.countDown();
        }

        void awaitCompletion() throws InterruptedException {
            // analyzePlan completes synchronously, but use a latch just to be safe.
            assertThat(done.await(5, TimeUnit.SECONDS)).as("observer should complete").isTrue();
        }
    }
}
