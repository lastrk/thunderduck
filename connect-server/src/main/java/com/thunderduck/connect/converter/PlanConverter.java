package com.thunderduck.connect.converter;

import com.thunderduck.connect.session.DeltaAttachManager;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.expression.Expression;
import com.thunderduck.schema.SchemaInferrer;

import com.thunderduck.types.StructType;

import org.apache.spark.connect.proto.Plan;
import org.apache.spark.connect.proto.Relation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Converts Spark Connect Protocol Buffers plans to thunderduck LogicalPlans.
 *
 * <p>This is the main entry point for plan deserialization, converting from
 * Protobuf representations to internal logical plan representations that can
 * be translated to SQL.
 */
public class PlanConverter {
    private static final Logger logger = LoggerFactory.getLogger(PlanConverter.class);

    private final RelationConverter relationConverter;
    private final ExpressionConverter expressionConverter;

    /**
     * Creates a PlanConverter without schema inference capability.
     * NA functions requiring schema inference will fail.
     */
    public PlanConverter() {
        this(null);
    }

    /**
     * Creates a PlanConverter with schema inference capability.
     *
     * @param connection the DuckDB connection for schema inference (nullable)
     */
    public PlanConverter(Connection connection) {
        this(connection, Collections.emptyMap());
    }

    /**
     * Creates a PlanConverter with schema inference and view schema cache.
     *
     * @param connection the DuckDB connection for schema inference (nullable)
     * @param viewSchemas cached schemas from temp view creation (keyed by view name)
     */
    public PlanConverter(Connection connection, Map<String, StructType> viewSchemas) {
        this(connection, viewSchemas, null);
    }

    /**
     * Creates a PlanConverter with schema inference, view schema cache, and delta
     * ATTACH manager. The manager is required for Spark Delta time-travel reads
     * ({@code versionAsOf} / {@code timestampAsOf}) and may be null when the caller
     * doesn't need them (e.g. unit tests not exercising delta).
     *
     * @param connection the DuckDB connection for schema inference (nullable)
     * @param viewSchemas cached schemas from temp view creation (keyed by view name)
     * @param deltaAttachManager per-session delta ATTACH manager (nullable)
     */
    public PlanConverter(Connection connection, Map<String, StructType> viewSchemas,
                         DeltaAttachManager deltaAttachManager) {
        this.expressionConverter = new ExpressionConverter();
        SchemaInferrer schemaInferrer = connection != null ? new SchemaInferrer(connection) : null;
        this.relationConverter = new RelationConverter(
            expressionConverter, schemaInferrer, viewSchemas, deltaAttachManager);
    }

    /**
     * Converts a Spark Connect Plan to a LogicalPlan.
     *
     * @param plan the Protobuf plan
     * @return the converted LogicalPlan
     * @throws PlanConversionException if conversion fails
     */
    public LogicalPlan convert(Plan plan) {
        logger.debug("Converting plan: {}", plan.getOpTypeCase());

        if (plan.hasRoot()) {
            return convertRelation(plan.getRoot());
        }

        throw new PlanConversionException("Unsupported plan type: " + plan.getOpTypeCase());
    }

    /**
     * Converts a Spark Connect Relation to a LogicalPlan.
     *
     * @param relation the Protobuf relation
     * @return the converted LogicalPlan
     * @throws PlanConversionException if conversion fails
     */
    public LogicalPlan convertRelation(Relation relation) {
        return relationConverter.convert(relation);
    }

    /**
     * Converts a Spark Connect Expression to a thunderduck Expression.
     *
     * @param expr the Protobuf expression
     * @return the converted Expression
     * @throws PlanConversionException if conversion fails
     */
    public Expression convertExpression(org.apache.spark.connect.proto.Expression expr) {
        return expressionConverter.convert(expr);
    }

    /**
     * Converts a list of Spark Connect Expressions.
     *
     * @param exprs the list of Protobuf expressions
     * @return the list of converted Expressions
     */
    public List<Expression> convertExpressions(List<org.apache.spark.connect.proto.Expression> exprs) {
        return exprs.stream()
                .map(this::convertExpression)
                .toList();
    }

    /**
     * Returns the underlying RelationConverter for use by callers that need
     * to convert relations directly (e.g., WriteOperationConverter).
     *
     * @return the RelationConverter
     */
    public RelationConverter getRelationConverter() {
        return relationConverter;
    }
}