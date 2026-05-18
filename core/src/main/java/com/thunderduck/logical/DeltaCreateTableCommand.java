package com.thunderduck.logical;

import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.generator.SQLQuoting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A save command that creates a new Delta Lake table and populates it from an
 * input logical plan, using DuckDB CTAS against an ATTACHed delta catalog entry.
 *
 * <p>DuckDB SQL (unpartitioned):
 * <pre>CREATE TABLE "alias"."main"."alias" AS &lt;inputSQL&gt;</pre>
 *
 * <p>DuckDB SQL (partitioned):
 * <pre>CREATE TABLE "alias"."main"."alias"
 * PARTITIONED BY ("col1", "col2") AS &lt;inputSQL&gt;</pre>
 *
 * <p>The ATTACH with {@code allow_create true} must be issued before this SQL
 * runs. {@code DeltaAttachManager.attachForCreate(String)} handles that, called
 * at plan-conversion time by {@code WriteOperationConverter}.
 *
 * <p>Corresponds to Spark {@code SaveMode.ERROR_IF_EXISTS} and
 * {@code SaveMode.UNSPECIFIED}.
 */
public final class DeltaCreateTableCommand extends SaveCommand {

    private static final Logger logger = LoggerFactory.getLogger(DeltaCreateTableCommand.class);

    private final String attachedAlias;
    private final String targetPath;
    private final List<String> partitionColumns;
    private final Map<String, String> options;

    /**
     * Constructs a DeltaCreateTableCommand.
     *
     * @param input the logical plan whose rows will populate the new table
     * @param attachedAlias the alias returned by {@code DeltaAttachManager.attachForCreate()}
     * @param targetPath the filesystem or URI path to the delta table (for logging)
     * @param partitionColumns partition column names, may be empty but not null
     * @param options write options from the Spark WriteOperation
     */
    public DeltaCreateTableCommand(
            LogicalPlan input,
            String attachedAlias,
            String targetPath,
            List<String> partitionColumns,
            Map<String, String> options) {
        super(input);
        this.attachedAlias = Objects.requireNonNull(attachedAlias, "attachedAlias must not be null");
        this.targetPath = Objects.requireNonNull(targetPath, "targetPath must not be null");
        this.partitionColumns = Collections.unmodifiableList(
                new ArrayList<>(Objects.requireNonNull(partitionColumns, "partitionColumns must not be null")));
        this.options = Collections.unmodifiableMap(
                new HashMap<>(Objects.requireNonNull(options, "options must not be null")));
    }

    /**
     * Returns the DuckDB catalog alias used for this create operation.
     */
    public String attachedAlias() {
        return attachedAlias;
    }

    /**
     * Returns the filesystem or URI path to the delta table.
     */
    public String targetPath() {
        return targetPath;
    }

    /**
     * Returns an unmodifiable list of partition column names.
     */
    public List<String> partitionColumns() {
        return partitionColumns;
    }

    /**
     * Returns an unmodifiable map of write options.
     */
    public Map<String, String> options() {
        return options;
    }

    @Override
    public String toSQL(SQLGenerator generator) {
        // alias is thdck_delta_ + 8 hex chars — no double-quote chars possible, no escaping needed
        String tableRef = "\"" + attachedAlias + "\".\"main\".\"" + attachedAlias + "\"";
        logger.debug("Generating SQL for delta CTAS to {}", tableRef);

        StringBuilder result = new StringBuilder();
        result.append("CREATE TABLE ");
        result.append(tableRef);

        if (!partitionColumns.isEmpty()) {
            result.append(" PARTITIONED BY (");
            for (int i = 0; i < partitionColumns.size(); i++) {
                if (i > 0) {
                    result.append(", ");
                }
                result.append(SQLQuoting.quoteIdentifier(partitionColumns.get(i)));
            }
            result.append(")");
        }

        result.append(" AS ");
        result.append(generator.generate(input));

        String sql = result.toString();
        logger.debug("Generated delta CTAS SQL: {}", sql);
        return sql;
    }
}
