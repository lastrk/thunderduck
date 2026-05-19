package com.thunderduck.logical;

import com.thunderduck.generator.SQLGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A save command that appends rows from an input logical plan to an existing
 * Delta Lake table. The target table must already exist; CTAS is out of scope
 * for Phase 3. The delta table is identified by a fully-qualified table reference
 * (e.g., "alias.main.alias") that was computed at conversion time.
 */
public final class DeltaAppendCommand extends SaveCommand {
    private static final Logger logger = LoggerFactory.getLogger(DeltaAppendCommand.class);

    private final String tableRef;
    private final String targetPath;
    private final Map<String, String> options;

    /**
     * Constructs a DeltaAppendCommand.
     *
     * @param input the logical plan whose rows will be appended (must have a schema
     *              that matches or is castable to the target delta table)
     * @param tableRef the fully-qualified DuckDB table reference computed from the
     *                 ATTACH'd alias (e.g., "thdck_delta_abc123.main.thdck_delta_abc123")
     * @param targetPath the filesystem or S3 path to the delta table (for logging)
     * @param options write options from the Spark WriteOperation (currently unused
     *                in Phase 3 but available for future use)
     */
    public DeltaAppendCommand(
            LogicalPlan input,
            String tableRef,
            String targetPath,
            Map<String, String> options) {
        super(input);
        this.tableRef = Objects.requireNonNull(tableRef, "tableRef must not be null");
        this.targetPath = Objects.requireNonNull(targetPath, "targetPath must not be null");
        // Defensive copy to enforce immutability
        this.options = Collections.unmodifiableMap(new HashMap<>(
                Objects.requireNonNull(options, "options must not be null")));
    }

    public String tableRef() {
        return tableRef;
    }

    public String targetPath() {
        return targetPath;
    }

    public Map<String, String> options() {
        return options;
    }

    @Override
    public String toSQL(SQLGenerator generator) {
        logger.debug("Generating SQL for delta append to {}", tableRef);
        // Generate SQL directly: INSERT INTO <tableRef> <inputSQL>
        StringBuilder result = new StringBuilder();
        result.append("INSERT INTO ");
        result.append(tableRef);
        result.append(" ");
        result.append(generator.generate(input));
        String sql = result.toString();
        logger.debug("Generated delta append SQL: {}", sql);
        return sql;
    }
}
