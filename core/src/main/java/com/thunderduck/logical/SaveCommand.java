package com.thunderduck.logical;

import com.thunderduck.generator.SQLGenerator;

/**
 * Abstract sealed base class for write/save commands. Write commands represent
 * operations that have side effects on the underlying storage (e.g., inserting
 * rows into a delta table). Unlike logical plans which produce row sets with
 * schemas, save commands are side effects that return completion status.
 */
public abstract sealed class SaveCommand permits DeltaAppendCommand, DeltaCreateTableCommand {
    protected final LogicalPlan input;

    protected SaveCommand(LogicalPlan input) {
        this.input = java.util.Objects.requireNonNull(input, "input must not be null");
    }

    /**
     * Returns the input logical plan that will be executed to produce rows
     * to be written.
     */
    public LogicalPlan input() {
        return input;
    }

    /**
     * Generates SQL for this write command using the provided generator.
     */
    public abstract String toSQL(SQLGenerator generator);
}
