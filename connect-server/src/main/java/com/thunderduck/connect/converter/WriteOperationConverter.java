package com.thunderduck.connect.converter;

import com.thunderduck.logical.DeltaAppendCommand;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.SaveCommand;
import com.thunderduck.logical.SaveMode;
import com.thunderduck.connect.util.PathSchemeNormalizer;
import com.thunderduck.connect.session.DeltaAttachManager;
import org.apache.spark.connect.proto.WriteOperation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Converts Spark Connect WriteOperation protos to SaveCommand objects.
 *
 * <p>Handles the routing logic for write operations, supporting delta-append
 * writes via DeltaAppendCommand and rejecting unsupported write modes/formats.
 * ATTACH for delta tables happens at conversion time and the resolved alias is
 * stored on the command.
 */
public final class WriteOperationConverter {
    private static final Logger logger = LoggerFactory.getLogger(WriteOperationConverter.class);

    private final RelationConverter relationConverter;
    private final DeltaAttachManager deltaAttachManager;

    /**
     * Constructs a WriteOperationConverter.
     *
     * @param relationConverter the converter for input relations
     * @param deltaAttachManager the per-session delta ATTACH manager
     */
    public WriteOperationConverter(
            RelationConverter relationConverter,
            DeltaAttachManager deltaAttachManager) {
        this.relationConverter = Objects.requireNonNull(relationConverter, "relationConverter must not be null");
        this.deltaAttachManager = Objects.requireNonNull(deltaAttachManager, "deltaAttachManager must not be null");
    }

    /**
     * Converts a WriteOperation proto to a SaveCommand.
     *
     * <p>Returns a SaveCommand if the write operation is delta-append (in scope
     * for Phase 3). Returns null if the operation is a legacy format (parquet/csv/json)
     * that should use the existing path. Null is a valid return value indicating
     * the write operation should fall back to legacy handling. Throws
     * UnsupportedWriteException if the operation uses an unsupported combination
     * (e.g., OVERWRITE mode, saveAsTable, partitioning columns, etc.).
     *
     * @param writeOp the WriteOperation proto
     * @return a SaveCommand for delta-append operations, or null for legacy formats
     *         (null is valid and signals fallback to legacy write path)
     * @throws UnsupportedWriteException if the write mode or format is not supported
     * @throws PlanConversionException if the input relation cannot be converted
     */
    public SaveCommand convert(WriteOperation writeOp) throws UnsupportedWriteException, PlanConversionException {
        // Extract format (default: parquet)
        String format = writeOp.getSource();
        if (format == null || format.isEmpty()) {
            format = "parquet";
        }
        logger.debug("WriteOperation format: {}", format);

        // If format is not delta, return null to signal legacy path
        if (!format.equalsIgnoreCase("delta")) {
            logger.debug("Non-delta format ({}), delegating to legacy path", format);
            return null;
        }

        // Delta path: validate required fields and reject unsupported combinations

        // Must have input relation (should be guaranteed by earlier check)
        if (!writeOp.hasInput()) {
            throw new UnsupportedWriteException("WriteOperation input is required for delta writes");
        }

        // Must have path, not table (SaveTable)
        if (writeOp.hasTable()) {
            throw new UnsupportedWriteException(
                "saveAsTable is not supported for delta; use df.write.format('delta').save('<path>').");
        }
        if (!writeOp.hasPath()) {
            throw new UnsupportedWriteException("Delta write requires a path; SaveTable is not supported.");
        }

        // Extract and normalize path
        String targetPath = writeOp.getPath();
        if (targetPath == null || targetPath.isEmpty()) {
            throw new UnsupportedWriteException("Delta write path cannot be empty");
        }
        targetPath = PathSchemeNormalizer.normalizeS3Scheme(targetPath);
        logger.debug("Target path: {}", targetPath);

        // Validate mode: only APPEND is supported
        SaveMode mode = SaveMode.fromProto(writeOp.getMode().getNumber());
        if (mode == SaveMode.UNSPECIFIED || mode == SaveMode.APPEND) {
            // APPEND is OK; UNSPECIFIED we'll treat as APPEND for now
            if (mode == SaveMode.UNSPECIFIED) {
                logger.debug("Mode is UNSPECIFIED, treating as APPEND for delta");
            }
        } else if (mode == SaveMode.IGNORE) {
            // IGNORE for delta (where table always exists) is a no-op, but we'll reject
            // for clarity — users should use APPEND if they want to write
            throw new UnsupportedWriteException(
                "Delta write mode IGNORE is not supported. Use APPEND for delta writes.");
        } else {
            throw new UnsupportedWriteException(
                "Delta write mode " + mode + " is not supported. Only APPEND is supported.");
        }

        // Reject partitioning columns and other unsupported options
        if (writeOp.getPartitioningColumnsCount() > 0) {
            throw new UnsupportedWriteException(
                "Partition columns cannot be specified on append; managed by table metadata.");
        }

        // Check for unsupported options
        Map<String, String> options = writeOp.getOptionsMap();
        if (options.containsKey("mergeSchema")) {
            throw new UnsupportedWriteException(
                "mergeSchema option is not supported for delta writes in Phase 3.");
        }

        // Convert the input relation to a logical plan
        LogicalPlan inputPlan;
        try {
            inputPlan = relationConverter.convert(writeOp.getInput());
        } catch (PlanConversionException e) {
            throw e; // Re-throw, caught by service layer
        } catch (RuntimeException e) {
            throw new PlanConversionException("Failed to convert input relation for delta write", e);
        }
        logger.debug("Converted input relation to {}", inputPlan.getClass().getSimpleName());

        // ATTACH the delta table at conversion time and get the alias
        String attachedAlias;
        try {
            attachedAlias = deltaAttachManager.attachAndGetAlias(targetPath, null, null);
            logger.debug("Attached delta table {} as {}", targetPath, attachedAlias);
        } catch (SQLException e) {
            throw new PlanConversionException("Failed to attach delta table at " + targetPath, e);
        }

        // Compute the fully-qualified table reference for the attached alias
        String tableRef = DeltaAttachManager.tableRef(attachedAlias);

        // Return the SaveCommand
        return new DeltaAppendCommand(
            inputPlan,
            tableRef,
            targetPath,
            Collections.unmodifiableMap(new HashMap<>(options))
        );
    }
}
