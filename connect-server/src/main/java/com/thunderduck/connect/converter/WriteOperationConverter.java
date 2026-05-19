package com.thunderduck.connect.converter;

import com.thunderduck.logical.DeltaAppendCommand;
import com.thunderduck.logical.DeltaCreateTableCommand;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.SaveCommand;
import com.thunderduck.logical.SaveMode;
import com.thunderduck.connect.util.PathSchemeNormalizer;
import com.thunderduck.connect.session.DeltaAttachManager;
import org.apache.spark.connect.proto.WriteOperation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Converts Spark Connect WriteOperation protos to SaveCommand objects.
 *
 * <p>Handles routing for delta write operations: APPEND mode produces a
 * {@link DeltaAppendCommand}; ERROR_IF_EXISTS and UNSPECIFIED modes produce a
 * {@link DeltaCreateTableCommand}. Returns {@code null} for non-delta formats,
 * signalling the caller to fall back to the legacy write path. ATTACH for delta
 * tables happens at conversion time and the resolved alias is stored on the
 * command.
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

        // Determine the write mode and route to the appropriate command
        SaveMode mode = SaveMode.fromProto(writeOp.getMode().getNumber());

        // Check for unsupported options
        Map<String, String> options = writeOp.getOptionsMap();
        if (options.containsKey("mergeSchema")) {
            throw new UnsupportedWriteException(
                "mergeSchema option is not supported for delta writes.");
        }

        // Extract partition columns (proto list is unmodifiable; constructor copies)
        List<String> partitionColumns = writeOp.getPartitioningColumnsList();

        if (mode == SaveMode.APPEND) {
            // APPEND: partition columns are not allowed (managed by existing table metadata)
            if (!partitionColumns.isEmpty()) {
                throw new UnsupportedWriteException(
                    "Partition columns cannot be specified on append; managed by table metadata.");
            }
            return convertAppend(writeOp, targetPath, options);
        } else if (mode == SaveMode.UNSPECIFIED || mode == SaveMode.ERROR_IF_EXISTS) {
            // CTAS: create a new delta table (UNSPECIFIED is Spark's default, same as ERROR_IF_EXISTS)
            if (mode == SaveMode.UNSPECIFIED) {
                logger.debug("Mode is UNSPECIFIED, treating as ERROR_IF_EXISTS (CTAS) for delta");
            }
            return convertCtas(writeOp, targetPath, partitionColumns, options);
        } else if (mode == SaveMode.IGNORE) {
            throw new UnsupportedWriteException(
                "Delta write mode IGNORE is not supported.");
        } else {
            throw new UnsupportedWriteException(
                "Delta write mode " + mode + " is not supported. Use APPEND or ERROR_IF_EXISTS.");
        }
    }

    private SaveCommand convertAppend(
            WriteOperation writeOp,
            String targetPath,
            Map<String, String> options) throws PlanConversionException {
        LogicalPlan inputPlan = convertInput(writeOp);

        String attachedAlias;
        try {
            attachedAlias = deltaAttachManager.attachAndGetAlias(targetPath, null, null);
            logger.debug("Attached delta table {} as {}", targetPath, attachedAlias);
        } catch (SQLException e) {
            throw new PlanConversionException("Failed to attach delta table at " + targetPath, e);
        }

        String tableRef = DeltaAttachManager.tableRef(attachedAlias);
        return new DeltaAppendCommand(inputPlan, tableRef, targetPath, options);
    }

    private SaveCommand convertCtas(
            WriteOperation writeOp,
            String targetPath,
            List<String> partitionColumns,
            Map<String, String> options) throws PlanConversionException {
        LogicalPlan inputPlan = convertInput(writeOp);

        String attachedAlias;
        try {
            attachedAlias = deltaAttachManager.attachForCreate(targetPath);
            logger.debug("Attached delta table {} (allow_create true) as {}", targetPath, attachedAlias);
        } catch (SQLException e) {
            throw new PlanConversionException(
                "Failed to attach delta table for create at " + targetPath, e);
        }

        return new DeltaCreateTableCommand(inputPlan, attachedAlias, targetPath, partitionColumns, options);
    }

    private LogicalPlan convertInput(WriteOperation writeOp) throws PlanConversionException {
        try {
            LogicalPlan inputPlan = relationConverter.convert(writeOp.getInput());
            logger.debug("Converted input relation to {}", inputPlan.getClass().getSimpleName());
            return inputPlan;
        } catch (PlanConversionException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new PlanConversionException("Failed to convert input relation for delta write", e);
        }
    }

}
