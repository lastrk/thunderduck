package com.thunderduck.diag;

import java.util.Map;

/**
 * One captured {@code TableScan} from a query plan.
 *
 * <p>The record is intentionally minimal: just enough for an operator to
 * tell what file/table was read, with what options, and with what schema.
 *
 * @param source the file path or table reference; redacted when
 *               {@code DiagnosticConfig.redactPaths} is on
 * @param format the {@code TableScan.TableFormat} enum name
 *               (PARQUET / DELTA / ICEBERG / TABLE)
 * @param options the options map at materialization time (e.g.
 *                {@code {"version": "5"}} for Delta time-travel); may be empty
 * @param schemaPretty a human-readable schema string; nullable
 * @param origin where the schema came from — see {@link Origin}
 */
public record TableScanSnapshot(
    String source,
    String format,
    Map<String, String> options,
    String schemaPretty,
    Origin origin
) {

    /**
     * Mirror of {@link TableScanOrigin} for the captured record. Duplicated
     * here so the connect-server data-model record doesn't leak the core SPI
     * type into Jackson's serialization graph (their JSON names match).
     */
    public enum Origin {
        PLAN_PROVIDED,
        DESCRIBE_INFERRED,
        DELTA_METADATA,
        UNKNOWN;

        /**
         * Maps from the core SPI enum to the connect-server data-model enum.
         *
         * @param origin the SPI value
         * @return the matching data-model value
         */
        public static Origin fromSpi(TableScanOrigin origin) {
            if (origin == null) {
                return UNKNOWN;
            }
            return switch (origin) {
                case PLAN_PROVIDED -> PLAN_PROVIDED;
                case DESCRIBE_INFERRED -> DESCRIBE_INFERRED;
                case DELTA_METADATA -> DELTA_METADATA;
                case UNKNOWN -> UNKNOWN;
            };
        }
    }
}
