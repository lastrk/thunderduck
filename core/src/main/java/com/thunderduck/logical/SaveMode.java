package com.thunderduck.logical;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Enumeration of write modes from the Spark Connect WriteOperation protobuf,
 * mirroring {@code com.google.protobuf.spark.WriteOperation.SaveMode}.
 */
public enum SaveMode {
    UNSPECIFIED(0),
    APPEND(1),
    OVERWRITE(2),
    ERROR_IF_EXISTS(3),
    IGNORE(4);

    private static final Logger logger = LoggerFactory.getLogger(SaveMode.class);

    private final int protoValue;

    SaveMode(int protoValue) {
        this.protoValue = protoValue;
    }

    /**
     * Converts a protobuf SaveMode enum value to the corresponding Java enum constant.
     *
     * @param protoValue the protobuf value
     * @return the corresponding SaveMode, or UNSPECIFIED if the value is unknown
     */
    public static SaveMode fromProto(int protoValue) {
        for (SaveMode mode : values()) {
            if (mode.protoValue == protoValue) {
                return mode;
            }
        }
        logger.warn("Unknown SaveMode proto value: {}, defaulting to UNSPECIFIED", protoValue);
        return UNSPECIFIED;
    }
}
