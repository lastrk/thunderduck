package com.thunderduck.connect.converter;

/**
 * Exception thrown when a write operation is not supported by Thunderduck.
 *
 * <p>Maps to gRPC Status.UNIMPLEMENTED when caught at the service boundary.
 */
public final class UnsupportedWriteException extends Exception {
    /**
     * Constructs a new exception with the given message.
     *
     * @param message the error message
     */
    public UnsupportedWriteException(String message) {
        super(message);
    }

    /**
     * Constructs a new exception with the given message and cause.
     *
     * @param message the error message
     * @param cause the underlying cause
     */
    public UnsupportedWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
