package com.thunderduck.diag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Holder for any exceptions captured during a query's lifecycle.
 *
 * <p>On a successful query the contained list is empty. When something throws
 * during plan conversion, SQL generation, or execution, the diag layer records
 * a {@link DiagError} with the phase name and a stack-trace head.
 *
 * @param errors the captured errors; empty on success
 */
public record DiagErrors(List<DiagError> errors) {

    /** A pre-built empty instance — saves a list allocation on the success path. */
    public static final DiagErrors EMPTY = new DiagErrors(Collections.emptyList());

    /**
     * Normalizes the input so the contained list is unmodifiable.
     *
     * @param errors any input list (null is treated as empty)
     */
    public DiagErrors(List<DiagError> errors) {
        this.errors = errors == null
            ? Collections.emptyList()
            : Collections.unmodifiableList(new ArrayList<>(errors));
    }

    /**
     * A single captured error.
     *
     * @param phase which phase failed (e.g. "plan_convert", "sql_generate",
     *              "duckdb_execute", "result_stream")
     * @param exceptionClass the FQCN of the exception type (e.g.
     *                       {@code java.sql.SQLException})
     * @param message {@code Throwable.getMessage()} verbatim; may be null
     * @param stackHead the first ~10 stack frames as a single string
     */
    public record DiagError(String phase, String exceptionClass, String message, String stackHead) {

        /** Maximum number of stack frames to capture in {@link #stackHead}. */
        public static final int STACK_HEAD_FRAMES = 10;

        /**
         * Builds a {@link DiagError} from an exception, capturing phase + class +
         * message + a short stack-trace head.
         *
         * @param phase logical phase name (free-form)
         * @param t the exception (must not be null)
         * @return a populated error record
         */
        public static DiagError fromThrowable(String phase, Throwable t) {
            String head = renderStackHead(t);
            return new DiagError(
                phase,
                t.getClass().getName(),
                t.getMessage(),
                head
            );
        }

        private static String renderStackHead(Throwable t) {
            StackTraceElement[] frames = t.getStackTrace();
            int n = Math.min(frames.length, STACK_HEAD_FRAMES);
            StringBuilder sb = new StringBuilder();
            sb.append(t.getClass().getName());
            if (t.getMessage() != null) {
                sb.append(": ").append(t.getMessage());
            }
            sb.append('\n');
            for (int i = 0; i < n; i++) {
                sb.append("\tat ").append(frames[i]).append('\n');
            }
            if (frames.length > n) {
                sb.append("\t... ").append(frames.length - n).append(" more\n");
            }
            return sb.toString();
        }
    }
}
