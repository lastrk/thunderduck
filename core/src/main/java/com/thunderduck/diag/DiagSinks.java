package com.thunderduck.diag;

/**
 * Thread-local registry of the active {@link DiagSink} for the request being
 * processed on the current thread.
 *
 * <p>The {@code connect-server} module installs a real sink at the start of
 * each {@code executePlan} and clears it in a {@code finally} block. Deep
 * call-stack code in the {@code core} module (e.g. {@code SQLGenerator},
 * {@code SparkSQLAstBuilder}) reads {@link #current()} to push events
 * without taking a {@code connect-server} dependency.
 *
 * <p>{@link #current()} returns {@link DiagSink#NOOP} when nothing is
 * installed; callers therefore never need a null check.
 *
 * <p>The class is non-instantiable.
 */
public final class DiagSinks {

    private static final ThreadLocal<DiagSink> CURRENT = new ThreadLocal<>();

    private DiagSinks() { }

    /**
     * Installs a sink for the current thread.
     *
     * <p>{@code null} is rejected. To remove the sink, call {@link #clear()}.
     *
     * @param sink the sink to install
     * @throws NullPointerException if {@code sink} is null
     */
    public static void set(DiagSink sink) {
        if (sink == null) {
            throw new NullPointerException("sink must not be null; use clear() to remove");
        }
        CURRENT.set(sink);
    }

    /**
     * Removes any sink installed on the current thread.
     *
     * <p>Idempotent. Must be called from a {@code finally} block at the same
     * lexical scope where {@link #set(DiagSink)} was called, otherwise the
     * sink leaks into the next request that runs on the same gRPC worker
     * thread.
     */
    public static void clear() {
        CURRENT.remove();
    }

    /**
     * Returns the sink installed for the current thread, or {@link DiagSink#NOOP}
     * if none is installed. Never returns {@code null}.
     *
     * @return the active sink, or NOOP
     */
    public static DiagSink current() {
        DiagSink sink = CURRENT.get();
        return sink != null ? sink : DiagSink.NOOP;
    }
}
