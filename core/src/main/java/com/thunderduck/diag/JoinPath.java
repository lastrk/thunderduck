package com.thunderduck.diag;

/**
 * Which SQL-generation path was taken for {@code Join} nodes in a single
 * request.
 *
 * <p>The query-translation diagnostics layer records this so an operator can
 * tell — at a glance — whether the flat-join-chain optimizer fired, whether
 * the slower per-join {@code visitJoin} path fired, or whether both fired
 * within the same query (typically because a SEMI/ANTI join broke an
 * otherwise-flattenable chain).
 *
 * <ul>
 *   <li>{@link #NONE} — no joins in this query.</li>
 *   <li>{@link #SINGLE} — exactly the per-join {@code visitJoin} path fired
 *       (e.g. a single join, or a join that the chain optimizer refused).</li>
 *   <li>{@link #FLAT_CHAIN} — the {@code generateFlatJoinChainWithMapping}
 *       path fired (multi-table join flattened into a flat FROM clause).</li>
 *   <li>{@link #MIXED} — both paths fired within the same query.</li>
 * </ul>
 *
 * <p>The recorder transitions are: {@code NONE -> SINGLE | FLAT_CHAIN};
 * anything-else when the new path differs becomes {@link #MIXED}.
 * Identical-path transitions are no-ops.
 */
public enum JoinPath {
    NONE,
    SINGLE,
    FLAT_CHAIN,
    MIXED
}
