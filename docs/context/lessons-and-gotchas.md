# Lessons & Gotchas

Review before working on SQL generation, aggregate handling, testing, or build tooling.

## toSQL() vs toString()

**Gotcha**: Expression rendering MUST use `toSQL()`, not `toString()`. The `toString()` method is for debug logging only.

**Past bug**: `FunctionCall.toSQL()` was calling `Expression::toString` instead of `Expression::toSQL` on arguments, causing incorrect SQL rendering for complex argument expressions (nested functions, casts, etc.).

**Rule**: Any code that converts an Expression to a SQL string must use `toSQL()`, never `toString()`.

## Composite Aggregate Expressions

**Gotcha**: When aggregate expressions contain non-FunctionCall nodes (e.g., BinaryExpression wrapping FunctionCalls), they are silently dropped by `RelationConverter.convertAggregate()`. The default `else` branch does nothing.

**Rule**: Both `Aggregate.toSQL()` and `SQLGenerator.visitAggregate()` must handle any new aggregate expression type.

**Rule**: Always handle the `else` case explicitly — at minimum, log a warning or throw an error for unsupported expression types.

## Semi/Anti Join Dual Path Bug

**Gotcha**: The join chain optimizer (`generateFlatJoinChainWithMapping`) does NOT convert semi/anti joins to EXISTS subqueries. Only `visitJoin()` does this correctly. If a semi/anti join appears in a chain, the chain must break at that point.

**Past bug**: `generateFlatJoinChainWithMapping()` emitted `LEFT SEMI JOIN` which DuckDB does not support. Only `visitJoin()` correctly rewrites semi/anti joins.

**Rule**: When fixing join SQL generation, always check **BOTH** `visitJoin()` and `generateFlatJoinChainWithMapping()`.

**DuckDB syntax**: DuckDB supports `SEMI JOIN` and `ANTI JOIN` (without the `LEFT` prefix). Using `LEFT SEMI JOIN` causes parser errors.

## Maven -q Flag Hides Build Errors

**Gotcha**: `mvn -q` returns exit code 1 but shows no error output. This can mask the actual error behind a false signal (e.g., process timing).

**Rule**: Use `-q` for routine builds only. Remove `-q` when investigating build failures to see full error output.

## String-Based SQL Manipulation Breaks Semantics

**Gotcha**: `preprocessSQL()` regex for SQL string manipulation can't understand semantic context. Example: a regex for `count(*) AS "count(1)"` aliasing doesn't exclude `count(*) OVER (...)`, producing invalid DuckDB syntax like `count(*) AS "count(1)" OVER (PARTITION BY ...)`.

**Rule**: Never add new regex hacks to `preprocessSQL()`. Fix the issue at the AST layer (parser, expression, or SQLGenerator) instead.

## Session-Scoped Test Servers

**Gotcha**: Test servers are session-scoped — started once on auto-allocated ports, reused across all test classes. PySpark sessions are module-scoped (one pair per test file). Health checks run before each module-scoped session; unhealthy servers are auto-restarted. Cleanup is port-scoped (only kills processes on allocated ports, not all Java processes).

## Always Clean Build Before Testing

**Gotcha**: Running integration tests with a stale build causes code changes to have no effect, leading to confusion about whether the fix actually works.

**Rule**: Always run `mvn clean package -DskipTests` before running integration tests. Never assume the previous build reflects the current source.

## Submodule Initialization After Worktrees

**Gotcha**: Creating a git worktree copies the parent's `.gitmodules` but doesn't initialize submodules. Trying to build with `-Pbuild-extension` fails because the `thunderduck-duckdb-extension` submodule tree is missing.

**Rule**: ALWAYS run `git submodule update --init --recursive` immediately after `git worktree add`.

**Submodules in this project**:
- `thunderduck-duckdb-extension`
- `thunderduck-duckdb-extension/duckdb`
- `thunderduck-duckdb-extension/extension-ci-tools`
