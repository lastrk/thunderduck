# Claude Code Project Rules — Thunderduck

**Keep your Spark API, get single-node DuckDB performance.** Thunderduck is a drop-in Spark Connect server backed by DuckDB for workloads that don't need distributed compute.

## Tech Stack

- **Language**: Java (JDK 21, sealed classes, records, pattern matching)
- **Build**: Maven 3.9+
- **Runtime**: DuckDB 1.5.2.0 (via JDBC), Spark Connect 4.1.1
- **gRPC**: protobuf 4.33.0, gRPC 1.76.0
- **Arrow**: 18.3.0 (zero-copy IPC streaming)
- **Testing**: JUnit Jupiter 5.10.0, AssertJ 3.27.7 (integration); pytest + PySpark (differential)

## Agent Context Loading Guide

Before acting on any task, read `CLAUDE.md` (this file). Then, based on your role, read the files below:

| If you are… | Read these files |
|-------------|------------------|
| **Architect** | `docs/context/architecture.md`, `docs/context/dependencies.md` |
| **Coder** | `docs/context/architecture.md`, `docs/context/coding-standards.md`, `docs/context/lessons-and-gotchas.md` |
| **Diagnostician** | `docs/context/lessons-and-gotchas.md`, `docs/context/architecture.md`, `docs/context/build-and-commands.md` |
| **Reviewer** | `docs/context/architecture.md`, `docs/context/coding-standards.md`, `docs/context/lessons-and-gotchas.md` |
| **Perf engineer** | `docs/context/architecture.md`, `docs/context/build-and-commands.md` |

After reading the files above, also read `tasks/lessons.md` if it exists — it contains in-progress lessons not yet promoted to the context files.

## Critical Non-Negotiable Rules

These cannot be bent or skipped, ever:

1. **No string manipulation on SQL.** Build the AST; `SQLGenerator` emits the SQL string. See `docs/context/lessons-and-gotchas.md`.

2. **Dual SQL generation paths for Joins.** When modifying join SQL generation, check **both** `visitJoin()` and `generateFlatJoinChainWithMapping()`. See `docs/context/architecture.md`.

3. **toSQL() not toString().** Use `Expression::toSQL()` for SQL rendering, never `toString()`. See `docs/context/lessons-and-gotchas.md`.

4. **Spark parity is exact.** Return types, rounding, NULL semantics must match Spark exactly — not "equivalent". See `docs/context/architecture.md`.

5. **Never commit code without user review first.** Show changes, wait for explicit approval, then commit. See `docs/context/coding-standards.md`.

6. **Always clean build before testing.** Run `mvn clean package -DskipTests` before integration tests. See `docs/context/lessons-and-gotchas.md`.

## Documentation Map

| Document | Purpose |
|----------|---------|
| `docs/context/` | **Agent reference** — dense, actionable project rules (what you're directed to above) |
| `docs/architect/` | **Deep design docs** — detailed architecture decisions, 800+ line specs, research notes |
| `docs/dev_journal/` | **Milestone reports** — implementation history (M1, M2, …, M87, etc.) |
| `docs/PROJECT_VISION.md` | **Business context** — why Thunderduck exists, post-Big Data economics |
| `SUPPORTED_OPERATIONS.md` | **Feature matrix** — what DataFrame ops / functions are supported |
| `FUNCTION_COVERAGE.md` | **Function-by-function status** — which Spark functions are implemented |

## Key Pointers

- **Project Vision**: [docs/PROJECT_VISION.md](docs/PROJECT_VISION.md)
- **Spark Compat Extension**: [docs/architect/SPARK_COMPAT_EXTENSION.md](docs/architect/SPARK_COMPAT_EXTENSION.md)
- **Protobuf & Arrow Config**: [docs/architect/PROTOBUF_AND_ARROW_CONFIGURATION.md](docs/architect/PROTOBUF_AND_ARROW_CONFIGURATION.md)
- **Supported Operations**: [docs/SUPPORTED_OPERATIONS.md](docs/SUPPORTED_OPERATIONS.md)
