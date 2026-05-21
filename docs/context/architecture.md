# Architecture Reference

## SQL Generation Architecture Principles

These are non-negotiable constraints governing all SQL generation and type handling:

1. **All SQL and expression snippets MUST be parsed into a typed AST.** No string manipulation on SQL text.
2. **Zero pre/post-processing of SQL strings.** All transformations happen on the AST.
3. **SparkSQL data flow**: Spark SQL string → ANTLR parse tree → Thunderduck expression tree → `SQLGenerator.generate()` → SQL string for DuckDB.
4. **DataFrame data flow**: Spark Connect protobuf → Thunderduck expression tree → `SQLGenerator.generate()` → SQL string for DuckDB.
5. **Relaxed mode**: Best performance mapping to vanilla DuckDB constructs producing value-equivalent results (type equivalence not required).
6. **Strict mode**: Match Apache Spark exactly via (a) CASTs at top-level SELECT projection, or (b) DuckDB extension functions. No casts on intermediate values.
7. **Minimal result-set adjustments**: No or minimal type/nullability adjustments when retrieving streaming results in strict mode.
8. **Zero result copying**: Strict mode achieves 100% type matching at SQL generation time using extension functions + AS aliases. No Arrow vector copying or rewriting.

**Implementation status**: DataFrame path no longer calls `preprocessSQL()`. Extension functions emit `AS` aliases for correct column naming. `SchemaCorrectedBatchIterator` removed. Schema analysis uses `plan.inferSchema()` directly. SparkSQL parser fully implemented (ANTLR4, schema-aware resolution via `SparkSQLParser`). Dead code deletion complete.

## Key Classes and Their Responsibilities

| Layer | Class | Responsibility |
|-------|-------|---------------|
| **Service** | `SparkConnectServiceImpl` | gRPC service: receives Spark Connect requests, dispatches to converter/parser, executes on DuckDB |
| **Service** | `SessionManager` | Manages user sessions and their DuckDB connections |
| **Converter** | `PlanConverter` | Entry point for protobuf plan deserialization, wraps RelationConverter + ExpressionConverter |
| **Converter** | `RelationConverter` | Converts Spark Connect protobuf to logical plan nodes |
| **Converter** | `ExpressionConverter` | Converts Spark expression protos to Expression AST |
| **Parser** | `SparkSQLParser` | ANTLR4-based Spark SQL parser (raw SQL path entry point) |
| **Parser** | `SparkSQLAstBuilder` | ANTLR visitor that builds LogicalPlan + Expression nodes from parse tree |
| **Logical** | `LogicalPlan` (sealed) | Abstract sealed base — closed set of plan node types enables exhaustive pattern matching |
| **Logical** | `Aggregate`, `Join`, `Filter`, `Project`, etc. | Logical plan nodes with `toSQL(SQLGenerator)` and `inferSchema()` |
| **Expression** | `Expression` (interface) | Interface with `toSQL()`, `dataType()`, `toString()` — 30+ implementations |
| **Generator** | `SQLGenerator` | Visits logical plan tree via sealed-class switch, generates DuckDB SQL |
| **Runtime** | `DuckDBRuntime` | Manages DuckDB connections, extension loading |
| **Runtime** | `SparkCompatMode` | Strict/relaxed mode detection |
| **Functions** | `FunctionRegistry` | Maps Spark function names to DuckDB equivalents |
| **Types** | `TypeInferenceEngine` | Resolves expression types, aggregate return types |
| **Schema** | `SchemaInferrer` | Infers schema from DuckDB via DESCRIBE queries when plan-level inference unavailable |

## Dual SQL Generation Paths (CRITICAL)

Aggregate SQL generation is unified: `Aggregate.toSQL()` delegates to `generator.generate(this)`, so there is a single canonical path through `SQLGenerator.visitAggregate()`. Joins still have two paths:

| Component | Path 1 | Path 2 | Status |
|-----------|--------|--------|--------|
| **Aggregate** | `Aggregate.toSQL()` → `generator.generate(this)` | `SQLGenerator.visitAggregate()` | **Unified** — single canonical path |
| **Join** | `visitJoin()` | `generateFlatJoinChainWithMapping()` | Two paths — chain optimizer breaks at SEMI/ANTI joins |

**Rule**: For joins, when modifying SQL generation, check **both** `visitJoin()` and `generateFlatJoinChainWithMapping()`.

**Note**: `Join.toSQL()` exists but is dead code — `SQLGenerator.visit()` dispatches Join directly to `visitJoin()`, unlike `Aggregate.toSQL()` which delegates to the generator.

## Expression Hierarchy (key types, 30+ implementations total)

```
Expression (interface: toSQL(), dataType(), toString())
  +-- FunctionCall         # func(args...) -- uses FunctionRegistry for translation
  +-- BinaryExpression     # left OP right
  +-- UnaryExpression      # OP operand
  +-- CastExpression       # CAST(expr AS type)
  +-- CaseWhenExpression   # CASE WHEN ... THEN ... END
  +-- WindowFunction       # window/analytic functions (ROW_NUMBER, RANK, etc.)
  +-- Literal              # constant values
  +-- UnresolvedColumn     # unresolved column references (pre-resolution)
  +-- ColumnReference      # resolved column with type info and qualifier
  +-- AliasExpression      # expr AS alias
  +-- SubqueryExpression   # abstract base for ScalarSubquery, ExistsSubquery, InSubquery
  +-- LambdaExpression     # lambda expressions for array HOFs (transform, filter, etc.)
  +-- RawSQLExpression     # raw SQL passthrough from Spark's expr()
  +-- Aggregate.AggregateExpression  # AGG(arg) or composite (rawExpression)
```

## Code Paths

Both paths now go through full logical planning:
- **Raw SQL**: Spark SQL string → `SparkSQLParser` (ANTLR4) → `SparkSQLAstBuilder` → LogicalPlan → `SQLGenerator.generate()` → DuckDB SQL
- **DataFrame API**: Spark Connect protobuf → `PlanConverter` → `RelationConverter` → LogicalPlan → `SQLGenerator.generate()` → DuckDB SQL

Both paths have full type awareness via `plan.inferSchema()` and `TypeInferenceEngine`.

**Implication**: Type inference and SQL rewriting fixes affect **both** raw SQL and DataFrame queries.

## Spark Parity Requirements

**Critical Rule**: Thunderduck must match Spark EXACTLY, not just produce equivalent results.

- **Return types**: If Spark returns DOUBLE, Thunderduck must return DOUBLE (not BIGINT)
- **Rounding conventions**: Must match Spark's rounding behavior
- **Type coercion**: Implicit casts must follow Spark's rules
- **NULL handling**: Must match Spark's null propagation

Differential tests must validate: same row count, same column names, **same column types**, same values (with epsilon for floats), same null handling, same sort order (ties are non-deterministic per SQL standard).

**Goal**: Drop-in replacement for Spark, not "Spark-like" behavior.
