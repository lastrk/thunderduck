# Follow-up bug report: `DESCRIBE customers` NPE on the DataFrame-plan executePlan path

**Date observed:** 2026-05-24 (afternoon, after a fresh pod cycle)
**Environment:** `thunderduck-hackathon` namespace, pod `thunderduck-6ccc45d7dc-p96k6`, kubectl context `avax-ww-staging`.
**Session:** `a2c5d6be-d1e4-40c8-9541-4ed055027d70` (timestamps 17:40:32 – 17:40:40).
**Prior reports:**
- [`2026-05-22-spark-sql-leak-and-describe-npe-bug-report.md`](2026-05-22-spark-sql-leak-and-describe-npe-bug-report.md)
- [`2026-05-24-spark-sql-followup-duplicated-cte-and-describe-analyze.md`](2026-05-24-spark-sql-followup-duplicated-cte-and-describe-analyze.md)

This is the third iteration of the same family. The two defects documented earlier today (Bug A — duplicate CTE in `Generated SQL from plan`; Bug B — `IllegalStateException` from `transformSparkSQLWithPlan` on `analyzePlan` for DESCRIBE) are both **fixed** in the build currently running. A new failure mode appeared in their place: the DataFrame-plan `executePlan` path for `DESCRIBE customers` now NPEs inside `RelationConverter` because something downstream is returning `null` for the SQL leaf.

---

## What's fixed since the 2026-05-24 morning report

### Previously Bug A — duplicate CTE — now produces well-formed SQL

The CTE+JOIN query wrapped by `.limit(100)` ran twice in this session (17:40:32 and 17:40:34). Both produced clean, well-framed SQL — single rendering, correct `WITH frequencies AS (...)` wrapper, no concatenation gap — and both executed without DuckDB errors:

```
17:40:32.277  Generated SQL from plan:
  SELECT * FROM (SELECT * FROM (
    WITH frequencies AS (SELECT account__id FROM (SELECT * FROM (SELECT * FROM customers) AS "t" WHERE (account__id IS NOT NULL)) AS _agg_source GROUP BY account__id HAVING COUNT(*) > 1)
    SELECT * FROM (SELECT * FROM (SELECT * FROM customers) AS "main" INNER JOIN (SELECT * FROM frequencies) AS "frequencies" ON (main.account__id = frequencies.account__id)) AS subquery_1 LIMIT 100
  ) AS subquery_2 LIMIT 9223372036854775807) AS subquery_3 LIMIT 100
```

No `Parser Error: syntax error at or near "SELECT"` follow-up. Bug A is gone.

### Previously Bug B — `analyzePlan` for DESCRIBE — now succeeds via LIMIT-0 probe

`analyzePlan` for `DESCRIBE customers` no longer routes through `transformSparkSQLWithPlan`. Instead it inlines the statement into a `LIMIT 0` schema probe that DuckDB can evaluate natively:

```
17:40:39.646  analyzePlan called for session: a2c5d6be-…
17:40:39.646  Schema analysis for plan type: ROOT
17:40:39.646  DIAGNOSTIC: Executing LIMIT 0 schema inference: SELECT * FROM (DESCRIBE customers) AS schema_infer LIMIT 0
17:40:39.737  Schema initialized from VectorSchemaRoot: 6 fields
17:40:39.737  Schema analysis complete: 6 fields
```

No `IllegalStateException: SparkSQLParser returned null plan`. Bug B is gone.

---

## New defect — DataFrame-plan `executePlan` for `DESCRIBE customers` NPEs

### Symptom

When the client calls `executePlan` with a DataFrame plan whose leaf is a `DESCRIBE` statement (the shape is `Root → LIMIT → OFFSET → SQL("DESCRIBE customers")` — i.e. the same `.limit(N)` wrapping that triggered earlier bugs in this family), `RelationConverter` blows up with a `NullPointerException`:

```
2026-05-24 17:40:39.936  executePlan called for session: a2c5d6be-…
2026-05-24 17:40:39.936  Plan type: ROOT
2026-05-24 17:40:39.936  Root relation type: LIMIT (hasCatalog=false)
2026-05-24 17:40:39.936  Deserializing DataFrame plan: LIMIT
2026-05-24 17:40:39.937  Converting relation type: LIMIT
2026-05-24 17:40:39.937  Converting relation type: OFFSET
2026-05-24 17:40:39.937  Converting relation type: SQL
2026-05-24 17:40:39.937  Converting SQL relation: DESCRIBE customers
2026-05-24 17:40:39.938  ERROR Plan deserialization failed
java.lang.NullPointerException: Cannot invoke "com.thunderduck.logical.LogicalPlan.setPlanId(long)" because "result" is null
    at com.thunderduck.connect.converter.RelationConverter.convert(RelationConverter.java:146)
    at com.thunderduck.connect.converter.RelationConverter.convertOffset(RelationConverter.java:1790)
    at com.thunderduck.connect.converter.RelationConverter.convertInternal(RelationConverter.java:197)
    at com.thunderduck.connect.converter.RelationConverter.convert(RelationConverter.java:141)
    at com.thunderduck.connect.converter.RelationConverter.convertLimit(RelationConverter.java:1297)
    at com.thunderduck.connect.converter.RelationConverter.convertInternal(RelationConverter.java:171)
    at com.thunderduck.connect.converter.RelationConverter.convert(RelationConverter.java:141)
    at com.thunderduck.connect.converter.PlanConverter.convertRelation(PlanConverter.java:103)
    at com.thunderduck.connect.converter.PlanConverter.convert(PlanConverter.java:89)
    at com.thunderduck.connect.service.SparkConnectServiceImpl.executePlan(SparkConnectServiceImpl.java:374)
    …
```

The session aborts; the client sees a gRPC error.

### Root cause (inferred from the stack)

The exception message is the tell: `Cannot invoke "...LogicalPlan.setPlanId(long)" because "result" is null`. The `setPlanId` call is on the `result` of `convertInternal(...)` inside `RelationConverter.convert(Relation):141-146`:

The flow is:

1. `convertLimit` at `:1297` calls `convert(child)` on the OFFSET relation.
2. `convert(:141)` dispatches via `convertInternal(:171)` → `convertOffset(:1790)`.
3. `convertOffset` calls `convert(child)` on the SQL relation.
4. `convert(:146)` dispatches via `convertInternal(:197)` → `convertSQL` (in the previous report this was at `:2456`, though the patched build may have moved it).
5. **`convertSQL("DESCRIBE customers")` returns `null`.**
6. `convert(:146)` then does `result.setPlanId(...)` on that null → NPE.

This is consistent with the fix-for-Bug-B story: when `analyzePlan` was taught to handle DESCRIBE without going through the parser, the symmetrical change in `convertSQL` probably went "if SparkSQLParser can't model this as a LogicalPlan, return null and let the caller handle it." The caller doesn't handle it.

### Why the prior DESCRIBE-via-executePlan worked but this one fails

The very same session also called `executePlan` with `DESCRIBE customers` 654 ms earlier — and that one succeeded:

```
17:40:39.282  executePlan called for session: a2c5d6be-…
17:40:39.282  Plan type: COMMAND
17:40:39.282  Received SQL via deprecated SqlCommand.sql field: DESCRIBE customers
17:40:39.282  Executing SQL: DESCRIBE customers
17:40:39.439  6 rows, 1352 bytes
17:40:39.440  Query timing: duckdb_execute=154.5ms, result_stream=2.4ms, total=157.0ms (1 batches, 6 rows)
```

That request had `Plan type: COMMAND` (legacy `SqlCommand.sql` field) and went through `executeSQLStreaming` directly without ever entering `RelationConverter`. The failing request had `Plan type: ROOT` with `Root relation type: LIMIT` — a fully-built DataFrame plan tree — so it went through `PlanConverter.convertRelation → RelationConverter.convertLimit → convertOffset → convertSQL`, where the new null-return tripped the NPE.

PySpark issues one or the other depending on which API the user called: `spark.sql("DESCRIBE customers").show()` goes via the legacy command path (works); `spark.sql("DESCRIBE customers").collect()` and `spark.sql("DESCRIBE customers").toPandas()` build a DataFrame plan and send it as ROOT/LIMIT (fails).

### Three-way summary of where DESCRIBE currently stands

| Code path | Endpoint | Trigger | Result |
|---|---|---|---|
| Legacy command | `executePlan`, `SqlCommand.sql` | `spark.sql("DESCRIBE customers").show()` | **OK** — 6 rows in 158 ms (DuckDB executes natively) |
| Schema probe | `analyzePlan`, `LIMIT 0` probe | PySpark schema inspection | **OK** — 6 fields returned |
| DataFrame plan | `executePlan`, `Root → LIMIT → OFFSET → SQL` | `.collect()` / `.toPandas()` on the DataFrame from `spark.sql("DESCRIBE …")` | **FAIL** — NPE in `RelationConverter.convert:146` |

Only the third path is broken now. It's the path the typical notebook usage hits.

### Reproducer

```python
# Pre-req: temp view 'customers' over the Delta table
spark.sql("""
    SELECT *
    FROM read_files('s3://nu-spark-metapod-ephemeral-co-prod/xeA790_sQOKgXQxn_YqoYA', format=>'delta')
""").createOrReplaceTempView("customers")

# Works (legacy command path):
spark.sql("DESCRIBE customers").show()

# Fails (DataFrame plan path — NPE inside RelationConverter):
spark.sql("DESCRIBE customers").collect()
# or
spark.sql("DESCRIBE customers").toPandas()
```

The shape of the failing plan in the log is `Root → LIMIT → OFFSET → SQL`. `LIMIT/OFFSET` are PySpark's automatic enclosing — the Python client side wraps the DataFrame in implicit limit/offset markers as part of `collect()`/`toPandas()`. So any non-`.show()` materialization will hit this path.

### Suggested fix direction (to verify, not prescriptive)

The minimum-surface fix is in **`convertSQL`** (previously `RelationConverter.java:2456`): when `SparkSQLParser.parse(...)` returns `null` for a DESCRIBE/SHOW/EXPLAIN, instead of returning `null` outright, wrap the raw statement as a pass-through `SQLRelation` whose `toSQL` renders to `<original-statement>` so the surrounding `Limit`/`Offset` wrappers compose correctly. The wrapping `Limit.toSQL` produces `SELECT * FROM (<child>) AS subquery_N LIMIT …`, which is exactly the shape the `analyzePlan` probe is already using successfully (`SELECT * FROM (DESCRIBE customers) AS schema_infer LIMIT 0`). DuckDB accepts `SELECT * FROM (DESCRIBE customers) AS s LIMIT 100` natively, so no further codegen changes are needed at the Limit/Offset layer.

Alternative: at `convert(:141-146)`, guard the `result.setPlanId(...)` call against a null result — but that would only paper over the symptom; the caller of `convert` further up (`convertOffset`, `convertLimit`) needs *something* to wrap.

Either way, the principle from the prior report still applies: **`SparkSQLParser.parse` should not return `null` for statements that downstream code is required to consume**. Returning a sentinel `PassThroughSQL`/`DescribeTable` LogicalPlan is cleaner than asking every caller to handle `null`.

### Files to inspect

- `connect-server/src/main/java/com/thunderduck/connect/converter/RelationConverter.java`:
  - `convert(Relation)` around line 141-146 (where the NPE happens — `result.setPlanId(planId)` on a null result).
  - `convertOffset` at `:1790`.
  - `convertLimit` at `:1297`.
  - `convertSQL` (was at `:2456` — line may have moved with the recent fix).
- `core/src/main/java/com/thunderduck/logical/SQLRelation.java` — its `toSQL` is well-suited to be the pass-through for DESCRIBE; if `convertSQL` already wraps in `SQLRelation`, the parser-null branch can do the same.
- Wherever `SparkSQLParser.parse(...)` returns `null` — that's the root of the contract mismatch.

---

## Full request timeline for the session (for context)

```
17:40:30.…  CREATE_DATAFRAME_VIEW                                                                 OK   temp view 'customers' (Delta s3://…/xeA790_sQOKgXQxn_YqoYA)
17:40:32.277  executePlan  Root → LIMIT → OFFSET → SQL  (WITH … LIMIT 100)                        OK   Generated SQL well-formed (Bug A fixed)
17:40:34.919  executePlan  Root → LIMIT → OFFSET → SQL  (WITH … LIMIT 100, OFFSET 100)            OK   Same, with OFFSET
17:40:34.926  Streamed 0 rows                                                                     OK
17:40:39.282  executePlan  COMMAND  SqlCommand.sql = "DESCRIBE customers"                         OK   DuckDB native, 6 rows, 158 ms
17:40:39.646  analyzePlan  Root  (LIMIT-0 schema probe over DESCRIBE customers)                   OK   6 fields (Bug B fixed)
17:40:39.936  executePlan  Root → LIMIT → OFFSET → SQL("DESCRIBE customers")                      FAIL NPE at RelationConverter.convert:146 (this report)
```

---

## How to fetch the raw evidence yourself

```bash
kubectl config use-context avax-ww-staging
POD=$(kubectl get pods -n thunderduck-hackathon -l app=thunderduck -o jsonpath='{.items[0].metadata.name}')
kubectl logs -n thunderduck-hackathon "$POD" > /tmp/td-logs.txt

# The NPE on the DataFrame-plan DESCRIBE path
grep -n "setPlanId" /tmp/td-logs.txt
grep -nB2 "Plan deserialization failed" /tmp/td-logs.txt

# Confirm Bug A no longer reproduces
grep -n "Generated SQL from plan:" /tmp/td-logs.txt
grep -n 'Parser Error: syntax error at or near "SELECT"' /tmp/td-logs.txt   # should now return nothing

# Confirm Bug B no longer reproduces
grep -n "SparkSQLParser returned null plan" /tmp/td-logs.txt                 # should now return nothing
grep -n "DIAGNOSTIC: Executing LIMIT 0 schema inference" /tmp/td-logs.txt    # the new working schema probe
```

Pod name rolls over on each restart; use `kubectl get pods -n thunderduck-hackathon -l app=thunderduck` to find the current one.
