# 011 — Query-Translation Diagnostics Architecture

> **Status**: design finalized after two iteration rounds with the user. All 8 open questions resolved inline. Ready to implement.

## Executive summary

A new opt-in `com.thunderduck.diag` package in the `connect-server` module (plus a 2-class SPI hook in `core` so `SQLGenerator` can push the Join-path enum without a reverse dependency). Activation is layered: per-call gRPC tag (`spark.addTag("thdck.diag=on")`) overrides session conf (`spark.conf.set("spark.thunderduck.diag.enabled", "true")`) overrides startup (`--diag` / env / sysprop). Default off.

Output is one pretty-printed JSON file per query at `./thunderduck_diag/<sessionId>/<timestamp>-<opId>.json`, plus one INFO summary line on a dedicated `com.thunderduck.diag` logger. The captured record centers on the generated DuckDB SQL string, the per-TableScan input schemas, and infrastructure metadata (timings, errors, compat mode); the raw SparkSQL string is included only when the entry point was `spark.sql(...)`. Protobuf bytes, proto TextFormat, LogicalPlan pretty-print, and DataFrame-API code-gen are all **explicitly out of scope** — earlier iterations considered them and the user dropped them.

Seven integration touch-sites; zero-cost when off (single `null` check per recorder call).

---

## Domain constraints

- A Spark Connect server cannot stop the world to attach a debugger; failures must be reconstructable from a server-side artifact alone.
- A vanilla PySpark / Scala client cannot be modified; activation must use only API surfaces the stock client already calls.
- A single misbehaving query may pin a session; per-query records must be flushed eagerly, never batched across queries.
- A successful query is dramatically more common than a failure; the "off" path must impose at most one volatile read per request.
- Two parallel front ends (`PlanConverter` for protobuf, `SparkSQLParser` for raw SQL) and two SQL-generation sub-paths for `Join` (`visitJoin` vs `generateFlatJoinChainWithMapping`) both terminate in `SQLGenerator.generate(plan)`. The diag must be uniform across all four.
- The DuckDB extension and its strict/relaxed mode are process-global (`SparkCompatMode`), set once at boot — recorded once per diagnostic record from the static singleton.

## Design choices

- **Capture-by-context-object.** A single `DiagnosticContext` is constructed at the gRPC entry point, threaded through plan-conversion and SQL-generation, and flushed in `finally`.
- **Zero-cost when off.** `DiagnosticContext` is `null` everywhere except the entry point that opted in. Every recorder call site is `if (ctx != null) ctx.record...(...)`.
- **Records + sealed enums for the captured shape.** Each artifact is an immutable Java `record`. Jackson is already in the dependency tree.
- **Per-call override beats session conf beats startup flag.**
- **Output: JSONL + one log line.** JSON for machine consumption; one log line on a dedicated logger for ops visibility.

---

## 1. Module boundary

```
connect-server/src/main/java/com/thunderduck/diag/
  DiagnosticManager.java          # process singleton: resolves config precedence, owns file writer
  DiagnosticContext.java          # per-request, AutoCloseable
  DiagnosticConfig.java           # record: enabled, sampleN, maxRecords, jsonDir, redactPaths
  DiagnosticRecord.java           # top-level JSON shape
  GeneratedSQL.java               # record: duckdbSql + joinPath
  TableScanSnapshot.java          # record: source, format, options, schemaPretty, origin
  Timings.java                    # record: 7 millis fields
  DiagErrors.java                 # record: list of (phase, exceptionClass, message, stackHead)
  DiagnosticFileWriter.java       # JSONL writer; per-session cap
  DiagBridgeSink.java             # implements core SPI DiagSink
  DiagTagParser.java              # parses thdck.<key>=<value> per-call tags
```

```
core/src/main/java/com/thunderduck/diag/
  DiagSink.java                   # SPI: recordJoinPath, recordCompatMode, recordTableScan, NOOP impl
  DiagSinks.java                  # ThreadLocal<DiagSink>; set by DiagnosticContext.open, cleared in finally
```

`core` cannot depend on `connect-server`. `SQLGenerator` (in `core`) and `SparkSQLAstBuilder` (in `core`) call `DiagSinks.current()` to push records without taking a `connect-server` dependency.

### Integration touch-sites (7 files)

| # | File | Change |
|---|------|--------|
| 1 | `connect-server/src/main/java/com/thunderduck/connect/server/SparkConnectServer.java` | Parse `--diag*` CLI flags / sysprops / env vars; initialize `DiagnosticManager` before the service is constructed. Mirror the `--strict` pattern (~line 168–212). |
| 2 | `connect-server/src/main/java/com/thunderduck/connect/service/SparkConnectServiceImpl.java` | `executePlan()`: `try (var diag = DiagnosticManager.openIfEnabled(session, request))` wraps the entire body. On the SparkSQL branch (~line 215), `diag.recordSparkSqlInput(sql)`. On every branch, `diag.recordGeneratedSql(sql)` (~line 359). `finally` block captures any thrown exception via `diag.recordError(phase, e)`. `config()` (~line 915) gains a `case SET:` arm that delegates to `Session.setConfig` **only for keys starting with `spark.thunderduck.*`** (Q1). |
| 3 | `connect-server/src/main/java/com/thunderduck/connect/session/Session.java` | Add `AtomicBoolean diagEnabled`; `setConfig` listener flips it when key starts with `spark.thunderduck.diag.`. |
| 4 | `connect-server/src/main/java/com/thunderduck/connect/converter/RelationConverter.java` | At each `new TableScan(...)` site (~lines 237, 306, 330), `ctx.recordTableScan(scan, origin)`. Thread the context via a new nullable constructor arg. |
| 5 | `connect-server/src/main/java/com/thunderduck/connect/converter/PlanConverter.java` | Forward the `DiagnosticContext` to `RelationConverter` (one new ctor overload; existing call sites unchanged). |
| 6 | `core/src/main/java/com/thunderduck/parser/SparkSQLAstBuilder.java` (and `SparkSQLParser.java`) | At each `TableScan` materialization, `DiagSinks.current().recordTableScan(...)`. |
| 7 | `core/src/main/java/com/thunderduck/generator/SQLGenerator.java` | Inside `visitJoin` (~line 2690) and `generateFlatJoinChainWithMapping` (~line 520), `DiagSinks.current().recordJoinPath(JoinPath.SINGLE / FLAT_CHAIN)`. At top of `generate()` (~line 73), `DiagSinks.current().recordCompatMode(SparkCompatMode.isStrictMode(), SparkCompatMode.isExtensionLoaded())`. Transition rule: `NONE → SINGLE`, `NONE → FLAT_CHAIN`, anything-else → `MIXED`. |

---

## 2. Activation flag model

Precedence (high → low):

1. **Per-call gRPC tag** — `spark.addTag("thdck.diag=on")` (Scala) or `sc.setLocalProperty("spark.job.tags", "thdck.diag=on")` (PySpark). Tag format is `thdck.<key>=<value>[,<key>=<value>...]` (Q3). The value `off` opts out even when session conf is on.
2. **Session conf** — `spark.conf.set("spark.thunderduck.diag.enabled", "true")`. Requires teaching `SparkConnectServiceImpl.config()` to honor `SET` for `spark.thunderduck.*` keys (Q1). All other SET keys keep today's silent fall-through.
3. **Startup** — `--diag`, `--diag-dir <path>`, `--diag-sample <N>`, `--diag-max <N>`, `--diag-redact-paths`; env `THUNDERDUCK_DIAG=1` etc.; sysprop `-Dthunderduck.diag.enabled=true` etc. Default: **off**.

`analyzePlan` calls do **not** produce records in v1 (Q4) — only `executePlan` does.

---

## 3. Lifecycle

```
SparkConnectServer.main()
  └── DiagnosticManager.initialize(DiagnosticConfig.fromEnv())       // process singleton

SessionManager.startExecution(sessionId)
  └── Session.diagEnabled = AtomicBoolean(false)                      // default

Session.setConfig("spark.thunderduck.diag.enabled","true")
  └── listener flips AtomicBoolean true

SparkConnectServiceImpl.executePlan(request)
  ├── session = sessionManager.startExecution(sessionId, ctx)
  ├── try (DiagnosticContext diag = DiagnosticManager.openIfEnabled(session, request)) {
  │     if (diag != null) DiagSinks.set(diag.asSink());                // wires SQLGenerator + parser
  │     try {
  │       if (sparkSqlPath) diag?.recordSparkSqlInput(sql);
  │       LogicalPlan plan = converter.convert(...);
  │       String sql = sqlGenerator.generate(plan);                    // generator pushes joinPath/compat via DiagSinks
  │       diag?.recordGeneratedSql(sql);
  │       execute...
  │       diag?.recordResultMeta(rows, cols);
  │     } catch (Exception e) {
  │       diag?.recordError(phase, e);
  │       throw;
  │     } finally {
  │       DiagSinks.clear();
  │     }
  │   }   // diag.close() — builds DiagnosticRecord, flushes JSONL, emits log line
  └── sessionManager.completeExecution(sessionId)
```

**Ownership**: `DiagnosticManager` is a process singleton owned by `SparkConnectServer`. `DiagnosticContext` is request-scoped, single-owner, `AutoCloseable`. `DiagSinks.current()` is a `ThreadLocal<DiagSink>` that returns `DiagSink.NOOP` when no context is set. Cleared in `finally`.

---

## 4. Data model

```java
public record DiagnosticRecord(
    String sessionId,
    String operationId,                      // client-supplied if present; else local UUID (Q7)
    Instant startedAt,
    String compatMode,                       // "STRICT" | "RELAXED" — read at close() from singleton (Q8)
    boolean extensionLoaded,
    String sparkSqlInput,                    // nullable; non-null only on the SparkSQL entry point
    GeneratedSQL generatedSql,
    List<TableScanSnapshot> tableScans,
    Timings timings,
    long resultRowCount,
    int resultColumnCount,
    DiagErrors errors                        // empty list on success
) {}

public record GeneratedSQL(String duckdbSql, JoinPath joinPath) {}

public enum JoinPath { NONE, SINGLE, FLAT_CHAIN, MIXED }
//   MIXED = both visitJoin and generateFlatJoinChainWithMapping fired in one query
//           (e.g. semi/anti in the middle of a chain breaks the optimizer)

public record TableScanSnapshot(
    String source,                           // path or table name
    String format,                           // TableScan.TableFormat enum name
    Map<String, String> options,
    String schemaPretty,                     // StructType.toString-ish, multi-line
    Origin origin                            // see schema-capture rule (Q5)
) {
    public enum Origin { PLAN_PROVIDED, DESCRIBE_INFERRED, DELTA_METADATA, UNKNOWN }
}

public record Timings(
    double sqlParseMs, double planConvertMs, double sqlGenerateMs,
    double schemaResolveMs, double duckdbExecuteMs, double resultStreamMs,
    double totalMs
) {
    public static Timings fromQueryTimingStats(QueryTimingStats s) { ... }    // reuse existing
}

public record DiagErrors(List<DiagError> errors) {
    public record DiagError(String phase, String exceptionClass, String message, String stackHead) {}
}
```

**Schema capture rule (Q5)**: `schemaPretty` is populated lazily. When the planner already cached a schema (via `plan.inferSchema()` or the existing parquet/delta inference path), it's reused and tagged `PLAN_PROVIDED`. Only when the planner's schema is `null` (rare TABLE reads with no upstream schema) does the diag layer issue a `DESCRIBE` round-trip; that tag is `DESCRIBE_INFERRED`. Delta-metadata-resolved schemas keep their `DELTA_METADATA` tag.

`DiagnosticContext` is the only mutable type — it accumulates fields during the request and assembles a final immutable `DiagnosticRecord` at `close()`. The narrow `core`-level SPI:

```java
public interface DiagSink {
    void recordJoinPath(JoinPath path);
    void recordCompatMode(boolean strict, boolean extensionLoaded);
    void recordTableScan(String source, String format, Map<String,String> options,
                         String schemaPretty, TableScanSnapshot.Origin origin);
    DiagSink NOOP = new DiagSink() { /* no-ops */ };
}
```

---

## 5. Output channel

One **pretty-printed JSON file per query** (Q6):

```
${diag.dir}/${sessionId}/${yyyyMMdd-HHmmssZ}-${opId}.json
```

`diag.dir` defaults to `./thunderduck_diag/` (Q2), overridable via `--diag-dir`, env `THUNDERDUCK_DIAG_DIR`, sysprop `thunderduck.diag.dir`. Add `thunderduck_diag/` to `.gitignore` and to the project's existing log-cleanup scripts.

Per-session cap defaults to 1000 records (`--diag-max`); overflow emits a single WARN and silently drops further records. Whole session subdirectories are reaped on `Session.cleanup()`. No automatic daily rotation — operators handle that with logrotate / `find -mtime`.

One INFO line per query on logger `com.thunderduck.diag`:

```
diag captured: session=<id> op=<id> joinPath=FLAT_CHAIN total=42.1ms scans=3 -> /path/to/file.json
```

The existing `logger.info("Generated SQL from plan: {}", generatedSQL)` (`SparkConnectServiceImpl.java:359`) and friends are **kept as-is** — the diag layer is additive.

---

## 6. Configuration surface

### CLI

```
java -jar connect-server.jar [port] [sessionTimeoutMs]
   [--diag]                          # enable for all queries
   [--diag-dir <path>]               # default ./thunderduck_diag
   [--diag-sample <N>]               # capture 1 in N queries; default 1
   [--diag-max <N>]                  # per-session cap; default 1000
   [--diag-redact-paths]             # replace TableScan source paths with sha256(path)
```

### Environment

```
THUNDERDUCK_DIAG=1
THUNDERDUCK_DIAG_DIR=/var/log/thunderduck/diag
THUNDERDUCK_DIAG_SAMPLE=1
THUNDERDUCK_DIAG_MAX=1000
THUNDERDUCK_DIAG_REDACT_PATHS=0
```

### System properties

```
-Dthunderduck.diag.enabled=true
-Dthunderduck.diag.dir=/var/log/thunderduck/diag
-Dthunderduck.diag.sample=1
-Dthunderduck.diag.max=1000
-Dthunderduck.diag.redactPaths=false
```

### Session conf

```
spark.thunderduck.diag.enabled         # true|false
spark.thunderduck.diag.sample          # integer; overrides startup if set
```

### Per-call tags

```
spark.addTag("thdck.diag=on")                              # Scala
sc.setLocalProperty("spark.job.tags", "thdck.diag=on")     # PySpark
```

Multi-value form: `thdck.diag=on,sample=10`. The value `off` opts a single call out even if session conf is on.

### Logback level

`com.thunderduck.diag` logger is INFO by default.

---

## 7. Test plan

### Java unit tests under `tests/src/test/java/com/thunderduck/diag/`

| Test class | What it verifies |
|---|---|
| `DiagnosticConfigTest` | env / sysprop / CLI precedence; default-off; malformed values rejected. |
| `DiagnosticRecordSerializationTest` | Jackson pretty-print round-trip; non-ASCII safe; nullable `sparkSqlInput` serializes correctly. |
| `JoinPathRecordingTest` | single join → SINGLE; 3-way join → FLAT_CHAIN; semi/anti in the middle → MIXED. |
| `DiagSinksThreadLocalTest` | symmetric set/clear; clear runs even on exception; concurrent threads see independent sinks. |
| `DiagnosticFileWriterTest` | one query → one JSONL file; per-session cap enforced; overflow emits a single WARN. |
| `TableScanSnapshotTest` | PARQUET / DELTA / TABLE serialize with the correct `Origin` enum. |
| `DiagTagParserTest` | `thdck.diag=on`, `thdck.diag=off`, multi-key `thdck.diag=on,sample=10`, malformed tags ignored. |

### Python integration smoke tests under `tests/integration/diagnostics/`

| Test | Activation path | What it asserts |
|---|---|---|
| `test_diag_startup_flag` | `--diag` on server startup | every query produces a JSON file; record contains `generated_sql.duckdb_sql`, `table_scans`, `timings`. |
| `test_diag_session_conf` | `spark.conf.set("spark.thunderduck.diag.enabled", "true")` | first query after the `set` is captured; queries before are not. |
| `test_diag_per_call_tag` | `spark.addTag("thdck.diag=on")` | only the tagged query is captured. |
| `test_diag_tpch_q7` | session conf | record contains 6 `table_scans`, `joinPath == "FLAT_CHAIN"`, `compatMode` matches the server build. |
| `test_diag_error_capture` | session conf, then `spark.sql("SELECT bogus_fn(1)")` | record's `errors` array has `phase = "duckdb_execute"` and the DuckDB error message. |
| `test_diag_off_is_zero_overhead` | no flag set | no files appear under `diag.dir`; baseline TPC-H Q1 latency within 1% of a non-diag baseline. |

---

## 8. Migration risk / blast radius

| File | Risk | Mitigation |
|---|---|---|
| `SparkConnectServer.main` | New args break CLI parsing if positional precedence shifts | Mirror the `--strict` pattern (named flags filtered before parsing positional args). |
| `SparkConnectServiceImpl.executePlan` | Three branches with the new try-with-resources — easy to leak the thread-local | Single `try (var diag = ...)` wraps the whole method body; `DiagSinks.clear()` in the inner `finally`. |
| `SparkConnectServiceImpl.config` | Adding `case SET:` is a behavior change | Arm only handles `spark.thunderduck.*` keys; all other keys preserve current fall-through. |
| `RelationConverter` + `PlanConverter` ctor | New ctor arg propagates to call sites | Add overloaded constructor that defaults `DiagnosticContext` to null; current call sites unchanged. |
| `SQLGenerator` (in `core`) | Recording inside `visitJoin` / `generateFlatJoinChainWithMapping` could change behavior if the call throws | `DiagSinks.current()` returns `DiagSink.NOOP` when no context is set; the noop methods are empty. |
| `Session.setConfig` | New listener for `spark.thunderduck.diag.*` keys | Single `if (key.startsWith("spark.thunderduck.diag."))` branch. |
| `core/.../diag/DiagSinks` | New `ThreadLocal` in `core` | Tested for symmetric set/clear; cleared in `finally` block in `SparkConnectServiceImpl`. |

### Footguns

1. **Diag-on in CI.** If `THUNDERDUCK_DIAG=1` slips into a CI workflow, the test suite grows by tens of MB of JSON. Mitigation: default JSON dir is `.gitignore`d; document loudly.
2. **PII in `TableScan.source`.** Customer paths may be sensitive. Mitigation: `--diag-redact-paths` replaces source paths with `sha256(path)` (length-preserving); off by default.
3. **Diag enabled but disk full.** `DiagnosticFileWriter` catches `IOException`, logs WARN once per session, degrades to log-only mode for that session.
4. **`DiagSinks` thread-local leak.** A bug that fails to clear leaves a stale sink on the gRPC worker thread; the next request inherits it. Mitigation: `executePlan` uses try-with-resources on a `DiagSink.Scope` wrapper that handles the clear regardless of how the body exits.
5. **`SQLGenerator` is called recursively** (subquery contexts). Multiple recursive entries must not double-record `joinPath`. Mitigation: `DiagnosticContext.recordJoinPath` uses the transition rule (`NONE → SINGLE`, `NONE → FLAT_CHAIN`, anything-else → `MIXED`).

---

## 9. Non-goals / future

- **No client-side bundle.** Diag records are not returned over gRPC. (Would require a Spark Connect protocol extension; explicitly out of scope.)
- **No UI.** Reading JSON with `jq` is the only intended consumer.
- **No live streaming.** Diag is per-query, not per-batch. Per-batch Arrow vector contents are not captured.
- **No query replay.** No protobuf bytes captured; replay isn't a goal of v1.
- **No automatic diffing across runs.** Records are diff-able by design (deterministic strings), but no built-in differ.
- **No PII redaction beyond paths.** Literal values inside `Filter` / `Project` expressions are captured verbatim. If customers need broader redaction, that's a follow-up.
- **No remote sink.** No HTTP/syslog/Kafka destination. Files only.
- **No Aggregate / Project path discrimination.** Today only `Join` has dual paths (per CLAUDE.md). If new dual paths emerge, they get added to `JoinPath` (renamed `PathChoice`) or a parallel enum.
- **No protobuf field for activation.** No magic SQL comment, no sentinel DataFrame node. Tags + conf are sufficient.
- **No `LogicalPlan` pretty-print, no proto TextFormat, no DataFrame-API code-gen.** The generated SQL is the canonical artifact; downstream tooling that wants the LogicalPlan can read the existing `logger.debug("Converting relation type: ...")` log lines.
- **No `analyzePlan` records.** Only `executePlan` produces records in v1.
- **No sampling reservoir.** `--diag-sample N` is a simple modulo-N counter on the manager.

---

## Cited files (absolute paths)

- `/workspace/connect-server/src/main/java/com/thunderduck/connect/service/SparkConnectServiceImpl.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/converter/PlanConverter.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/converter/RelationConverter.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/session/Session.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/session/SessionManager.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/server/SparkConnectServer.java`
- `/workspace/connect-server/src/main/java/com/thunderduck/connect/service/QueryTimingStats.java`
- `/workspace/connect-server/src/main/proto/spark/connect/base.proto`
- `/workspace/core/src/main/java/com/thunderduck/generator/SQLGenerator.java`
- `/workspace/core/src/main/java/com/thunderduck/logical/LogicalPlan.java`
- `/workspace/core/src/main/java/com/thunderduck/logical/TableScan.java`
- `/workspace/core/src/main/java/com/thunderduck/runtime/SparkCompatMode.java`
- `/workspace/core/src/main/java/com/thunderduck/parser/SparkSQLParser.java`
