# Delta Lake Operations: Support Status & Requirements

*Baseline: thunderduck on `lt/delta-read-write-integration`, duckdb-delta `snapshot-d9861a6-build9` (DuckDB v1.5.2)*

---

## 1. What Changed in snapshot-d9861a6-build9

Compared to the previous pin (`snapshot-c58868e-build5`), the new snapshot added:

| Feature | Commit | Impact |
|---------|--------|--------|
| **CTAS** — `CREATE TABLE AS SELECT` for new Delta tables | `70a741f` | Unblocks write-to-new-table path |
| **Partitioned CTAS** — `PARTITIONED BY (col, ...)` | `70a741f` | `partitionBy()` now feasible at write-create time |
| **CTAS via kernel committer** (CCv2 routing, 4 bugs fixed) | `1ee07f8` | Stabilizes CTAS for MAP/STRUCT/LIST-in-LIST schemas |
| **`unity_catalog` ATTACH alias** (replaces `parent_commit`) | `1dae91c` | `unity_table_id` now required in CCv2 mode |
| **delta-kernel-rs v0.23.0** | `2cc4299` | Underlying read/write kernel update |
| `d9861a6` itself | test formatting | No functional change |

**Timestamp-based time travel is still not available** — no change from prior snapshot.

---

## 2. DuckDB-Delta Extension Operation Surface

All SQL operations the bundled extension exposes at the DuckDB layer.

| Operation | DuckDB SQL | Available? |
|-----------|-----------|-----------|
| Full table scan | `delta_scan('<path>')` | ✅ |
| Time-travel read (version) | `ATTACH '<path>' AS a (TYPE delta, VERSION N)` then `SELECT * FROM a.main.a` | ✅ |
| Time-travel read (timestamp) | `AT (TIMESTAMP => ...)` | ❌ only VERSION accepted |
| Append rows | `INSERT INTO <catalog>.<schema>.<table> SELECT …` | ✅ |
| Create new Delta table | `CREATE TABLE <alias>.<name> AS SELECT …` | ✅ **new in d9861a6** |
| Partitioned create | `CREATE TABLE … PARTITIONED BY (cols) AS SELECT …` | ✅ **new in d9861a6** |
| CREATE OR REPLACE | `CREATE OR REPLACE TABLE …` | ❌ explicit BinderException |
| Checkpoint | `CHECKPOINT <alias>` / `FORCE CHECKPOINT <alias>` | ✅ |
| File listing | `delta_list_files('<path>' [, version=N, delete_count=1])` | ✅ |
| Domain metadata | `delta_domain_metadata('<path>' [, version=N])` | ✅ |
| UPDATE | `UPDATE <table> SET …` | ❌ NotImplementedException |
| DELETE FROM | `DELETE FROM <table> WHERE …` | ❌ architecture designed, not yet committed |
| MERGE INTO | `MERGE INTO … USING …` | ❌ not implemented |
| ALTER TABLE | `ALTER TABLE …` | ❌ not implemented |
| DROP TABLE | `DROP TABLE …` | ❌ not implemented |
| VACUUM / OPTIMIZE | — | ❌ not implemented |
| Schema evolution writes | `mergeSchema` / `overwriteSchema` | ❌ not implemented |

---

## 3. Spark DataFrame API → Thunderduck Support Matrix

**Status legend:**
- **SUPPORTED + E2E** — wired in the compiler; end-to-end differential test passes
- **SUPPORTED (unit only)** — wired in the compiler; Java unit tests only
- **WIRED, TEST SKIPPED** — code path exists but E2E test is `@pytest.mark.skip` with a known reason
- **AVAILABLE** — duckdb-delta supports it; thunderduck has not wired it yet
- **BLOCKED-EXTENSION** — not available at the duckdb-delta layer; cannot be wired regardless
- **NOT-IN-SCOPE** — outside duckdb-delta and thunderduck scope

---

### Reads

#### REQ-DELTA-R01 — Plain read
```python
spark.read.format("delta").load(path)
```
| | |
|---|---|
| **DuckDB SQL** | `SELECT * FROM delta_scan('<path>')` |
| **Status** | **SUPPORTED + E2E** |
| **Tests** | `test_delta_read_differential.py::test_simple_read`, `::test_partitioned_read`, `::test_struct_column` |
| **Compiler path** | `RelationConverter` → `DeltaLakeReader.toTableScan()` → `TableScan(format=DELTA)` → `SQLGenerator.visitTableScan()` → `delta_scan()` |

#### REQ-DELTA-R02 — Time travel by version
```python
spark.read.format("delta").option("versionAsOf", 2).load(path)
```
| | |
|---|---|
| **DuckDB SQL** | `ATTACH '<path>' AS thdck_delta_<hash> (TYPE delta, VERSION 2)` + `SELECT * FROM "thdck_delta_<hash>"."main"."thdck_delta_<hash>"` |
| **Status** | **SUPPORTED + E2E** |
| **Tests** | `test_delta_read_differential.py::test_time_travel_by_version` (versions 0, 1, 2) |
| **Compiler path** | `RelationConverter` → `DeltaAttachManager.attachAndGetAlias(path, 2, null)` → `TableScan(format=TABLE, tableRef=<qualified>)` |

#### REQ-DELTA-R03 — Time travel by timestamp
```python
spark.read.format("delta").option("timestampAsOf", "2025-10-14T10:00:00Z").load(path)
```
| | |
|---|---|
| **DuckDB SQL** | n/a — hard-blocked at thunderduck layer |
| **Status** | **WIRED, TEST SKIPPED** |
| **Tests** | `test_delta_read_differential.py::test_time_travel_by_timestamp` — `@pytest.mark.skip` |
| **Block reason** | duckdb-delta only accepts `VERSION`; `AT (TIMESTAMP => ...)` is not implemented. `RelationConverter` intentionally throws `PlanConversionException` to avoid silently wrong results. **No change in d9861a6-build9.** |
| **Unblock condition** | duckdb-delta must wire `TIMESTAMP` through delta-kernel-rs. Remove the skip and the `PlanConversionException` guard when that snapshot lands. |

---

### Writes

#### REQ-DELTA-W01 — Append to existing Delta table
```python
df.write.format("delta").mode("append").save(path)
# SaveMode.UNSPECIFIED is also treated as APPEND
```
| | |
|---|---|
| **DuckDB SQL** | `ATTACH '<path>' AS thdck_delta_<hash> (TYPE delta, allow_create true)` + `INSERT INTO "thdck_delta_<hash>"."main"."thdck_delta_<hash>" <input SELECT>` |
| **Status** | **SUPPORTED (unit only)** |
| **Tests** | `DeltaAppendCommandTest.java` (SQL generation), `DeltaAttachManagerTest.java` (ATTACH lifecycle) — no Python E2E write test yet |
| **Compiler path** | `WriteOperationConverter` → `DeltaAttachManager.attachAndGetAlias(path, null, null)` → `DeltaAppendCommand` → `toSQL()` → `INSERT INTO` |
| **E2E test gap** | Python test that writes via thunderduck and reads back via both servers is missing |

#### REQ-DELTA-W02 — Create new Delta table (CTAS) ← **newly unblocked**
```python
df.write.format("delta").save(new_path)             # SaveMode.ERROR_IF_EXISTS
df.write.format("delta").mode("error").save(new_path)
```
| | |
|---|---|
| **DuckDB SQL target** | `ATTACH '<path>' AS a (TYPE delta, allow_create true)` + `CREATE TABLE a.<name> AS SELECT …` |
| **Status** | **AVAILABLE** |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("Delta write mode ERROR_IF_EXISTS is not supported")` |
| **Required work** | New `DeltaCreateTableCommand` logical node (or extend `DeltaAppendCommand`); route `SaveMode.ERROR_IF_EXISTS` in `WriteOperationConverter` to CTAS; ATTACH must use `allow_create true` (already done for appends) |

#### REQ-DELTA-W03 — Create with IGNORE if exists
```python
df.write.format("delta").mode("ignore").save(path)
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | duckdb-delta has no `CREATE TABLE IF NOT EXISTS` CTAS variant; rejects with `BinderException` |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("Delta write mode IGNORE is not supported")` |

#### REQ-DELTA-W04 — Overwrite Delta table
```python
df.write.format("delta").mode("overwrite").save(path)
```
| | |
|---|---|
| **DuckDB SQL target** | Would require `CREATE OR REPLACE TABLE …` |
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | duckdb-delta explicitly rejects `CREATE OR REPLACE` with `BinderException` |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("Delta write mode OVERWRITE is not supported")` |

#### REQ-DELTA-W05 — Partitioned write (create new table) ← **newly unblocked**
```python
df.write.format("delta").partitionBy("region", "year").save(new_path)
```
| | |
|---|---|
| **DuckDB SQL target** | `CREATE TABLE a.t PARTITIONED BY (region, year) AS SELECT …` |
| **Status** | **AVAILABLE** |
| **Block reason** | Paired with REQ-DELTA-W02 (CTAS); duckdb-delta d9861a6-build9 fully supports partitioned CTAS |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("Partition columns cannot be specified on append; managed by table metadata.")` |
| **Required work** | Extend `DeltaCreateTableCommand` to emit `PARTITIONED BY (cols)` when partition columns are present on a CTAS write |

#### REQ-DELTA-W06 — Schema merge on append
```python
df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | Schema evolution not implemented in duckdb-delta |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("mergeSchema option is not supported for delta writes in Phase 3")` |

#### REQ-DELTA-W07 — Save as table (catalog-based)
```python
df.write.format("delta").saveAsTable("catalog.db.table")
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | Requires Unity Catalog / Hive Metastore; duckdb-delta has no Hive-compatible catalog |
| **Current behaviour** | `WriteOperationConverter` throws `UnsupportedWriteException("saveAsTable is not supported for delta; use df.write.format('delta').save('<path>')")` |

---

### DeltaTable Operations (PySpark `delta.tables.DeltaTable` API)

These arrive as `MergeIntoTable`, `UpdateTable`, `DeleteFromTable` command protos in Spark Connect.

#### REQ-DELTA-M01 — Merge
```python
DeltaTable.forPath(spark, path).alias("t") \
  .merge(source_df.alias("s"), "t.id = s.id") \
  .whenMatchedUpdateAll() \
  .whenNotMatchedInsertAll() \
  .execute()
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | `MERGE INTO` not implemented in duckdb-delta |

#### REQ-DELTA-M02 — Update
```python
DeltaTable.forPath(spark, path).update(condition="id = 1", set={"value": lit(99)})
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | duckdb-delta throws `NotImplementedException` for `UPDATE` |

#### REQ-DELTA-M03 — Delete
```python
DeltaTable.forPath(spark, path).delete(condition="id = 1")
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | Architecture designed in duckdb-delta (`4b1c151`) but not yet committed; partition-predicate-only DELETE is the planned initial scope |

---

### Metadata & Maintenance Operations

#### REQ-DELTA-H01 — History
```python
DeltaTable.forPath(spark, path).history()
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** / **NOT-IN-SCOPE** |
| **Notes** | duckdb-delta has no `DESCRIBE HISTORY` equivalent. `delta_list_files()` gives file-level info but not the transaction log narrative (operation type, user, timestamp, metrics) that Spark history returns. |

#### REQ-DELTA-H02 — File-level metadata
```python
# DuckDB-native only; no direct Spark API equivalent
# SELECT * FROM delta_list_files(path [, version=N, delete_count=1])
```
| | |
|---|---|
| **Status** | **AVAILABLE** |
| **Notes** | Extension supports `delta_list_files()` with columns `data_file`, `cardinality`, `partitions`, `have_deletes`. Not exposed through any thunderduck API surface. Could be surfaced via Spark SQL `delta_list_files('<path>')` function or as a `DeltaTable.detail()` equivalent. |

#### REQ-DELTA-H03 — Checkpoint
```python
# No direct Spark DataFrame API; Spark creates checkpoints automatically.
# DuckDB-native: CHECKPOINT <alias> / FORCE CHECKPOINT <alias>
```
| | |
|---|---|
| **Status** | **AVAILABLE** |
| **Notes** | Operational concern; not typically called by user code. |

#### REQ-DELTA-H04 — Optimize / compaction
```python
DeltaTable.forPath(spark, path).optimize().executeCompaction()
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | Not implemented in duckdb-delta |

#### REQ-DELTA-H05 — Vacuum
```python
DeltaTable.forPath(spark, path).vacuum(retentionHours=168)
```
| | |
|---|---|
| **Status** | **BLOCKED-EXTENSION** |
| **Block reason** | Not implemented in duckdb-delta |

---

## 4. Action Summary

### Actionable now (duckdb-delta d9861a6-build9 unblocked these):

| Req | Spark API | Work needed in thunderduck |
|-----|-----------|---------------------------|
| **REQ-DELTA-W02** | `df.write.format("delta").save(new_path)` | New `DeltaCreateTableCommand`; route `SaveMode.ERROR_IF_EXISTS` in `WriteOperationConverter` to `CREATE TABLE <alias>.<name> AS SELECT …` |
| **REQ-DELTA-W05** | `.partitionBy(cols).save(new_path)` | Extend `DeltaCreateTableCommand` to emit `PARTITIONED BY (cols)` in the CTAS SQL |

### Blocked until duckdb-delta adds support:

| Req | Spark API | Blocking gap in extension |
|-----|-----------|--------------------------|
| REQ-DELTA-R03 | `option("timestampAsOf", ts)` | `AT (TIMESTAMP => ...)` not implemented |
| REQ-DELTA-W03 | `.mode("ignore")` | No `CREATE TABLE IF NOT EXISTS` variant |
| REQ-DELTA-W04 | `.mode("overwrite")` | `CREATE OR REPLACE TABLE` rejected |
| REQ-DELTA-W06 | `mergeSchema` | Schema evolution not implemented |
| REQ-DELTA-M01 | `DeltaTable.merge()` | `MERGE INTO` not implemented |
| REQ-DELTA-M02 | `DeltaTable.update()` | `UPDATE` throws `NotImplementedException` |
| REQ-DELTA-M03 | `DeltaTable.delete()` | `DELETE FROM` designed but not committed |
| REQ-DELTA-H04 | `DeltaTable.optimize()` | Compaction not implemented |
| REQ-DELTA-H05 | `DeltaTable.vacuum()` | Vacuum not implemented |

### E2E test gaps (wired, no Python integration test):

| Req | Missing test |
|-----|-------------|
| REQ-DELTA-W01 | Python differential test: write rows via thunderduck `df.write.format("delta").mode("append")`, read back via both servers, compare |
