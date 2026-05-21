# Testing Guide

Run from `/workspace/tests/integration`. Fixtures auto-start both servers. Use `python3` (not `python`).

## Integration Tests (pytest)

**Virtualenv**: `run-differential-tests-v2.sh` auto-detects `.venv` at the project root (no manual activation needed). For manual `python3 -m pytest` invocations, activate the venv first: `source .venv/bin/activate`. Override with `THUNDERDUCK_VENV_DIR` env var.

```bash
# Env vars prefix (always include)
ENV="THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30"

# --- Full differential test suite (ALL tests across 41 files) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/ -v --tb=short

# --- Quick check: TPC-H only (51 tests: 29 SQL + 22 DataFrame) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/test_differential_v2.py differential/test_tpch_differential.py -v --tb=short

# --- TPC-DS only (SQL + DataFrame) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/test_tpcds_differential.py differential/test_tpcds_dataframe_differential.py -v --tb=short

# --- Single test file (e.g., joins, window functions, etc.) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/test_joins_differential.py -v --tb=long

# --- Single parameterized SQL query (e.g., TPC-H Q7) ---
cd /workspace/tests/integration && $ENV python3 -m pytest "differential/test_differential_v2.py::TestTPCH_AllQueries_Differential[7]" -v --tb=long

# --- Single dedicated SQL test (Q1, Q3, Q6 have their own classes) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/test_differential_v2.py::TestTPCH_Q1_Differential -v --tb=long

# --- Single DataFrame test (zero-padded numbers) ---
cd /workspace/tests/integration && $ENV python3 -m pytest differential/test_tpch_differential.py::TestTPCHDifferential::test_q01_dataframe -v --tb=long
```

### Test Tiers

- **Full suite**: `pytest differential/` — runs ALL 41 test files (TPC-H, TPC-DS, joins, aggregations, window functions, array functions, datetime, type casting, JSON, math/bitwise, string/collection, etc.)
- **Quick check**: `test_differential_v2.py test_tpch_differential.py` — TPC-H only (51 tests)
- **TPC-DS**: `test_tpcds_differential.py test_tpcds_dataframe_differential.py`
- **Single file/test**: target specific test files or parameterized tests

### Test Naming Conventions

- Q1, Q3, Q6: dedicated classes `TestTPCH_Q1_Differential` etc.
- Q2, Q4, Q5, Q7-Q22: parameterized `TestTPCH_AllQueries_Differential[N]`
- DataFrame: `TestTPCHDifferential::test_q01_dataframe` (in `test_tpch_differential.py`)

## Java Unit Tests

```bash
mvn -f /workspace/pom.xml install -pl core -DskipTests -q  # install core first
mvn -f /workspace/pom.xml test -pl tests                    # run tests module
mvn -f /workspace/pom.xml test -pl tests -Dtest=TypeInferenceEngineTest  # single class
```

## Parallel Test Runs

Parallel runs work **automatically** — no manual port configuration needed. Each `pytest` invocation auto-allocates free ports from the OS, and cleanup only kills its own servers (not other sessions').

```bash
# Terminal 1 — auto-allocated ports
cd /workspace/tests/integration && \
  THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
  python3 -m pytest differential/ -v --tb=short

# Terminal 2 — auto-allocated ports (different worktree, same command)
cd /workspace2/tests/integration && \
  THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
  python3 -m pytest differential/ -v --tb=short

# Explicit ports still work if needed
cd /workspace/tests/integration && \
  THUNDERDUCK_PORT=15012 SPARK_PORT=15013 \
  THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
  python3 -m pytest differential/ -v --tb=short
```

**Rules**: Each worktree needs its own build (`mvn clean package`). When env vars are not set, ports are auto-allocated. When set, they override auto-allocation.

## Key Data & SQL Paths

| Resource | Path |
|----------|------|
| TPC-H parquet data | `tests/integration/tpch_sf001/*.parquet` |
| TPC-H SQL queries | `tests/integration/sql/tpch_queries/q{1-22}.sql` |
| Test conftest | `tests/integration/conftest.py` |
| DataFrame diff util | `tests/integration/utils/dataframe_diff.py` |
