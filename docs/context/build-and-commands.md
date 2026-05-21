# Build & Commands Reference

## Build Commands

```bash
# Full clean build (always do this before testing)
mvn -f /workspace/pom.xml clean package -DskipTests -q

# Build WITH extension (strict Spark compatibility mode)
mvn -f /workspace/pom.xml clean package -DskipTests -q -Pbuild-extension

# Install core to local repo (REQUIRED before `mvn test -pl tests`)
mvn -f /workspace/pom.xml install -pl core -DskipTests -q

# Kill servers + rebuild (common combo)
pkill -9 -f java 2>/dev/null; sleep 2; mvn -f /workspace/pom.xml clean package -DskipTests -q

# Build WITHOUT quiet mode (for debugging build failures)
mvn -f /workspace/pom.xml clean package -DskipTests 2>&1 | tail -100

# Build single module only (faster iteration)
mvn -f /workspace/pom.xml compile -pl core -DskipTests
mvn -f /workspace/pom.xml compile -pl connect-server -DskipTests
```

## Spark Compatibility Mode

The run script is the **canonical entrypoint** for all differential tests (local, CI, and scripts). It handles venv detection, PID-file-based server cleanup, and test group selection.

```bash
# Via run script (preferred — handles venv, cleanup, CI mode)
THUNDERDUCK_COMPAT_MODE=strict ./tests/scripts/run-differential-tests-v2.sh tpch
THUNDERDUCK_COMPAT_MODE=relaxed ./tests/scripts/run-differential-tests-v2.sh tpch
./tests/scripts/run-differential-tests-v2.sh --ci tpch   # CI mode

# Direct pytest (activate venv first, for development/debugging)
THUNDERDUCK_COMPAT_MODE=strict python3 -m pytest ...   # strict mode
THUNDERDUCK_COMPAT_MODE=relaxed python3 -m pytest ...  # relaxed mode
python3 -m pytest ...                                   # auto mode (default)
```

## Server Management

Ports are **auto-allocated** from the OS by default. Override with `THUNDERDUCK_PORT` / `SPARK_PORT` env vars if needed. Pytest fixtures auto-manage server lifecycle. Cleanup is port-scoped (only kills processes on allocated ports, not all Java processes).

```bash
pkill -9 -f java 2>/dev/null          # kill all servers (manual, use sparingly)
pkill -9 -f thunderduck-connect-server # kill Thunderduck only
```

## Change-and-Test Workflow

```bash
pkill -9 -f java 2>/dev/null; sleep 2
mvn -f /workspace/pom.xml clean package -DskipTests -q
cd /workspace/tests/integration && THUNDERDUCK_TEST_SUITE_CONTINUE_ON_ERROR=true COLLECT_TIMEOUT=30 \
  python3 -m pytest "differential/test_differential_v2.py::TestTPCH_AllQueries_Differential[7]" -v --tb=long
pkill -9 -f java 2>/dev/null
```
