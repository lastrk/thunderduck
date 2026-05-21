# Dependencies & Configuration

## Spark Compatibility Extension

Two modes: **Relaxed** (default, no extension, ~85% compat) and **Strict** (extension loaded, ~100% compat).

```bash
# Build WITHOUT extension (relaxed mode, default)
mvn clean package -DskipTests

# Build WITH extension (strict mode)
mvn clean package -DskipTests -Pbuild-extension
```

**Key rules**:
- Extension build is NOT part of default Maven lifecycle
- Extension DuckDB version must exactly match `duckdb_jdbc` dependency
- Extension is unsigned (requires `allow_unsigned_extensions=true`)

Full details: [docs/architect/SPARK_COMPAT_EXTENSION.md](../architect/SPARK_COMPAT_EXTENSION.md)

## Spark Connect Server Configuration

**Protobuf**: Use `provided` scope for `spark-connect_2.13` dependency to avoid `VerifyError` from version mismatch.

**Arrow JVM Flags**: Required on ALL platforms: `--add-opens=java.base/java.nio=ALL-UNNAMED`

**Error if missing**: `java.lang.RuntimeException: Failed to initialize MemoryUtil.`

**Server cleanup**: Pytest fixtures auto-cleanup on exit (port-scoped). Manual fallback: `pkill -9 -f java 2>/dev/null`

Full details: [docs/architect/PROTOBUF_AND_ARROW_CONFIGURATION.md](../architect/PROTOBUF_AND_ARROW_CONFIGURATION.md)
