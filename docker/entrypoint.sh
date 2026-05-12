#!/bin/bash
set -euo pipefail

# Compat mode: env var -> JVM system property (SparkConnectServer reads this property)
COMPAT_PROP=""
if [ -n "${THUNDERDUCK_COMPAT_MODE:-}" ]; then
  COMPAT_PROP="-Dthunderduck.spark.compat.mode=${THUNDERDUCK_COMPAT_MODE}"
fi

# Community extensions to auto-load at startup (read by DuckDBRuntime.loadCommunityExtensions)
export THUNDERDUCK_EXTENSIONS="${THUNDERDUCK_EXTENSIONS:-delta,iceberg,unity_catalog,hashfuncs}"

exec java \
  -Xmx"${THUNDERDUCK_MEMORY:-4g}" \
  -XX:+UseG1GC \
  --add-opens=java.base/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  ${COMPAT_PROP} \
  ${JAVA_OPTS:-} \
  -jar /opt/thunderduck/thunderduck.jar \
  "${THUNDERDUCK_PORT:-15002}" \
  "${THUNDERDUCK_SESSION_TIMEOUT:-300000}" \
  "$@"
