# syntax=docker/dockerfile:1.7
# ============================================================
# Stage 1: Pre-download DuckDB community extensions
#
# --platform=$BUILDPLATFORM ensures this stage always runs on the
# native host CPU (never under QEMU), so curl can reach the network.
# TARGETARCH tells us which platform we are building the final image
# for, so we fetch the right extension binaries.
# ============================================================
FROM --platform=$BUILDPLATFORM ubuntu:22.04 AS extensions-installer

ARG DUCKDB_VERSION=1.5.0
ARG TARGETARCH
# Space-separated list of extensions to pre-download at image build time
ARG DUCKDB_EXTENSIONS="iceberg delta unity_catalog hashfuncs"

RUN apt-get update -qq && apt-get install -y --no-install-recommends \
    curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Map Docker TARGETARCH -> DuckDB platform identifier used in the extension
# directory layout and on the extension download servers.
RUN set -eux; \
    case "${TARGETARCH}" in \
      "amd64") PLATFORM="linux_amd64" ;; \
      "arm64") PLATFORM="linux_arm64" ;; \
      *) echo "Unsupported arch: ${TARGETARCH}" && exit 1 ;; \
    esac; \
    EXT_DIR="/opt/thunderduck/.duckdb/extensions/v${DUCKDB_VERSION}/${PLATFORM}"; \
    mkdir -p "${EXT_DIR}"; \
    for EXT in ${DUCKDB_EXTENSIONS}; do \
      if ! curl -fsSL \
           "https://extensions.duckdb.org/v${DUCKDB_VERSION}/${PLATFORM}/${EXT}.duckdb_extension.gz" \
           -o "${EXT_DIR}/${EXT}.duckdb_extension.gz"; then \
        curl -fsSL \
          "https://community-extensions.duckdb.org/v${DUCKDB_VERSION}/${PLATFORM}/${EXT}.duckdb_extension.gz" \
          -o "${EXT_DIR}/${EXT}.duckdb_extension.gz"; \
      fi; \
      gunzip "${EXT_DIR}/${EXT}.duckdb_extension.gz"; \
    done

# ============================================================
# Stage 2: Runtime image
# ============================================================
FROM 193814090748.dkr.ecr.us-east-1.amazonaws.com/services/java:jdk-21

# Build arg: path to the shaded JAR (set by CI for each variant)
ARG JAR_FILE=connect-server/target/thunderduck-connect-server-0.1.0-SNAPSHOT.jar

# Create non-root user
RUN groupadd -r -g 1001 thunderduck && \
    useradd -r -u 1001 -g thunderduck -d /opt/thunderduck -s /bin/bash thunderduck && \
    mkdir -p /opt/thunderduck

# Copy pre-downloaded extensions from stage 1
COPY --from=extensions-installer /opt/thunderduck/.duckdb /opt/thunderduck/.duckdb

# Copy JAR and entrypoint
COPY ${JAR_FILE} /opt/thunderduck/thunderduck.jar
COPY docker/entrypoint.sh /opt/thunderduck/entrypoint.sh
RUN chmod +x /opt/thunderduck/entrypoint.sh && \
    chown -R thunderduck:thunderduck /opt/thunderduck

USER thunderduck
ENV HOME=/opt/thunderduck
WORKDIR /opt/thunderduck

EXPOSE 15002
ENTRYPOINT ["/opt/thunderduck/entrypoint.sh"]
