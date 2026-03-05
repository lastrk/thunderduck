# syntax=docker/dockerfile:1.7
# ============================================================
# Stage 1: Pre-install DuckDB community extensions
# ============================================================
FROM ubuntu:22.04 AS extensions-installer

ARG DUCKDB_VERSION=1.4.4
ARG TARGETARCH

RUN apt-get update -qq && apt-get install -y --no-install-recommends \
    curl ca-certificates unzip \
    && rm -rf /var/lib/apt/lists/*

# Download DuckDB CLI matching the JDBC version
RUN case "${TARGETARCH}" in \
      "amd64") ARCH="amd64" ;; \
      "arm64") ARCH="aarch64" ;; \
      *) echo "Unsupported arch: ${TARGETARCH}" && exit 1 ;; \
    esac && \
    curl -fsSL \
      "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb_cli-linux-${ARCH}.zip" \
      -o /tmp/duckdb_cli.zip && \
    unzip /tmp/duckdb_cli.zip -d /usr/local/bin && \
    chmod +x /usr/local/bin/duckdb && \
    rm /tmp/duckdb_cli.zip

# Extensions land in $HOME/.duckdb/extensions/v{version}/{platform}/
ENV HOME=/opt/thunderduck
RUN mkdir -p /opt/thunderduck

# Pre-install community extensions (requires network at build time)
RUN duckdb -c "INSTALL delta; INSTALL iceberg; INSTALL unity_catalog;"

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

# Copy pre-installed extensions from stage 1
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
