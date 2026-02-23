# Spark Connect Server Startup Time Optimization

**Date**: 2026-02-20
**Status**: Research Complete

## Executive Summary

This document analyzes strategies to minimize cold-start time of an Apache Spark 4.1 Connect Server running in local mode. We evaluate Java 21-24+ innovations (CDS, CRaC, Project Leyden, GraalVM Native Image), Spark-specific tuning, and deployment targets (EC2, Lambda, Kubernetes, Unikraft unikernels).

**Key finding**: A Spark Connect server is a **full Spark driver** -- there is no lightweight server mode. Minimum realistic cold start is ~5-10 seconds even with all configuration tuning. The most promising acceleration paths are:

| Approach | Expected Cold Start | Complexity | Production Readiness |
|----------|-------------------|------------|---------------------|
| Baseline (no optimization) | 10-20s | -- | -- |
| Config tuning + AppCDS (today) | 3-7s | Low | Production |
| Project Leyden AOT cache (JDK 24+) | 2-5s | Low | Early production |
| CRaC checkpoint/restore | **< 1s** | Medium-High | Growing adoption |
| Firecracker snapshot/restore | **< 1s** | High | Proven (powers Lambda) |
| EC2 hibernation warm pool | **10-20s resume** | Medium | Production |

GraalVM Native Image is **not viable** for Spark (runtime code generation, dynamic class loading). Unikraft unikernels boot in microseconds but JVM support is immature.

---

## Part 1: Why Spark Connect Server Is Slow to Start

### Spark Startup Profile

The University of Toronto's HotTub research (OSDI '16, Lion et al.) provides the most rigorous analysis of Spark JVM warm-up:

- Spark queries spend an average of **21 seconds in JVM warm-up** (class loading + bytecode interpretation)
- Even an I/O-intensive 1 GB HDFS read spends **33% of execution time in JVM warm-up**
- There is a fundamental tension: parallelization breaks work into short tasks that cannot amortize warm-up

The warm-up overhead breaks down into:

1. **Class loading** -- Spark has thousands of classes across hundreds of JARs. Each class must be found, loaded, verified, and linked.
2. **Bytecode interpretation** -- Before JIT compilation, the JVM interprets bytecode 10-100x slower than compiled native code.
3. **JIT compilation** -- The JIT compiler needs thousands of method invocations before compiling hot paths. Full JIT warmup can take minutes.

### SparkContext Initialization Ceremony

Even in `local[*]` mode, `SparkSession` creation initializes all cluster-oriented components:

1. `LiveListenerBus` created
2. `SparkConf` validated
3. **TaskScheduler** + **LocalSchedulerBackend** created
4. **HeartbeatReceiver** RPC endpoint started
5. **TaskScheduler** started
6. **Web UI** initialized (if enabled)
7. **BlockManager** initialized
8. **MetricsSystem** started
9. **DAGScheduler** created
10. Application ID assigned, listeners started

**None of these can be removed via configuration** without modifying Spark source code. The `LocalSchedulerBackend` simplifies execution to a single JVM, but the full initialization ceremony still runs.

### Spark Connect Server = Full Spark Driver

The `SparkConnectServer` creates a complete `SparkSession` with `SparkContext`, then layers a gRPC service on top. The gRPC layer itself is lightweight (~100ms); the SparkContext initialization dominates.

| Metric | Thunderduck | Spark Connect Server |
|--------|-------------|---------------------|
| Server JAR size | ~15-25 MB | ~100-140 MB |
| Cold start time | ~1-2 seconds | ~5-15 seconds |
| Classes loaded | ~2,000-5,000 | ~15,000-30,000 |
| Memory at idle | ~50-100 MB | ~300-500 MB |

### Spark 4.x Modularization (Limited)

Spark 4.0 made progress on the **client** side (1.5 MB lightweight Python client), but the server side remains monolithic. There is no "SQL-only" or "Connect-only" server build. Key changes:

- Scala 2.12 dropped, JDK 8/11 dropped (JDK 17 baseline)
- ServiceLoader eager instantiation fixed (SPARK-50897)
- But no way to exclude scheduler/executor/block manager for SQL-only workloads

---

## Part 2: Java 21-24+ Startup Innovations

### 2.1 CDS / AppCDS (Available Now, Java 17+)

**What it does**: Pre-processes class metadata into a memory-mapped archive, avoiding repeated parsing at startup.

**How to use**:
```bash
# Training run: record loaded classes
java -XX:ArchiveClassesAtExit=app-cds.jsa -cp app.jar com.example.App

# Production run: use the archive
java -XX:SharedArchiveFile=app-cds.jsa -cp app.jar com.example.App
```

**Improvement**: 13-20% startup reduction. Red Hat measured ~47% improvement on specific workloads.

**Spark compatibility**: Works transparently. No code changes. Only classes loaded by built-in class loaders are cached (Spark's custom class loaders fall back to standard loading).

**Verdict**: **Low-hanging fruit. Use immediately.**

### 2.2 JEP 483: AOT Class Loading & Linking (Java 24)

**What it does**: Extends AppCDS by not just parsing but also **loading and linking** classes ahead of time. Classes are verified, prepared, and have symbolic links resolved at cache-creation time.

| Feature | AppCDS | JEP 483 (AOT Cache) |
|---------|--------|---------------------|
| Class file parsing | Yes | Yes |
| Class loading | No (runtime) | **Yes (cached)** |
| Class linking | No (runtime) | **Yes (cached)** |

**Workflow** (JDK 24):
```bash
# Step 1: Training run
java -XX:AOTMode=record -XX:AOTConfiguration=app.aotconf -cp app.jar com.example.App

# Step 2: Create cache
java -XX:AOTMode=create -XX:AOTConfiguration=app.aotconf -XX:AOTCache=app.aot -cp app.jar

# Step 3: Production run
java -XX:AOTCache=app.aot -cp app.jar com.example.App
```

Simplified in JDK 25 (JEP 514) to two steps:
```bash
java -XX:AOTCacheOutput=app.aot -cp app.jar com.example.App   # train + create
java -XX:AOTCache=app.aot -cp app.jar com.example.App          # production
```

**Benchmarks**:

| Application | Baseline | With AOT Cache | Improvement |
|-------------|----------|----------------|-------------|
| Spring PetClinic | 4.49s | 2.60s | 42% |
| Apache Kafka | 690ms | 285ms | 59% |
| Apache Flink | 1.88s | 0.91s | 51% |

**Spark compatibility**: Requires JDK 24+ (Spark 4.x supports 17/21). No code changes needed -- preserves full dynamic Java semantics (reflection, dynamic proxies). Should work when Spark adds JDK 24+ support.

**Verdict**: **Most promising near-term improvement. 40-60% startup reduction with zero code changes.**

### 2.3 JEP 515: AOT Method Profiling (Java 25)

**What it does**: Captures method invocation profiles during training runs, allowing the JIT compiler to generate optimized native code immediately on startup instead of waiting for runtime profiling.

**Improvement**: 15-25% additional improvement over JEP 483 alone.

**Verdict**: Incremental win on top of JEP 483. Available when Spark supports JDK 25.

### 2.4 CRaC: Coordinated Restore at Checkpoint

**What it does**: Snapshots a fully warmed-up JVM process, then restores from that snapshot for near-instant startup. Provides Java callbacks (`beforeCheckpoint()` / `afterRestore()`) for applications to coordinate lifecycle.

**How it works**:
1. Start application normally, let it warm up (JIT compile, populate caches)
2. Trigger checkpoint via `jcmd` -- CRIU snapshots entire process memory to disk
3. On restore, JVM is reconstituted from snapshot with full JIT state preserved
4. Application resumes from exact point of checkpoint

**Benchmarks**:

| Framework | Normal Startup | CRaC Restore | Improvement |
|-----------|---------------|--------------|-------------|
| Spring Boot | 3.9s | 38ms | ~100x |
| Micronaut | 1.0s | 46ms | ~22x |
| Quarkus | 1.0s | 53ms | ~19x |

**Critical issue for Spark Connect**: CRaC requires **all open file handles and network sockets closed** before checkpoint. A Spark Connect server holds:

- gRPC server listening sockets (Netty)
- RPC endpoint connections
- BlockManager file handles
- MetricsSystem sockets
- Event log file handles
- DuckDB JDBC connections (for Thunderduck)

Each would need `Resource` interface implementation with `beforeCheckpoint()` / `afterRestore()` callbacks. This requires **substantial Spark source modifications**.

**Availability**: Not in standard OpenJDK. Requires Azul Zulu or BellSoft Liberica builds. Linux-only (depends on CRIU). Amazon Corretto has CryoSync (CRaC-compatible) for Lambda SnapStart.

**Verdict**: **Highest potential payoff (sub-100ms startup) but highest implementation cost. Would require forking Spark internals.**

### 2.5 GraalVM Native Image

**Can Spark 4.x be compiled?** **No.** Fundamental incompatibilities:

| Blocker | Severity | Workaround |
|---------|----------|------------|
| Runtime code generation (Catalyst codegen) | Critical | None -- fundamentally incompatible |
| Dynamic class loading (UDFs, connectors) | Critical | None without architectural changes |
| Pervasive reflection (serialization, optimizer) | Critical | Impractical at Spark's scale |
| Massive dependency tree (Hadoop, Hive, Parquet) | High | Enormous metadata burden |

GraalVM as a **JIT compiler** (not Native Image) does work with Spark and provides ~10% CPU reduction for long-running workloads.

**Verdict**: **Dead end for Spark. Not viable.**

### 2.6 Other Java Innovations

| Innovation | Impact | Availability |
|------------|--------|-------------|
| **Virtual Threads** (JEP 444, Java 21) | No direct startup benefit. Reduces memory from thread stacks, simplifies gRPC threading. | Now |
| **Compact Object Headers** (JEP 519, Java 25) | 10-20% memory reduction, fewer GC pauses during startup. `-XX:+UseCompactObjectHeaders` | JDK 25 |
| **Generational ZGC** (JEP 474, Java 23) | Reduced GC overhead during class-loading-heavy startup. | JDK 23+ |
| **Region Pinning for G1** (JEP 423, Java 22) | Prevents GC stalls during JNI critical sections (relevant for DuckDB JNI). | JDK 22+ |
| **jlink without JMODs** (JEP 493, Java 24) | 25% smaller JDK images. Faster container pulls. | JDK 24+ |

---

## Part 3: Deployment Target Analysis

### 3.1 AWS EC2

**Best approach: Warm Pools with Hibernation**

EC2 Auto Scaling Warm Pools maintain pre-initialized instances:

| State | Cost | Resume Speed | JVM State |
|-------|------|-------------|-----------|
| Running | Full EC2 cost | Instant | Fully warm |
| Stopped | EBS only | ~30-60s | Cold (must re-init) |
| **Hibernated** | EBS + RAM storage | **~10-20s** | **Fully preserved** (JIT code, caches) |

Hibernation writes RAM to EBS root volume. On resume, the entire JVM state is restored -- JIT-compiled code, warmed caches, initialized frameworks. You pay only for EBS storage during hibernation.

**Additional EC2 optimizations**:

- **NVMe instance store** for classpath: Sub-millisecond read latency vs ~1ms for EBS. Copy JARs and CDS archives to instance store at boot.
- **Graviton instances**: 20% cheaper, Netflix measured 50% improvement for Java workloads. Use JDK 17+ for best Graviton performance.
- **Pre-sized heap** (`-Xms = -Xmx`): Eliminates GC during startup phase.

**Verdict**: Hibernated warm pools are the simplest path to fast resume for steady-state workloads. Not suitable for true scale-to-zero.

### 3.2 AWS Lambda

**Feasibility assessment**:

| Constraint | Limit | Spark Fit |
|-----------|-------|-----------|
| ZIP package size | 250 MB uncompressed | Spark core JARs alone ~200+ MB |
| Container image | 10 GB | Fits, but no SnapStart |
| Memory | 10,240 MB | Sufficient |
| Timeout | 15 minutes | OK for queries |
| Ephemeral storage | 512 MB (with SnapStart) | May constrain DuckDB temp |

**SnapStart** (Firecracker snapshot/restore for Java on Lambda):

| Configuration | Cold Start |
|--------------|-----------|
| Java without SnapStart | ~6.1s (Spring Boot) |
| Java with SnapStart | ~1.4s |
| SnapStart + invoke priming | ~200ms |

**Problem**: SnapStart does not support container images, and Spark's 200+ MB classpath exceeds the 250 MB ZIP limit. No known integration of Spark with SnapStart exists.

**AWS "Spark on AWS Lambda" (SoAL)** runs Spark in local mode inside a Docker container on Lambda. Reports ~30 second JVM warm-up even with container caching. Designed for payloads under 500 MB.

**Verdict**: Lambda is not practical for a Spark Connect server. Size constraints, no SnapStart for containers, and 30-second warm-up make it unsuitable. Thunderduck (without Spark) would be a much better Lambda candidate.

### 3.3 Kubernetes

**Container image optimization**:

| Base Image | Size | Pull Time |
|-----------|------|-----------|
| Ubuntu + JDK | ~443 MB | ~45s |
| Alpine + JRE | ~83 MB | ~3s |
| Distroless Java | ~119 MB | ~1.5s |
| Custom jlink JRE | ~50-85 MB | <1s |

**CRaC in Kubernetes** (most promising K8s approach):

Kubernetes checkpoint/restore graduated to beta in v1.30. A new Checkpoint/Restore Working Group was announced January 2026 specifically targeting "accelerating startup of applications with long initialization times, including Java applications."

| Metric | Standard JVM | CRaC Restore |
|--------|-------------|--------------|
| Spring Boot startup | 8-14s | ~1s (7-8x) |
| Checkpoint from container image | N/A | 0.3s |
| Checkpoint from EFS | N/A | 2s |

**IBM Liberty InstantOn** provides a production-ready CRaC-like experience saving up to 90% of startup time.

**Warm pod strategies**:

- **Image pre-caching via DaemonSets**: Pull and cache images on all nodes
- **Over-provisioned placeholder pods**: Low-priority pods preempted when real workload scales
- **KEDA** for event-driven scale-to-zero (queue/event workloads)
- **Knative** for HTTP/gRPC scale-to-zero with request buffering
- **Elasti** (newer) reduces proxy overhead by getting out of request path once scaled

**Verdict**: K8s + CRaC is the most promising path for production Spark Connect servers. Combine with distroless images, AppCDS, and warm pod pools.

### 3.4 Unikraft Unikernels

**What it is**: A modular library OS that builds specialized, single-address-space VM images. Eliminates process management, multi-user model, shell, general-purpose drivers. System calls become direct function calls (2-3x faster than Linux).

**Boot time benchmarks**:

| Platform | Boot Time |
|----------|-----------|
| **Unikraft on Firecracker** | **< 3ms** |
| Unikraft on QEMU microVM | ~10ms |
| OSv on Firecracker | 4-5ms |
| Alpine Linux on Firecracker | ~330ms |
| Standard Linux VM | Tens of seconds |

**Java support**: Added to Unikraft's official catalog in v0.18.0 (December 2024). OSv is the only unikernel with mature JVM support (runs Cassandra, Kafka, Elasticsearch unmodified).

**Limitations for Spark**:

- No `fork()` (single-address-space) -- some Spark components may depend on process spawning
- JVM is heavyweight (~hundreds of MB) which partially negates unikernel size advantages
- JNI compatibility uncertain (DuckDB native library)
- Debugging tools limited compared to Linux containers
- No production deployments of Java unikernels found

**Verdict**: Fascinating technology but **not practical for Spark today**. JVM support is too immature. Could be interesting for a future Rust/Go reimplementation of Thunderduck (see [GO_RUST_REIMPLEMENTATION_ANALYSIS.md](GO_RUST_REIMPLEMENTATION_ANALYSIS.md)).

### 3.5 Firecracker MicroVMs (Standalone)

**What it is**: The VMM that powers AWS Lambda and Fargate. Can be deployed standalone for custom serverless platforms.

| Metric | Value |
|--------|-------|
| Cold boot to user-space | < 125ms |
| Snapshot restore | Near-instantaneous (lazy demand-loading) |
| Creation rate | Up to 150 microVMs/second/host |
| Memory overhead | < 5 MB per VMM process |
| CPU performance | > 95% of bare metal |

**Snapshot sharing**: Cloned microVMs share unchanged memory pages (copy-on-write). This means a pre-snapshot JVM with loaded Spark classes shares the read-only portions across all clones.

**For Thunderduck/Spark Connect**: Pre-snapshot a fully initialized server, then restore clones on demand with near-zero startup. This is essentially CRaC but at the VM level -- no application code changes needed, but the restored process must handle stale network connections.

**Verdict**: **Very promising for custom deployment infrastructure.** Requires building your own orchestration layer but provides the most flexibility. Proven technology (powers Lambda).

---

## Part 4: Recommendations

### Tier 1: Do Now (Java 21, no code changes)

1. **Enable AppCDS**: Create a dynamic CDS archive during build/packaging.
   ```bash
   # Training run
   java -XX:ArchiveClassesAtExit=spark-connect.jsa -jar spark-connect-server.jar
   # Production
   java -XX:SharedArchiveFile=spark-connect.jsa -jar spark-connect-server.jar
   ```
   Expected: **13-20% startup reduction**.

2. **Spark configuration tuning**:
   ```
   spark.ui.enabled=false
   spark.ui.showConsoleProgress=false
   spark.sql.catalogImplementation=in-memory
   spark.sql.shuffle.partitions=1
   spark.dynamicAllocation.enabled=false
   spark.metrics.enabled=false
   ```
   Expected: **50-80% reduction** vs untuned (saves 2-10 seconds).

3. **Pre-size JVM heap**: `-Xms2g -Xmx2g` to avoid GC during startup.

4. **Distroless container images** for K8s deployments (~119 MB vs ~443 MB).

### Tier 2: Near-Term (JDK 24-25, no code changes)

5. **Project Leyden AOT Cache** (JEP 483, JDK 24): When Spark supports JDK 24+, this is the biggest single-step improvement. **40-60% startup reduction** with zero code changes.

6. **AOT Method Profiling** (JEP 515, JDK 25): Additional 15-25% improvement, faster time to peak JIT performance.

7. **Compact Object Headers** (JEP 519, JDK 25): 10-20% memory reduction via `-XX:+UseCompactObjectHeaders`.

### Tier 3: Architectural (requires engineering investment)

8. **CRaC integration** for Spark Connect: Implement `Resource` callbacks for gRPC server, DuckDB connections, and Spark internals. **Sub-100ms startup** but requires forking/modifying Spark.

9. **Firecracker snapshot/restore**: Pre-snapshot fully initialized servers. **Near-instant restore** without application code changes, but requires custom orchestration infrastructure.

10. **EC2 warm pool hibernation**: For steady-state deployments where instances are reused. **10-20 second resume** with full JIT state preserved.

### What NOT to Pursue

- **GraalVM Native Image for Spark**: Fundamentally incompatible (runtime codegen, dynamic class loading).
- **Unikraft unikernels for JVM**: Too immature. Revisit in 2-3 years.
- **Lambda for Spark Connect server**: Size constraints and 30-second warm-up make it impractical.

### The Thunderduck Advantage

Thunderduck's architecture is fundamentally better for startup than Spark Connect:

| Aspect | Thunderduck | Spark Connect Server |
|--------|-------------|---------------------|
| Cold start | ~1-2s | ~5-15s |
| Classes loaded | ~2K-5K | ~15K-30K |
| Memory at idle | ~50-100 MB | ~300-500 MB |
| Components initialized | gRPC + DuckDB | SparkContext + TaskScheduler + BlockManager + DAGScheduler + MetricsSystem + gRPC |

The startup gap is structural and cannot be closed by configuration tuning. For workloads that don't need distributed compute, Thunderduck provides 5-10x faster cold start while maintaining the same PySpark API via Spark Connect.

---

## Sources

### Academic

- [HotTub: Reusing JVMs across Spark Jobs (OSDI '16)](https://www.usenix.org/conference/osdi16/technical-sessions/presentation/lion)

### Java Platform

- [JEP 483: Ahead-of-Time Class Loading & Linking](https://openjdk.org/jeps/483)
- [JEP 514: Ahead-of-Time Command-Line Ergonomics](https://openjdk.org/jeps/514)
- [JEP 515: Ahead-of-Time Method Profiling](https://openjdk.org/jeps/515)
- [JEP 519: Compact Object Headers](https://openjdk.org/jeps/519)
- [JEP 493: Linking Run-Time Images without JMODs](https://openjdk.org/jeps/493)
- [OpenJDK: Project Leyden](https://openjdk.org/projects/leyden/)
- [Inside.java: Project Leyden's AOT](https://inside.java/2025/06/29/javaone-leyden-aot/)
- [Inside.java: Run Into the New Year with Java's AOT Cache](https://inside.java/2026/01/09/run-aot-cache/)
- [Inside.java: A Deep Dive into JVM Start-up](https://inside.java/2025/01/28/jvm-start-up/)
- [InfoQ: Java 24 Ships 40% Faster Startup](https://www.infoq.com/news/2025/03/java-24-leyden-ships/)
- [Gunnar Morling: JEP 483 Deep Dive](https://www.morling.dev/blog/jep-483-aot-class-loading-linking/)

### CRaC

- [CRaC.org](https://crac.github.io/)
- [Azul CRaC Documentation](https://docs.azul.com/core/crac/crac-introduction)
- [BellSoft CRaC Guide](https://bell-sw.com/blog/what-is-crac-a-guide-to-cutting-java-startup-and-warmup-from-minutes-to-milliseconds/)
- [CRaC on Amazon EKS](https://aws.amazon.com/blogs/containers/using-crac-to-reduce-java-startup-times-on-amazon-eks/)
- [CRaC on Azure AKS](https://techcommunity.microsoft.com/blog/appsonazureblog/accelerating-java-applications-on-azure-kubernetes-service-with-crac/4256538)

### Apache Spark

- [Spark Connect Overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [SparkConnectServer Internals (Japila)](https://books.japila.pl/spark-connect-internals/server/SparkConnectServer/)
- [Spark on AWS Lambda](https://aws.amazon.com/blogs/big-data/spark-on-aws-lambda-an-apache-spark-runtime-for-aws-lambda/)
- [SPARK-50897: ServiceLoader eager instantiation fix](https://issues.apache.org/jira/browse/SPARK-50897)

### Deployment Targets

- [AWS Lambda SnapStart](https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html)
- [Under the hood: Lambda SnapStart](https://aws.amazon.com/blogs/compute/under-the-hood-how-aws-lambda-snapstart-optimizes-function-startup-latency/)
- [EC2 Auto Scaling Warm Pools](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-warm-pools.html)
- [Firecracker GitHub](https://github.com/firecracker-microvm/firecracker)
- [Seven Years of Firecracker (Marc Brooker)](https://brooker.co.za/blog/2025/09/18/firecracker.html)
- [K8s Checkpoint/Restore Working Group (Jan 2026)](https://www.kubernetes.dev/blog/2026/01/21/introducing-checkpoint-restore-wg/)
- [Unikraft v0.18.0 (Java support)](https://unikraft.org/blog/2024-12-21-unikraft-releases-v0.18.0)
- [Unikraft Performance](https://unikraft.org/docs/concepts/performance)

### GraalVM

- [GraalVM Native Image Compatibility Guide](https://www.graalvm.org/latest/reference-manual/native-image/metadata/Compatibility/)
- [GraalVM Libraries and Frameworks](https://www.graalvm.org/native-image/libraries-and-frameworks/)
