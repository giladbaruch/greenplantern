# Greenplantern Java Resource Manager (Kafka -> Greenplum)

This implementation delivers a Java-based control plane and data plane for Kafka-to-Greenplum ingestion without GPSS and without Kafka Connect.

## Key requirements covered

1. **Open-source standard path (no GPSS/Kafka Connect):** Kafka client + JDBC + Greenplum SQL.
2. **Configured max connections:** enforced via HikariCP pool size (`maxConnections`).
3. **Multi-topic to multi-table ingestion:** topic bindings in `IngestionSpec`.
4. **Scaling by priority and lag:** scheduler score combines priority and lag.
5. **Control plane and data plane separation:** distinct Java apps + K8s Deployment/StatefulSet.
6. **KEDA autoscaling:** example ScaledObject for lag-based scaling.
7. **Operational hardening:** partition-aware buffering + Prometheus metrics + DLQ.

## Greenplum “segment-aware” insert/upsert protocols

Greenplum is MPP and writes are most efficient when data lands in segments with minimal motion.
This implementation supports and documents the important protocol choices:

### 1) `COPY_MERGE_DISTRIBUTED` (implemented)

- Create temp staging table as `DISTRIBUTED BY (distribution_key)`.
- Bulk ingest with `COPY` into staging.
- Execute set-based `MERGE` from staging to target table.

Why this is efficient:
- `COPY` is the fastest open-source bulk ingest primitive.
- Segment distribution key alignment reduces interconnect data motion during merge.
- Batch + set-based merge avoids row-at-a-time upsert costs.

### 2) `GPFDIST_EXTERNAL` (declared protocol hook)

- For very high throughput environments, Greenplum can load via **external table + gpfdist**,
  where segments fetch data in parallel from gpfdist endpoints.
- This code exposes `GPFDIST_EXTERNAL` in the model, but runtime execution is intentionally blocked
  until platform-managed gpfdist/external-table orchestration is supplied.

## High-value reliability upgrades

### Partition-aware buffering

The data plane now buffers records by `(topic, partition)` rather than topic-only. This avoids interleaving hot partitions with slower partitions in the same batch and gives better flush fairness.

- Flush trigger 1: batch size reaches `BATCH_SIZE`.
- Flush trigger 2: batch age exceeds `MAX_BUFFER_SECONDS`.

### Prometheus metrics

The worker starts a Prometheus endpoint on `METRICS_PORT` (default `9404`) and publishes metrics such as:

- `gp_worker_consumed_records_total{topic}`
- `gp_worker_flushed_records_total{topic,partition}`
- `gp_worker_upsert_failures_total{topic}`
- `gp_worker_decode_failures_total{topic}`
- `gp_worker_dlq_published_total{topic}`
- `gp_worker_flush_seconds{topic,partition}`
- `gp_worker_assigned_topics`

### DLQ

Failures are published to a configurable Kafka DLQ topic (`DLQ_TOPIC`, default `greenplantern.dlq`):

- decode/parse failures,
- upsert failures for buffered payloads.

DLQ payload includes source topic/partition/offset (when available), worker ID, error message, timestamp, and source payload/value.

### Data-oriented code shape

The worker keeps hot-path state in compact, explicit structures:

- `RuntimeConfig` record for immutable runtime knobs from environment variables,
- `BufferState` for mutable in-memory maps (`assignmentsByTopic`, `batchesByPartition`, `firstBufferedAtMs`),
- `TopicPartitionKey` record for partition-local batching keys.

This keeps the standalone project simple and avoids over-abstraction while making data flow clear.

### JVM runtime flags

Kubernetes manifests set `JAVA_TOOL_OPTIONS` for both control and data planes:

- `-XX:+UseG1GC`
- `-XX:MaxRAMPercentage=75`
- `-XX:+UseStringDeduplication`
- `-XX:+ExitOnOutOfMemoryError`
- `-XX:+HeapDumpOnOutOfMemoryError`
- `-Dfile.encoding=UTF-8`

These defaults are optimized for containerized Java 17 workloads with predictable memory behavior and safer failure handling.

## Modules

- `com.greenplantern.control.ControlPlaneApplication`: REST API for spec/workers/assignments
- `com.greenplantern.data.DataPlaneWorkerApplication`: Kafka consume + partition buffers + DLQ + metrics + batched Greenplum upsert
- `com.greenplantern.data.GreenplumUpsertService`: distributed staging `COPY` + `MERGE`
- `com.greenplantern.common.Scheduler`: priority+lag assignment

## Build & test

```bash
mvn test
mvn -DskipTests package
```

## InitContainer startup testing

The data-plane `StatefulSet` now includes `initContainers` that gate startup until required dependencies are reachable:

- `wait-control-plane`: waits for `http://control-plane:8080/health`
- `wait-kafka`: waits for `kafka:9092`
- `wait-greenplum`: waits for `greenplum:5432`

This provides a lightweight runtime startup test so workers only start after core control/data dependencies are available.

## CI/CD enforcement

InitContainer readiness checks are enforced in CI/CD through:

- `.github/workflows/ci.yml` job `validate-initcontainers`
- `scripts/check-initcontainers.sh` which fails the pipeline if required initContainer checks are removed from `k8s/data-plane-statefulset.yaml`

This ensures startup dependency gating remains protected by automated pipeline validation.
