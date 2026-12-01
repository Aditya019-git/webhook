# High-Throughput Idempotent Webhook Ingestion Service (1 TB/Day)

A production-ready **1 TB/day (~12 MB/s average, ~60 MB/s peak)** Webhook Ingestion Service built with **Java 21 (Virtual Threads)** and **Spring Boot 3.4**, engineered with **3-Tier Idempotency (L0 Rotating Bloom Filter + L1 Caffeine + L2 RocksDB / Redis)**, a **Zero-Data-Loss Group-Commit Disk WAL (`RPO = 0`)**, **Parallel Sharded Zstandard/GZIP Segments with `.meta.json` Micro-Indexes**, and **Asynchronous AWS SigV4 Object Storage Tiering (S3 / MinIO / R2)**.

> **Full Systems Design Document:** See [DESIGN.md](DESIGN.md) for detailed capacity planning math, per-tool architectural diagrams (with equivalent Rust production tooling annotated at every layer), failure mode analysis (FMEA), and Java 21 vs. Rust runtime trade-offs.

---

## 1. Architecture Summary

![1 TB/Day Idempotent Webhook Ingestion Architecture](docs/architecture-diagram.jpg)

| Pipeline Stage | Java 21 Implementation | Equivalent Rust Option |
| :--- | :--- | :--- |
| **HTTP Edge & Concurrency** | Spring Boot 3 (Tomcat) + Java 21 Virtual Threads | `axum` + `hyper` + `tokio` |
| **Payload Validation & Security** | Zero-DOM Jackson Streaming `JsonParser` + Constant-Time `HmacSHA256` + `413` / `507` Guardrails | `simd-json` + `ring::hmac` + `subtle` + `bytes` |
| **L0 Negative-Lookup Filter** | Lock-Free 24h Rotating Hourly Bloom Filter (`AtomicLongArray`) | `fastbloom` |
| **L1 Hot Deduplication Cache** | `Caffeine` (W-TinyLFU bounded cache) | `moka` |
| **L2 Persistent / Distributed Store** | Pluggable `RocksDB JNI` (single-node off-heap) **or** `Lettuce` Redis (multi-node) | `rocksdb` / `fjall` (single-node) or `fred` (Redis) |
| **Durable WAL (`RPO = 0`)** | Bounded Queue (`503 Retry-After`) + `FileChannel.force(false)` Group-Commit WAL + CRC32 Crash Recovery | `tokio::sync::mpsc` + `std::fs::File::sync_data` + `oneshot` |
| **Compressed Segments & Micro-Index** | 4x Sharded `zstd-jni` (`.ndjson.zst`) / `GZIP` (`.ndjson.gz`) + `ATOMIC_MOVE` + `.meta.json` SHA-256 sidecar | `rayon` + `zstd` / `flate2` (`zlib-ng`) + `std::fs::rename` |
| **Object Storage Tiering** | Async Java 21 `HttpClient` + AWS SigV4 (`AWS4-HMAC-SHA256`) PUT Uploader | `object_store` / `aws-sdk-s3` |
| **Observability** | Spring Boot Actuator + Micrometer + Prometheus (`/actuator/prometheus`) | `metrics` + `tracing` |

---

## 2. Project Structure

```text
├── DESIGN.md                                         # Full System Design Document (diagrams, math, FMEA, Rust equivalents)
├── pom.xml                                           # Java 21, Spring Boot 3.4, RocksDB JNI, Lettuce, zstd-jni, Caffeine, Prometheus
└── src/main/java/com/webhook/ingestion/
    ├── WebhookIngestionApplication.java
    ├── config/
    │   ├── WebhookConfig.java                        # Clock + L1 Caffeine cache + Micrometer gauges
    │   ├── WebhookProperties.java                    # Type-safe config for RocksDB, Redis, WAL, Zstd/GZIP, and S3
    │   └── WebhookStorageHealthIndicator.java        # Custom /actuator/health (disk %, WAL, L2 store, S3 backlog)
    ├── controller/
    │   └── WebhookController.java                    # POST /api/v1/webhooks
    ├── idempotency/
    │   ├── IdempotencyStore.java                     # Pluggable L2 interface
    │   ├── KeyFingerprinter.java                     # 16-byte SHA-256 compact key fingerprinting
    │   ├── RotatingHourlyBloomFilter.java            # Lock-free 24h hourly-rotating AtomicLongArray Bloom filter
    │   ├── RocksDbIdempotencyStore.java              # Embedded off-heap LSM-tree L2 store (survives restarts)
    │   ├── RedisIdempotencyStore.java                # Lettuce async Redis L2 store (SET NX PX for multi-node)
    │   └── InMemoryIdempotencyStore.java             # Lightweight fallback for unit testing
    ├── service/
    │   ├── WebhookIngestionService.java              # Pipeline orchestration + Micrometer RED metrics
    │   ├── IdempotencyService.java                   # 4,096-stripe ReentrantLock L0/L1/L2 coordinator + startup L0 warm-up
    │   ├── HmacVerificationService.java              # Constant-time X-Hub-Signature-256 verification
    │   └── WebhookPayloadParser.java                 # Zero-DOM streaming JSON validator + 413 payload size guard
    ├── storage/
    │   ├── GroupCommitDiskWal.java                   # Binary CRC32 FileChannel Group-Commit WAL + crash recovery
    │   ├── ShardedSegmentWriter.java                 # Parallel N-shard Zstd/GZIP writer, 64MB/60s atomic rotation, .meta.json, .tmp salvage
    │   ├── SegmentManifest.java                      # Companion .meta.json micro-index record
    │   ├── S3ObjectStorageTieringService.java        # Async AWS S3 / MinIO / R2 tiering + local-mirror mode
    │   ├── AwsSigV4Signer.java                       # Zero-dependency AWS4-HMAC-SHA256 request signer
    │   ├── DiskSpaceGuard.java                       # 10% free disk space guardrail (507 Insufficient Storage)
    │   ├── CountingOutputStream.java
    │   ├── SegmentTieringListener.java
    │   └── WebhookEvent.java
    ├── scheduler/
    │   ├── IdempotencyCleanupScheduler.java          # @Scheduled 24h RocksDB TTL cleanup
    │   └── SegmentRetentionScheduler.java            # @Scheduled N-day segment + manifest cleanup
    └── exception/
        └── GlobalExceptionHandler.java               # Clean 400, 401, 413, 503 (Retry-After), and 507 responses
```

---

## 3. Plugging In RocksDB, Redis, and S3 Configuration

All external backends are pluggable via `src/main/resources/application.yml` or environment variables—no code changes required.

### A. Single-Node Off-Heap RocksDB (Default Out-of-the-Box)
```yaml
webhook:
  idempotency:
    store-type: rocksdb
    rocksdb:
      dir: ./data/rocksdb-idempotency
      write-buffer-size-mb: 64
      block-cache-size-mb: 128
```

### B. Multi-Node Distributed Redis (Lettuce `SET NX PX`)
Switch `WEBHOOK_IDEMPOTENCY_STORE=redis` and supply your Redis URI:
```bash
export WEBHOOK_IDEMPOTENCY_STORE=redis
export WEBHOOK_REDIS_URI="redis://:your-password@your-redis-host:6379/0"
```

### C. S3 / MinIO / Cloudflare R2 Object Storage Tiering
Enable async tiering of finalized 64 MB segments and `.meta.json` manifests by providing your credentials:
```bash
export WEBHOOK_S3_ENABLED=true
export WEBHOOK_S3_MODE=s3
export WEBHOOK_S3_ENDPOINT="https://s3.us-east-1.amazonaws.com" # or http://localhost:9000 for MinIO
export WEBHOOK_S3_REGION="us-east-1"
export WEBHOOK_S3_BUCKET="your-webhook-datalake-bucket"
export WEBHOOK_S3_PREFIX="webhooks"
export WEBHOOK_S3_ACCESS_KEY="AKIA..."
export WEBHOOK_S3_SECRET_KEY="your-secret-key"
export WEBHOOK_S3_PATH_STYLE=true
```
*(Tip: Set `WEBHOOK_S3_ENABLED=true` and `WEBHOOK_S3_MODE=local-mirror` to test end-to-end object storage tiering locally into `./data/s3-mirror` without an AWS account.)*

### D. Switching Compression Codec & WAL Durability Mode
```bash
export WEBHOOK_STORAGE_COMPRESSION=zstd            # zstd (.ndjson.zst) or gzip (.ndjson.gz)
export WEBHOOK_WRITER_SHARDS=4                     # parallel compression writer threads
export WEBHOOK_WAL_DURABILITY_MODE=SYNC_GROUP_COMMIT # SYNC_GROUP_COMMIT (RPO=0) or ASYNC_BUFFERED
```

---

## 4. Building, Testing & Running

### Run the Full Unit, Integration & Crash-Recovery Test Suite
```bash
mvn clean test
```
*(On Windows with local helper scripts: `.\run-tests.ps1`)*

### Start the Service with Java 21 Generational ZGC
```bash
mvn clean package -DskipTests
java -Xms1g -Xmx4g -XX:+UseZGC -XX:+ZGenerational -jar target/webhook-ingestion-service-2.0.0.jar
```
*(On Windows: `.\start-server.ps1`)*

---

## 5. `curl` & Load-Testing Examples

### Send a Webhook (`X-Idempotency-Key` Header)
```bash
curl -i -X POST http://localhost:8080/api/v1/webhooks \
  -H "Content-Type: application/json" \
  -H "X-Idempotency-Key: evt-2026-0001" \
  -d '{"event_id":"evt-2026-0001","type":"auth.login","actor":"alice"}'
```

### Send a Webhook Using JSON `event_id` Fallback (No Header)
```bash
curl -i -X POST http://localhost:8080/api/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt-fallback-42","type":"firewall.drop","src_ip":"10.0.1.5"}'
```

### Check Health & Prometheus Metrics
```bash
curl -s http://localhost:8080/actuator/health | jq .
curl -s http://localhost:8080/actuator/prometheus | grep webhook_
```

### Load Testing with `wrk` (Sustained Unique + Duplicate Traffic)
```lua
-- webhook-load.lua
counter = 0
request = function()
  counter = counter + 1
  local key = "wrk-" .. tostring(os.time()) .. "-" .. tostring(counter)
  local headers = { ["Content-Type"] = "application/json", ["X-Idempotency-Key"] = key }
  local body = string.format('{"event_id":"%s","type":"telemetry","payload":"%s"}', key, string.rep("A", 3800))
  return wrk.format("POST", "/api/v1/webhooks", headers, body)
end
```
```bash
wrk -t12 -c400 -d60s -s webhook-load.lua http://localhost:8080/api/v1/webhooks
```
