package com.webhook.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "webhook")
public class WebhookProperties {

    private String nodeId = "node-01";
    private long maxPayloadSizeBytes = 5L * 1024 * 1024; // 5 MB
    private Security security = new Security();
    private Idempotency idempotency = new Idempotency();
    private Wal wal = new Wal();
    private Storage storage = new Storage();

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public long getMaxPayloadSizeBytes() {
        return maxPayloadSizeBytes;
    }

    public void setMaxPayloadSizeBytes(long maxPayloadSizeBytes) {
        this.maxPayloadSizeBytes = maxPayloadSizeBytes;
    }

    public Security getSecurity() {
        return security;
    }

    public void setSecurity(Security security) {
        this.security = security;
    }

    public Idempotency getIdempotency() {
        return idempotency;
    }

    public void setIdempotency(Idempotency idempotency) {
        this.idempotency = idempotency;
    }

    public Wal getWal() {
        return wal;
    }

    public void setWal(Wal wal) {
        this.wal = wal;
    }

    public Storage getStorage() {
        return storage;
    }

    public void setStorage(Storage storage) {
        this.storage = storage;
    }

    public static class Security {
        private Hmac hmac = new Hmac();

        public Hmac getHmac() {
            return hmac;
        }

        public void setHmac(Hmac hmac) {
            this.hmac = hmac;
        }
    }

    public static class Hmac {
        private boolean enabled = false;
        private String secret = "change-me-production-hmac-secret";
        private String headerName = "X-Hub-Signature-256";
        private String signaturePrefix = "sha256=";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getSecret() {
            return secret;
        }

        public void setSecret(String secret) {
            this.secret = secret;
        }

        public String getHeaderName() {
            return headerName;
        }

        public void setHeaderName(String headerName) {
            this.headerName = headerName;
        }

        public String getSignaturePrefix() {
            return signaturePrefix;
        }

        public void setSignaturePrefix(String signaturePrefix) {
            this.signaturePrefix = signaturePrefix;
        }
    }

    public static class Idempotency {
        private String headerName = "X-Idempotency-Key";
        private String fallbackJsonField = "event_id";
        private int maxKeyLength = 128;
        private boolean bloomEnabled = true;
        private int bloomExpectedInsertionsPerHour = 250_000;
        private double bloomFalsePositiveRate = 0.001;
        private long l1MaxSize = 500_000L;
        private long l1TtlMinutes = 15L;
        private String storeType = "rocksdb"; // rocksdb | redis | memory
        private long l2RetentionHours = 24L;
        private String cleanupCron = "0 */15 * * * *";
        private RocksDb rocksdb = new RocksDb();
        private Redis redis = new Redis();

        public String getHeaderName() {
            return headerName;
        }

        public void setHeaderName(String headerName) {
            this.headerName = headerName;
        }

        public String getFallbackJsonField() {
            return fallbackJsonField;
        }

        public void setFallbackJsonField(String fallbackJsonField) {
            this.fallbackJsonField = fallbackJsonField;
        }

        public int getMaxKeyLength() {
            return maxKeyLength;
        }

        public void setMaxKeyLength(int maxKeyLength) {
            this.maxKeyLength = maxKeyLength;
        }

        public boolean isBloomEnabled() {
            return bloomEnabled;
        }

        public void setBloomEnabled(boolean bloomEnabled) {
            this.bloomEnabled = bloomEnabled;
        }

        public int getBloomExpectedInsertionsPerHour() {
            return bloomExpectedInsertionsPerHour;
        }

        public void setBloomExpectedInsertionsPerHour(int bloomExpectedInsertionsPerHour) {
            this.bloomExpectedInsertionsPerHour = bloomExpectedInsertionsPerHour;
        }

        public double getBloomFalsePositiveRate() {
            return bloomFalsePositiveRate;
        }

        public void setBloomFalsePositiveRate(double bloomFalsePositiveRate) {
            this.bloomFalsePositiveRate = bloomFalsePositiveRate;
        }

        public long getL1MaxSize() {
            return l1MaxSize;
        }

        public void setL1MaxSize(long l1MaxSize) {
            this.l1MaxSize = l1MaxSize;
        }

        public long getL1TtlMinutes() {
            return l1TtlMinutes;
        }

        public void setL1TtlMinutes(long l1TtlMinutes) {
            this.l1TtlMinutes = l1TtlMinutes;
        }

        public String getStoreType() {
            return storeType;
        }

        public void setStoreType(String storeType) {
            this.storeType = storeType;
        }

        public long getL2RetentionHours() {
            return l2RetentionHours;
        }

        public void setL2RetentionHours(long l2RetentionHours) {
            this.l2RetentionHours = l2RetentionHours;
        }

        public String getCleanupCron() {
            return cleanupCron;
        }

        public void setCleanupCron(String cleanupCron) {
            this.cleanupCron = cleanupCron;
        }

        public RocksDb getRocksdb() {
            return rocksdb;
        }

        public void setRocksdb(RocksDb rocksdb) {
            this.rocksdb = rocksdb;
        }

        public Redis getRedis() {
            return redis;
        }

        public void setRedis(Redis redis) {
            this.redis = redis;
        }
    }

    public static class RocksDb {
        private String dir = "./data/rocksdb-idempotency";
        private int writeBufferSizeMb = 64;
        private int maxWriteBufferNumber = 3;
        private int blockCacheSizeMb = 128;

        public String getDir() {
            return dir;
        }

        public void setDir(String dir) {
            this.dir = dir;
        }

        public int getWriteBufferSizeMb() {
            return writeBufferSizeMb;
        }

        public void setWriteBufferSizeMb(int writeBufferSizeMb) {
            this.writeBufferSizeMb = writeBufferSizeMb;
        }

        public int getMaxWriteBufferNumber() {
            return maxWriteBufferNumber;
        }

        public void setMaxWriteBufferNumber(int maxWriteBufferNumber) {
            this.maxWriteBufferNumber = maxWriteBufferNumber;
        }

        public int getBlockCacheSizeMb() {
            return blockCacheSizeMb;
        }

        public void setBlockCacheSizeMb(int blockCacheSizeMb) {
            this.blockCacheSizeMb = blockCacheSizeMb;
        }
    }

    public static class Redis {
        private String uri = "redis://localhost:6379/0";
        private String keyPrefix = "webhook:idem:";
        private long commandTimeoutMs = 1500L;

        public String getUri() {
            return uri;
        }

        public void setUri(String uri) {
            this.uri = uri;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }

        public long getCommandTimeoutMs() {
            return commandTimeoutMs;
        }

        public void setCommandTimeoutMs(long commandTimeoutMs) {
            this.commandTimeoutMs = commandTimeoutMs;
        }
    }

    public static class Wal {
        public enum DurabilityMode {
            SYNC_GROUP_COMMIT,
            ASYNC_BUFFERED
        }

        private String dir = "./data/wal";
        private DurabilityMode durabilityMode = DurabilityMode.SYNC_GROUP_COMMIT;
        private int queueCapacity = 50_000;
        private int retryAfterSeconds = 5;
        private int groupCommitBatchSize = 500;
        private long groupCommitIntervalMs = 5L;
        private long maxWalFileSizeBytes = 67_108_864L;
        private long syncTimeoutMs = 5000L;

        public String getDir() {
            return dir;
        }

        public void setDir(String dir) {
            this.dir = dir;
        }

        public DurabilityMode getDurabilityMode() {
            return durabilityMode;
        }

        public void setDurabilityMode(DurabilityMode durabilityMode) {
            this.durabilityMode = durabilityMode;
        }

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }

        public int getRetryAfterSeconds() {
            return retryAfterSeconds;
        }

        public void setRetryAfterSeconds(int retryAfterSeconds) {
            this.retryAfterSeconds = retryAfterSeconds;
        }

        public int getGroupCommitBatchSize() {
            return groupCommitBatchSize;
        }

        public void setGroupCommitBatchSize(int groupCommitBatchSize) {
            this.groupCommitBatchSize = groupCommitBatchSize;
        }

        public long getGroupCommitIntervalMs() {
            return groupCommitIntervalMs;
        }

        public void setGroupCommitIntervalMs(long groupCommitIntervalMs) {
            this.groupCommitIntervalMs = groupCommitIntervalMs;
        }

        public long getMaxWalFileSizeBytes() {
            return maxWalFileSizeBytes;
        }

        public void setMaxWalFileSizeBytes(long maxWalFileSizeBytes) {
            this.maxWalFileSizeBytes = maxWalFileSizeBytes;
        }

        public long getSyncTimeoutMs() {
            return syncTimeoutMs;
        }

        public void setSyncTimeoutMs(long syncTimeoutMs) {
            this.syncTimeoutMs = syncTimeoutMs;
        }
    }

    public static class Storage {
        public enum CompressionCodec {
            ZSTD,
            GZIP
        }

        private String baseDir = "./data/webhooks";
        private CompressionCodec compression = CompressionCodec.ZSTD;
        private int zstdLevel = 3;
        private int writerShards = 4;
        private int shardQueueCapacity = 20_000;
        private int batchSize = 500;
        private long flushIntervalMs = 100L;
        private int ioBufferSizeBytes = 65_536;
        private long maxSegmentSizeBytes = 67_108_864L; // 64 MB
        private long maxSegmentAgeSeconds = 60L;       // 60 seconds
        private double minFreeSpaceRatio = 0.10;       // 10%
        private long diskCheckCacheMs = 1000L;
        private int retentionDays = 7;
        private String retentionCron = "0 0 * * * *";
        private ObjectStorage objectStorage = new ObjectStorage();

        public String getBaseDir() {
            return baseDir;
        }

        public void setBaseDir(String baseDir) {
            this.baseDir = baseDir;
        }

        public CompressionCodec getCompression() {
            return compression;
        }

        public void setCompression(CompressionCodec compression) {
            this.compression = compression;
        }

        public int getZstdLevel() {
            return zstdLevel;
        }

        public void setZstdLevel(int zstdLevel) {
            this.zstdLevel = zstdLevel;
        }

        public int getWriterShards() {
            return writerShards;
        }

        public void setWriterShards(int writerShards) {
            this.writerShards = writerShards;
        }

        public int getShardQueueCapacity() {
            return shardQueueCapacity;
        }

        public void setShardQueueCapacity(int shardQueueCapacity) {
            this.shardQueueCapacity = shardQueueCapacity;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public long getFlushIntervalMs() {
            return flushIntervalMs;
        }

        public void setFlushIntervalMs(long flushIntervalMs) {
            this.flushIntervalMs = flushIntervalMs;
        }

        public int getIoBufferSizeBytes() {
            return ioBufferSizeBytes;
        }

        public void setIoBufferSizeBytes(int ioBufferSizeBytes) {
            this.ioBufferSizeBytes = ioBufferSizeBytes;
        }

        public long getMaxSegmentSizeBytes() {
            return maxSegmentSizeBytes;
        }

        public void setMaxSegmentSizeBytes(long maxSegmentSizeBytes) {
            this.maxSegmentSizeBytes = maxSegmentSizeBytes;
        }

        public long getMaxSegmentAgeSeconds() {
            return maxSegmentAgeSeconds;
        }

        public void setMaxSegmentAgeSeconds(long maxSegmentAgeSeconds) {
            this.maxSegmentAgeSeconds = maxSegmentAgeSeconds;
        }

        public double getMinFreeSpaceRatio() {
            return minFreeSpaceRatio;
        }

        public void setMinFreeSpaceRatio(double minFreeSpaceRatio) {
            this.minFreeSpaceRatio = minFreeSpaceRatio;
        }

        public long getDiskCheckCacheMs() {
            return diskCheckCacheMs;
        }

        public void setDiskCheckCacheMs(long diskCheckCacheMs) {
            this.diskCheckCacheMs = diskCheckCacheMs;
        }

        public int getRetentionDays() {
            return retentionDays;
        }

        public void setRetentionDays(int retentionDays) {
            this.retentionDays = retentionDays;
        }

        public String getRetentionCron() {
            return retentionCron;
        }

        public void setRetentionCron(String retentionCron) {
            this.retentionCron = retentionCron;
        }

        public ObjectStorage getObjectStorage() {
            return objectStorage;
        }

        public void setObjectStorage(ObjectStorage objectStorage) {
            this.objectStorage = objectStorage;
        }
    }

    public static class ObjectStorage {
        private boolean enabled = false;
        private String mode = "s3"; // s3 | local-mirror
        private String endpoint = "https://s3.us-east-1.amazonaws.com";
        private String region = "us-east-1";
        private String bucket = "webhook-datalake-bucket";
        private String prefix = "webhooks";
        private String accessKey = "";
        private String secretKey = "";
        private boolean pathStyleAccess = true;
        private int uploadThreads = 4;
        private int maxRetries = 5;
        private long initialBackoffMs = 500L;
        private boolean deleteLocalAfterUpload = false;
        private String localMirrorDir = "./data/s3-mirror";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getMode() {
            return mode;
        }

        public void setMode(String mode) {
            this.mode = mode;
        }

        public String getEndpoint() {
            return endpoint;
        }

        public void setEndpoint(String endpoint) {
            this.endpoint = endpoint;
        }

        public String getRegion() {
            return region;
        }

        public void setRegion(String region) {
            this.region = region;
        }

        public String getBucket() {
            return bucket;
        }

        public void setBucket(String bucket) {
            this.bucket = bucket;
        }

        public String getPrefix() {
            return prefix;
        }

        public void setPrefix(String prefix) {
            this.prefix = prefix;
        }

        public String getAccessKey() {
            return accessKey;
        }

        public void setAccessKey(String accessKey) {
            this.accessKey = accessKey;
        }

        public String getSecretKey() {
            return secretKey;
        }

        public void setSecretKey(String secretKey) {
            this.secretKey = secretKey;
        }

        public boolean isPathStyleAccess() {
            return pathStyleAccess;
        }

        public void setPathStyleAccess(boolean pathStyleAccess) {
            this.pathStyleAccess = pathStyleAccess;
        }

        public int getUploadThreads() {
            return uploadThreads;
        }

        public void setUploadThreads(int uploadThreads) {
            this.uploadThreads = uploadThreads;
        }

        public int getMaxRetries() {
            return maxRetries;
        }

        public void setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
        }

        public long getInitialBackoffMs() {
            return initialBackoffMs;
        }

        public void setInitialBackoffMs(long initialBackoffMs) {
            this.initialBackoffMs = initialBackoffMs;
        }

        public boolean isDeleteLocalAfterUpload() {
            return deleteLocalAfterUpload;
        }

        public void setDeleteLocalAfterUpload(boolean deleteLocalAfterUpload) {
            this.deleteLocalAfterUpload = deleteLocalAfterUpload;
        }

        public String getLocalMirrorDir() {
            return localMirrorDir;
        }

        public void setLocalMirrorDir(String localMirrorDir) {
            this.localMirrorDir = localMirrorDir;
        }
    }
}
