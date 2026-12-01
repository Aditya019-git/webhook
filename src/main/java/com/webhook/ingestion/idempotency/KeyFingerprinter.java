package com.webhook.ingestion.idempotency;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;

/**
 * Produces compact 128-bit (16-byte) SHA-256 truncated fingerprints for idempotency keys
 * (Rust equivalent: xxhash-rust xxh3_128 / blake3).
 *
 * Storing 16-byte fingerprints instead of raw 128-byte UTF-8 strings reduces L2 RocksDB/Redis
 * footprint by up to 80% while providing cryptographic collision resistance.
 */
public final class KeyFingerprinter {

    private static final HexFormat HEX = HexFormat.of();

    public record Fingerprint(byte[] bytes16, long h1, long h2) {
        public String toHex() {
            return HEX.formatHex(bytes16);
        }
    }

    private KeyFingerprinter() {
    }

    public static Fingerprint fingerprint(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] fullDigest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            byte[] bytes16 = Arrays.copyOf(fullDigest, 16);
            ByteBuffer bb = ByteBuffer.wrap(bytes16);
            long h1 = bb.getLong();
            long h2 = bb.getLong();
            return new Fingerprint(bytes16, h1, h2);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    public static Fingerprint fromBytes16(byte[] bytes16) {
        ByteBuffer bb = ByteBuffer.wrap(bytes16);
        return new Fingerprint(bytes16, bb.getLong(), bb.getLong());
    }
}
