package org.purpurmc.purpur.chunkcache.client;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

final class ChunkCacheClientHashes {
    private static final HexFormat HEX = HexFormat.of();
    private static final ThreadLocal<MessageDigest> DIGEST = ThreadLocal.withInitial(ChunkCacheClientHashes::newDigest);

    private ChunkCacheClientHashes() {
    }

    static byte[] sha256(final byte[] data) {
        return digest().digest(data);
    }

    static byte[] sha256(final String value) {
        return sha256(value.getBytes(StandardCharsets.UTF_8));
    }

    static byte[] leaf(final int index, final byte[] data, final int offset, final int length) {
        final MessageDigest digest = digest();
        digest.update((byte) 0);
        digest.update((byte)(index >>> 24));
        digest.update((byte)(index >>> 16));
        digest.update((byte)(index >>> 8));
        digest.update((byte)index);
        digest.update(data, offset, length);
        return digest.digest();
    }

    static byte[] parent(final byte[] left, final byte[] right) {
        requireHash(left);
        requireHash(right);
        final MessageDigest digest = digest();
        digest.update((byte) 1);
        digest.update(left);
        digest.update(right);
        return digest.digest();
    }

    static String hex(final byte[] hash) {
        requireHash(hash);
        return HEX.formatHex(hash);
    }

    static byte[] fromHex(final String value) {
        if (value == null || value.length() != ChunkCacheClientProtocol.SHA_256_BYTES * 2) {
            throw new IllegalArgumentException("invalid SHA-256 hex length");
        }
        final byte[] result = HEX.parseHex(value);
        requireHash(result);
        return result;
    }

    static boolean equal(final byte[] left, final byte[] right) {
        return left != null && right != null && MessageDigest.isEqual(left, right);
    }

    static void requireHash(final byte[] hash) {
        if (hash == null || hash.length != ChunkCacheClientProtocol.SHA_256_BYTES) {
            throw new IllegalArgumentException("SHA-256 hash must contain 32 bytes");
        }
    }

    private static MessageDigest digest() {
        final MessageDigest digest = DIGEST.get();
        digest.reset();
        return digest;
    }

    private static MessageDigest newDigest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 unavailable", exception);
        }
    }
}
