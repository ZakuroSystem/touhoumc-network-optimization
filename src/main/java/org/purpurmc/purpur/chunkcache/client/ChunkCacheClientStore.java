package org.purpurmc.purpur.chunkcache.client;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

final class ChunkCacheClientStore {
    private static final int INDEX_FORMAT = 1;
    private static final long MAXIMUM_CACHE_BYTES = 2L * 1024L * 1024L * 1024L;
    static final long TOUCH_INTERVAL_MILLIS = TimeUnit.HOURS.toMillis(1L);

    private final Path cacheRoot;
    private final Path sessionRoot;
    private final Path objectsRoot;
    private final Path indexesRoot;
    private final SessionId session;

    ChunkCacheClientStore(final Path root, final SessionId session) throws IOException {
        if (root == null || session == null) {
            throw new IllegalArgumentException("cache root and session are required");
        }
        this.session = session;
        this.cacheRoot = root.toAbsolutePath().normalize();
        this.sessionRoot = this.cacheRoot
            .resolve(session.namespace().toString())
            .resolve("schema-" + ChunkCacheClientProtocol.CACHE_SCHEMA_VERSION)
            .resolve("world-" + session.worldEpoch())
            .resolve("anti-" + session.antiXrayEpoch());
        this.objectsRoot = this.sessionRoot.resolve("objects");
        this.indexesRoot = this.sessionRoot.resolve("indexes");
        Files.createDirectories(this.objectsRoot);
        Files.createDirectories(this.indexesRoot);
    }

    SessionId session() {
        return this.session;
    }

    RequestPlan plan(final ChunkCacheClientWire.Descriptor descriptor) throws IOException {
        requireSession(descriptor);
        final Optional<byte[]> target = loadObject(descriptor.contentHash(), descriptor.payloadLength());
        if (target.isPresent()) {
            return new RequestPlan(
                new ChunkCacheClientWire.Request(descriptor.transferId(), ChunkCacheClientProtocol.REQUEST_HIT, descriptor.contentHash()),
                target.get()
            );
        }

        final CacheKey key = CacheKey.from(descriptor);
        final Optional<byte[]> indexedHash = readIndex(key);
        if (indexedHash.isPresent() && !ChunkCacheClientHashes.equal(indexedHash.get(), descriptor.contentHash())) {
            final Optional<byte[]> base = loadObject(indexedHash.get(), -1);
            if (base.isPresent()) {
                return new RequestPlan(
                    new ChunkCacheClientWire.Request(descriptor.transferId(), ChunkCacheClientProtocol.REQUEST_DELTA, indexedHash.get()),
                    base.get()
                );
            }
        }
        return new RequestPlan(new ChunkCacheClientWire.Request(descriptor.transferId(), ChunkCacheClientProtocol.REQUEST_FULL, null), null);
    }

    void commit(final ChunkCacheClientWire.Descriptor descriptor, final byte[] payload) throws IOException {
        requireSession(descriptor);
        if (payload == null || payload.length != descriptor.payloadLength()
            || !ChunkCacheClientHashes.equal(ChunkCacheClientHashes.sha256(payload), descriptor.contentHash())) {
            throw new IllegalArgumentException("cannot commit an unverified payload");
        }
        writeObject(descriptor.contentHash(), payload);
        writeIndex(CacheKey.from(descriptor), descriptor.contentHash());
    }

    void prune() throws IOException {
        long total = 0L;
        try (var paths = Files.walk(this.cacheRoot)) {
            final var iterator = paths.filter(Files::isRegularFile).iterator();
            while (iterator.hasNext()) {
                final Path file = iterator.next();
                if (isTemporary(file)) {
                    Files.deleteIfExists(file);
                    continue;
                }
                total = Math.addExact(total, Files.size(file));
            }
        }

        if (total <= MAXIMUM_CACHE_BYTES) {
            return;
        }

        try (var paths = Files.walk(this.cacheRoot)) {
            final var files = paths.filter(Files::isRegularFile)
                .filter(path -> !isTemporary(path))
                .sorted((left, right) -> lastModified(left).compareTo(lastModified(right)))
                .toList();
            for (final Path file : files) {
                final long size = Files.size(file);
                if (Files.deleteIfExists(file)) {
                    total -= size;
                }
                if (total <= MAXIMUM_CACHE_BYTES) {
                    break;
                }
            }
        }
    }

    private Optional<byte[]> loadObject(final byte[] hash, final int expectedLength) throws IOException {
        final Path object = objectPath(hash);
        if (!Files.isRegularFile(object)) {
            return Optional.empty();
        }
        final long size = Files.size(object);
        if (size <= 0L || size > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
            || (expectedLength >= 0 && size != expectedLength)) {
            Files.deleteIfExists(object);
            return Optional.empty();
        }
        final byte[] payload = Files.readAllBytes(object);
        if (!ChunkCacheClientHashes.equal(ChunkCacheClientHashes.sha256(payload), hash)) {
            Files.deleteIfExists(object);
            return Optional.empty();
        }
        touch(object);
        return Optional.of(payload);
    }

    private void writeObject(final byte[] hash, final byte[] payload) throws IOException {
        final Path target = objectPath(hash);
        if (Files.isRegularFile(target)) {
            final Optional<byte[]> current = loadObject(hash, payload.length);
            if (current.isPresent()) {
                return;
            }
        }
        Files.createDirectories(target.getParent());
        final Path temporary = target.resolveSibling(target.getFileName() + ".tmp");
        Files.write(temporary, payload, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        forceFile(temporary);
        atomicMove(temporary, target);
    }

    private Optional<byte[]> readIndex(final CacheKey key) throws IOException {
        final Path path = indexPath(key);
        if (!Files.isRegularFile(path)) {
            return Optional.empty();
        }
        final Properties properties = new Properties();
        try (InputStream input = Files.newInputStream(path)) {
            properties.load(input);
        }
        try {
            if (Integer.parseInt(properties.getProperty("format", "-1")) != INDEX_FORMAT
                || !key.stableValue().equals(properties.getProperty("key"))) {
                throw new IllegalArgumentException("index identity mismatch");
            }
            final byte[] hash = ChunkCacheClientHashes.fromHex(properties.getProperty("contentHash"));
            touch(path);
            return Optional.of(hash);
        } catch (final RuntimeException exception) {
            Files.deleteIfExists(path);
            return Optional.empty();
        }
    }

    private void writeIndex(final CacheKey key, final byte[] hash) throws IOException {
        final Path target = indexPath(key);
        Files.createDirectories(target.getParent());
        final Properties properties = new Properties();
        properties.setProperty("format", Integer.toString(INDEX_FORMAT));
        properties.setProperty("key", key.stableValue());
        properties.setProperty("contentHash", ChunkCacheClientHashes.hex(hash));
        final Path temporary = target.resolveSibling(target.getFileName() + ".tmp");
        try (OutputStream output = Files.newOutputStream(temporary, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            properties.store(output, "Purpur chunk cache client index");
        }
        forceFile(temporary);
        atomicMove(temporary, target);
    }

    private Path objectPath(final byte[] hash) {
        final String hex = ChunkCacheClientHashes.hex(hash);
        return this.objectsRoot.resolve(hex.substring(0, 2)).resolve(hex + ".bin");
    }

    private Path indexPath(final CacheKey key) {
        final String id = ChunkCacheClientHashes.hex(ChunkCacheClientHashes.sha256(key.stableValue()));
        return this.indexesRoot.resolve(id.substring(0, 2)).resolve(id + ".properties");
    }

    private void requireSession(final ChunkCacheClientWire.Descriptor descriptor) {
        if (descriptor.worldEpoch() != this.session.worldEpoch() || descriptor.antiXrayEpoch() != this.session.antiXrayEpoch()) {
            throw new IllegalArgumentException("descriptor epoch does not match negotiated session");
        }
    }

    private static void forceFile(final Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void atomicMove(final Path source, final Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (final AtomicMoveNotSupportedException ignored) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static java.nio.file.attribute.FileTime lastModified(final Path path) {
        try {
            return Files.getLastModifiedTime(path);
        } catch (final IOException exception) {
            return java.nio.file.attribute.FileTime.fromMillis(0L);
        }
    }

    private static void touch(final Path path) {
        try {
            final long now = System.currentTimeMillis();
            if (shouldRefreshAccessTime(Files.getLastModifiedTime(path).toMillis(), now)) {
                Files.setLastModifiedTime(path, FileTime.fromMillis(now));
            }
        } catch (final IOException ignored) {
        }
    }

    static boolean shouldRefreshAccessTime(final long lastModified, final long now) {
        return lastModified <= now && now - lastModified >= TOUCH_INTERVAL_MILLIS;
    }

    private static boolean isTemporary(final Path path) {
        return path.getFileName().toString().endsWith(".tmp");
    }

    record SessionId(java.util.UUID namespace, long worldEpoch, long antiXrayEpoch) {
        SessionId {
            if (namespace == null || worldEpoch < 0L || antiXrayEpoch < 0L) {
                throw new IllegalArgumentException("invalid cache session");
            }
        }
    }

    record RequestPlan(ChunkCacheClientWire.Request request, byte[] basePayload) {
        RequestPlan {
            if (request == null) {
                throw new IllegalArgumentException("request is required");
            }
            basePayload = basePayload == null ? null : basePayload.clone();
            if (request.mode() == ChunkCacheClientProtocol.REQUEST_FULL && basePayload != null) {
                throw new IllegalArgumentException("full request cannot retain a base payload");
            }
            if (request.mode() != ChunkCacheClientProtocol.REQUEST_FULL && basePayload == null) {
                throw new IllegalArgumentException("hit and delta requests require a base payload");
            }
        }

        @Override public byte[] basePayload() { return this.basePayload == null ? null : this.basePayload.clone(); }
        byte[] basePayloadInternal() { return this.basePayload; }
    }

    private record CacheKey(String dimension, int chunkX, int chunkZ, boolean includesLight) {
        private CacheKey {
            if (dimension == null || dimension.isBlank()) {
                throw new IllegalArgumentException("dimension is required");
            }
        }

        private static CacheKey from(final ChunkCacheClientWire.Descriptor descriptor) {
            return new CacheKey(descriptor.dimension(), descriptor.chunkX(), descriptor.chunkZ(), descriptor.includesLight());
        }

        private String stableValue() {
            return this.dimension + '\u0000' + this.chunkX + '\u0000' + this.chunkZ + '\u0000' + this.includesLight;
        }
    }
}
