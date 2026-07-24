package org.purpurmc.purpur.chunkcache.client;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.zip.Deflater;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChunkCacheClientCoreTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void workerQueuesHaveExplicitRetainedMemoryBounds() {
        assertTrue((long)ChunkCacheClientSession.TRANSFER_TASK_QUEUE_CAPACITY * ChunkCacheClientProtocol.MAX_FRAME_BYTES
            <= 32L * 1024L * 1024L);
        assertTrue((long)ChunkCacheClientSession.STORE_TASK_QUEUE_CAPACITY * ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
            <= 128L * 1024L * 1024L);
    }

    @Test
    void transferDeadlineExtendsMonotonicallyButNeverPastItsHardLimit() {
        final long started = 1_000_000L;
        final long timeout = TimeUnit.MILLISECONDS.toNanos(ChunkCacheClientProtocol.MAX_RESULT_TIMEOUT_MILLIS * 3L / 4L);
        final ChunkCacheTransferDeadline deadline = new ChunkCacheTransferDeadline(started, timeout);
        assertEquals(started + timeout, deadline.deadlineNanos());
        assertEquals(started + timeout * ChunkCacheTransferDeadline.MAX_TIMEOUT_MULTIPLIER, deadline.hardDeadlineNanos());

        deadline.noteProgress(started + timeout * 2L);
        final long advanced = deadline.deadlineNanos();
        deadline.noteProgress(started + timeout);
        assertEquals(advanced, deadline.deadlineNanos());

        deadline.noteProgress(started + timeout * 100L);
        assertEquals(deadline.hardDeadlineNanos(), deadline.deadlineNanos());
        assertFalse(deadline.isExpired(deadline.hardDeadlineNanos() - 1L));
        assertTrue(deadline.isExpired(deadline.hardDeadlineNanos()));
    }

    @Test
    void authoritativeChunkCancellationPreventsLateCacheApply() {
        final ChunkCacheApplyFence receiving = new ChunkCacheApplyFence();
        assertTrue(receiving.cancel());
        assertFalse(receiving.isReady());
        assertFalse(receiving.markReady());
        assertFalse(receiving.claim());

        final ChunkCacheApplyFence queuedForApply = new ChunkCacheApplyFence();
        assertTrue(queuedForApply.markReady());
        assertTrue(queuedForApply.isReady());
        assertTrue(queuedForApply.cancel());
        assertFalse(queuedForApply.isReady());
        assertFalse(queuedForApply.claim());
    }

    @Test
    void completedCacheApplyCanOnlyBeClaimedOnce() {
        final ChunkCacheApplyFence fence = new ChunkCacheApplyFence();
        assertTrue(fence.markReady());
        assertTrue(fence.claim());
        assertFalse(fence.claim());
        assertFalse(fence.cancel());
    }

    @Test
    void serverHelloDecodingPreservesLegacyAndMinorTwoLayouts() throws IOException {
        final UUID namespace = UUID.randomUUID();
        final ChunkCacheClientWire.ServerHello legacy = ChunkCacheClientWire.decodeServerHello(
            encodeServerHello(1, namespace, 0)
        );
        assertEquals(1, legacy.protocolMinor());
        assertEquals(0, legacy.resultTimeoutMillis());
        assertFalse(legacy.transferResultEnabled());

        final ChunkCacheClientWire.ServerHello current = ChunkCacheClientWire.decodeServerHello(
            encodeServerHello(2, namespace, 15_000)
        );
        assertEquals(2, current.protocolMinor());
        assertEquals(15_000, current.resultTimeoutMillis());
        assertTrue(current.transferResultEnabled());

        final ChunkCacheClientWire.ServerHello extended = ChunkCacheClientWire.decodeServerHello(
            encodeServerHello(3, namespace, 15_000, 64)
        );
        assertEquals(64, extended.maximumViewDistance());
        assertTrue(extended.holderFreeViewEnabled());
        assertTrue(extended.extendedViewDistanceEnabled());

        final ChunkCacheClientWire.ServerHello belowVanillaMaximum = ChunkCacheClientWire.decodeServerHello(
            encodeServerHello(4, namespace, 15_000, 16)
        );
        assertEquals(16, belowVanillaMaximum.maximumViewDistance());
        assertTrue(belowVanillaMaximum.holderFreeViewEnabled());
        assertTrue(belowVanillaMaximum.extendedViewDistanceEnabled());
    }

    @Test
    void transferResultEncodingMatchesTheFixedServerWire() {
        final UUID transferId = UUID.randomUUID();
        final byte[] success = ChunkCacheClientWire.encodeResult(transferId, true);
        final byte[] failure = ChunkCacheClientWire.encodeResult(transferId, false);
        assertEquals(18, success.length);
        assertEquals(1, success[0]);
        assertEquals(0, success[17]);
        assertEquals(1, failure[17]);
    }

    @Test
    void fullTransferRoundTripsOutOfOrderAndBecomesHit() throws Exception {
        final ChunkCacheClientStore store = store(1L, 1L);
        final byte[] target = sequence(180_000, 41);
        final ChunkCacheClientWire.Descriptor descriptor = descriptor(target, 3L, 1L, 1L);
        final ChunkCacheClientStore.RequestPlan plan = store.plan(descriptor);
        assertEquals(ChunkCacheClientProtocol.REQUEST_FULL, plan.request().mode());

        final List<ChunkCacheClientWire.TransferFrame> frames = fullFrames(descriptor, deflate(target), 4096);
        Collections.reverse(frames);
        final ChunkCacheClientTransferAssembler assembler = new ChunkCacheClientTransferAssembler(descriptor, plan);
        Optional<byte[]> result = Optional.empty();
        for (final ChunkCacheClientWire.TransferFrame frame : frames) {
            final Optional<byte[]> current = assembler.accept(frame);
            if (current.isPresent()) {
                result = current;
            }
        }
        assertArrayEquals(target, result.orElseThrow());
        store.commit(descriptor, result.orElseThrow());

        final ChunkCacheClientStore.RequestPlan hit = store.plan(descriptor);
        assertEquals(ChunkCacheClientProtocol.REQUEST_HIT, hit.request().mode());
        final ChunkCacheClientTransferAssembler hitAssembler = new ChunkCacheClientTransferAssembler(descriptor, hit);
        final ChunkCacheClientWire.TransferFrame hitFrame = new ChunkCacheClientWire.TransferFrame(
            descriptor.transferId(),
            ChunkCacheClientProtocol.TRANSFER_HIT,
            0,
            1,
            descriptor.revision(),
            descriptor.contentHash(),
            descriptor.contentHash(),
            0,
            0,
            new byte[0]
        );
        assertArrayEquals(target, hitAssembler.accept(hitFrame).orElseThrow());
    }

    @Test
    void deltaTransferUsesTheIndexedPreviousObject() throws Exception {
        final ChunkCacheClientStore store = store(2L, 5L);
        final byte[] base = sequence(64_000, 7);
        final ChunkCacheClientWire.Descriptor baseDescriptor = descriptor(base, 1L, 2L, 5L);
        store.commit(baseDescriptor, base);

        final byte[] target = base.clone();
        for (int index = 8_100; index < 8_500; index++) {
            target[index] ^= 0x55;
        }
        final ChunkCacheClientWire.Descriptor targetDescriptor = descriptor(target, 2L, 2L, 5L);
        final ChunkCacheClientStore.RequestPlan plan = store.plan(targetDescriptor);
        assertEquals(ChunkCacheClientProtocol.REQUEST_DELTA, plan.request().mode());
        assertArrayEquals(base, plan.basePayload());

        final byte[] encodedDelta = encodeDelta(base, target, targetDescriptor.leafSize());
        final byte[] compressed = deflate(encodedDelta);
        final ChunkCacheClientWire.TransferFrame frame = new ChunkCacheClientWire.TransferFrame(
            targetDescriptor.transferId(),
            ChunkCacheClientProtocol.TRANSFER_DELTA,
            0,
            1,
            targetDescriptor.revision(),
            plan.request().baseHash(),
            targetDescriptor.contentHash(),
            encodedDelta.length,
            compressed.length,
            compressed
        );
        final ChunkCacheClientTransferAssembler assembler = new ChunkCacheClientTransferAssembler(targetDescriptor, plan);
        assertArrayEquals(target, assembler.accept(frame).orElseThrow());
    }

    @Test
    void conflictingDuplicateFrameIsRejected() throws Exception {
        final ChunkCacheClientStore store = store(3L, 3L);
        final byte[] target = sequence(100_000, 19);
        final ChunkCacheClientWire.Descriptor descriptor = descriptor(target, 1L, 3L, 3L);
        final ChunkCacheClientStore.RequestPlan plan = store.plan(descriptor);
        final List<ChunkCacheClientWire.TransferFrame> frames = fullFrames(descriptor, deflate(target), 4096);
        assertTrue(frames.size() > 1);

        final ChunkCacheClientTransferAssembler assembler = new ChunkCacheClientTransferAssembler(descriptor, plan);
        assertTrue(assembler.accept(frames.getFirst()).isEmpty());
        final ChunkCacheClientWire.TransferFrame first = frames.getFirst();
        final byte[] corrupted = first.data();
        corrupted[0] ^= 1;
        final ChunkCacheClientWire.TransferFrame conflict = new ChunkCacheClientWire.TransferFrame(
            first.transferId(), first.type(), first.sequence(), first.total(), first.revision(), first.baseHash(),
            first.targetHash(), first.uncompressedLength(), first.compressedLength(), corrupted
        );
        assertThrows(IllegalArgumentException.class, () -> assembler.accept(conflict));
    }

    @Test
    void corruptObjectIsDiscardedAndEpochsAreIsolated() throws Exception {
        final ChunkCacheClientStore firstStore = store(4L, 9L);
        final byte[] payload = sequence(12_000, 61);
        final ChunkCacheClientWire.Descriptor firstDescriptor = descriptor(payload, 1L, 4L, 9L);
        firstStore.commit(firstDescriptor, payload);
        assertEquals(ChunkCacheClientProtocol.REQUEST_HIT, firstStore.plan(firstDescriptor).request().mode());

        final String hash = ChunkCacheClientHashes.hex(firstDescriptor.contentHash());
        final Path object = this.temporaryDirectory.resolve("cache")
            .resolve(NAMESPACE.toString()).resolve("schema-1").resolve("world-4").resolve("anti-9")
            .resolve("objects").resolve(hash.substring(0, 2)).resolve(hash + ".bin");
        Files.write(object, new byte[]{1, 2, 3});
        assertEquals(ChunkCacheClientProtocol.REQUEST_FULL, firstStore.plan(firstDescriptor).request().mode());
        assertFalse(Files.exists(object));

        final ChunkCacheClientStore otherEpoch = store(5L, 9L);
        final ChunkCacheClientWire.Descriptor otherDescriptor = descriptor(payload, 1L, 5L, 9L);
        assertEquals(ChunkCacheClientProtocol.REQUEST_FULL, otherEpoch.plan(otherDescriptor).request().mode());
    }

    @Test
    void cacheHitTimestampWritesAreThrottled() throws Exception {
        final ChunkCacheClientStore store = store(6L, 2L);
        final byte[] payload = sequence(8_000, 73);
        final ChunkCacheClientWire.Descriptor descriptor = descriptor(payload, 1L, 6L, 2L);
        store.commit(descriptor, payload);

        final String hash = ChunkCacheClientHashes.hex(descriptor.contentHash());
        final Path object = this.temporaryDirectory.resolve("cache")
            .resolve(NAMESPACE.toString()).resolve("schema-1").resolve("world-6").resolve("anti-2")
            .resolve("objects").resolve(hash.substring(0, 2)).resolve(hash + ".bin");
        final long now = System.currentTimeMillis();
        final long recent = now - ChunkCacheClientStore.TOUCH_INTERVAL_MILLIS / 2L;
        Files.setLastModifiedTime(object, FileTime.fromMillis(recent));
        assertEquals(ChunkCacheClientProtocol.REQUEST_HIT, store.plan(descriptor).request().mode());
        assertEquals(recent, Files.getLastModifiedTime(object).toMillis());

        final long stale = now - ChunkCacheClientStore.TOUCH_INTERVAL_MILLIS * 2L;
        Files.setLastModifiedTime(object, FileTime.fromMillis(stale));
        assertEquals(ChunkCacheClientProtocol.REQUEST_HIT, store.plan(descriptor).request().mode());
        assertTrue(Files.getLastModifiedTime(object).toMillis() > stale);
    }

    @Test
    void pruneRemovesTemporaryFilesWithoutDeletingHealthyCacheFiles() throws Exception {
        final ChunkCacheClientStore store = store(7L, 2L);
        final Path root = this.temporaryDirectory.resolve("cache");
        final Path temporary = root.resolve("orphan.tmp");
        final Path healthy = root.resolve("healthy.bin");
        Files.write(temporary, new byte[]{1, 2, 3});
        Files.write(healthy, new byte[]{4, 5, 6});

        store.prune();

        assertFalse(Files.exists(temporary));
        assertArrayEquals(new byte[]{4, 5, 6}, Files.readAllBytes(healthy));
    }

    private static final UUID NAMESPACE = UUID.fromString("4d819c1b-881b-492f-b4ad-edf15621ff31");

    private ChunkCacheClientStore store(final long worldEpoch, final long antiEpoch) throws IOException {
        return new ChunkCacheClientStore(
            this.temporaryDirectory.resolve("cache"),
            new ChunkCacheClientStore.SessionId(NAMESPACE, worldEpoch, antiEpoch)
        );
    }

    private static ChunkCacheClientWire.Descriptor descriptor(
        final byte[] payload,
        final long revision,
        final long worldEpoch,
        final long antiEpoch
    ) {
        return new ChunkCacheClientWire.Descriptor(
            UUID.randomUUID(),
            "minecraft:overworld",
            12,
            -7,
            revision,
            worldEpoch,
            antiEpoch,
            true,
            payload.length,
            4096,
            ChunkCacheClientHashes.sha256(payload),
            ChunkCacheClientHashTree.root(payload, 4096)
        );
    }

    private static List<ChunkCacheClientWire.TransferFrame> fullFrames(
        final ChunkCacheClientWire.Descriptor descriptor,
        final byte[] compressed,
        final int frameBytes
    ) {
        final int dataBytes = frameBytes - 75;
        final int total = Math.max(1, (compressed.length + dataBytes - 1) / dataBytes);
        final List<ChunkCacheClientWire.TransferFrame> result = new ArrayList<>(total);
        for (int sequence = 0; sequence < total; sequence++) {
            final int offset = sequence * dataBytes;
            final int length = Math.min(dataBytes, compressed.length - offset);
            result.add(new ChunkCacheClientWire.TransferFrame(
                descriptor.transferId(),
                ChunkCacheClientProtocol.TRANSFER_FULL,
                sequence,
                total,
                descriptor.revision(),
                null,
                descriptor.contentHash(),
                descriptor.payloadLength(),
                compressed.length,
                Arrays.copyOfRange(compressed, offset, offset + length)
            ));
        }
        return result;
    }

    private static byte[] encodeDelta(final byte[] base, final byte[] target, final int leafSize) throws IOException {
        final List<Integer> changed = new ArrayList<>();
        final int leaves = Math.max(1, (target.length + leafSize - 1) / leafSize);
        for (int leaf = 0; leaf < leaves; leaf++) {
            final int offset = leaf * leafSize;
            final int targetLength = Math.min(leafSize, target.length - offset);
            final int baseLength = Math.max(0, Math.min(leafSize, base.length - offset));
            if (targetLength != baseLength || !Arrays.equals(
                Arrays.copyOfRange(target, offset, offset + targetLength),
                Arrays.copyOfRange(base, offset, offset + baseLength)
            )) {
                changed.add(leaf);
            }
        }
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(1);
            output.writeInt(leafSize);
            output.writeInt(target.length);
            output.writeInt(changed.size());
            for (final int leaf : changed) {
                final int offset = leaf * leafSize;
                final int length = Math.min(leafSize, target.length - offset);
                output.writeInt(leaf);
                output.writeInt(length);
                output.write(target, offset, length);
            }
        }
        return bytes.toByteArray();
    }

    private static byte[] deflate(final byte[] payload) {
        final Deflater deflater = new Deflater(4);
        try {
            deflater.setInput(payload);
            deflater.finish();
            final ByteArrayOutputStream output = new ByteArrayOutputStream(payload.length);
            final byte[] buffer = new byte[8192];
            while (!deflater.finished()) {
                final int count = deflater.deflate(buffer);
                output.write(buffer, 0, count);
            }
            return output.toByteArray();
        } finally {
            deflater.end();
        }
    }

    private static byte[] encodeServerHello(final int minor, final UUID namespace, final int resultTimeoutMillis) throws IOException {
        return encodeServerHello(minor, namespace, resultTimeoutMillis, ChunkCacheClientProtocol.VANILLA_MAX_VIEW_DISTANCE);
    }

    private static byte[] encodeServerHello(
        final int minor,
        final UUID namespace,
        final int resultTimeoutMillis,
        final int maximumViewDistance
    ) throws IOException {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        writeVarInt(bytes, 1);
        writeVarInt(bytes, minor);
        writeVarLong(
            bytes,
            ChunkCacheClientProtocol.FEATURE_NEGOTIATION
                | ChunkCacheClientProtocol.FEATURE_MATERIALIZED_CACHE
                | ChunkCacheClientProtocol.FEATURE_HASH_TREE
                | (minor >= 2 ? ChunkCacheClientProtocol.FEATURE_TRANSFER_RESULT : 0L)
                | (minor >= 3 ? ChunkCacheClientProtocol.FEATURE_HOLDER_FREE_VIEW : 0L)
                | (minor >= 3 ? ChunkCacheClientProtocol.FEATURE_EXTENDED_VIEW_DISTANCE : 0L)
        );
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeLong(namespace.getMostSignificantBits());
            output.writeLong(namespace.getLeastSignificantBits());
            writeVarLong(bytes, 4L);
            writeVarLong(bytes, 9L);
            output.writeByte(ChunkCacheClientProtocol.HASH_SHA_256);
            writeVarInt(bytes, 16_000);
            writeVarInt(bytes, 8);
            if (minor >= 2) {
                writeVarInt(bytes, resultTimeoutMillis);
            }
            if (minor >= 3) {
                writeVarInt(bytes, maximumViewDistance);
            }
        }
        return bytes.toByteArray();
    }

    private static void writeVarInt(final ByteArrayOutputStream output, int value) {
        do {
            int current = value & 0x7F;
            value >>>= 7;
            if (value != 0) current |= 0x80;
            output.write(current);
        } while (value != 0);
    }

    private static void writeVarLong(final ByteArrayOutputStream output, long value) {
        do {
            int current = (int) (value & 0x7F);
            value >>>= 7;
            if (value != 0L) current |= 0x80;
            output.write(current);
        } while (value != 0L);
    }

    private static byte[] sequence(final int length, final int salt) {
        final byte[] result = new byte[length];
        int value = salt;
        for (int index = 0; index < result.length; index++) {
            value = value * 1_664_525 + 1_013_904_223;
            result[index] = (byte) (value >>> 24);
        }
        return result;
    }
}
