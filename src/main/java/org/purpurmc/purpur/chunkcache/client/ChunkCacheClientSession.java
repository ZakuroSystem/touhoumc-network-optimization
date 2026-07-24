package org.purpurmc.purpur.chunkcache.client;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.fabricmc.fabric.api.client.networking.v1.ClientPlayNetworking;
import net.minecraft.client.Minecraft;
import net.minecraft.core.RegistryAccess;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.protocol.common.custom.CustomPacketPayload;
import net.minecraft.network.protocol.game.ClientboundLevelChunkPacketData;
import net.minecraft.network.protocol.game.ClientboundLevelChunkWithLightPacket;
import net.minecraft.network.protocol.game.ClientboundLightUpdatePacketData;
import org.slf4j.Logger;

final class ChunkCacheClientSession implements AutoCloseable {
    // At the wire maxima these queues retain at most about 32 MiB of frame data and
    // 128 MiB of commit payloads respectively, excluding the single running task.
    static final int TRANSFER_TASK_QUEUE_CAPACITY = 1024;
    static final int STORE_TASK_QUEUE_CAPACITY = 8;

    private final Logger logger;
    private final Path cacheRoot;
    private final CustomPacketPayload.Type<RawPayload> helloType;
    private final CustomPacketPayload.Type<RawPayload> requestType;
    private final CustomPacketPayload.Type<RawPayload> resultType;
    private final ThreadPoolExecutor transferExecutor = new ThreadPoolExecutor(
        1,
        1,
        0L,
        TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(TRANSFER_TASK_QUEUE_CAPACITY),
        Thread.ofPlatform().name("Purpur Chunk Cache Client Transfer").daemon(true).factory(),
        new ThreadPoolExecutor.AbortPolicy()
    );
    private final ThreadPoolExecutor storeExecutor = new ThreadPoolExecutor(
        1,
        1,
        0L,
        TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(STORE_TASK_QUEUE_CAPACITY),
        Thread.ofPlatform().name("Purpur Chunk Cache Client Store").daemon(true).factory(),
        new ThreadPoolExecutor.AbortPolicy()
    );
    private final ConcurrentHashMap<UUID, PendingTransfer> pending = new ConcurrentHashMap<>();
    private final AtomicLong generation = new AtomicLong();
    private final ChunkCacheClientMetrics metrics = new ChunkCacheClientMetrics();

    private volatile ChunkCacheClientWire.ServerHello hello;
    private volatile ChunkCacheClientStore store;
    private volatile boolean helloSent;
    private boolean helloFailureLogged;
    private long nextHelloAttemptNanos;

    ChunkCacheClientSession(
        final Logger logger,
        final Path cacheRoot,
        final CustomPacketPayload.Type<RawPayload> helloType,
        final CustomPacketPayload.Type<RawPayload> requestType,
        final CustomPacketPayload.Type<RawPayload> resultType
    ) {
        this.logger = logger;
        this.cacheRoot = cacheRoot;
        this.helloType = helloType;
        this.requestType = requestType;
        this.resultType = resultType;
    }

    void reset() {
        this.generation.incrementAndGet();
        this.hello = null;
        this.store = null;
        this.helloSent = false;
        this.helloFailureLogged = false;
        this.nextHelloAttemptNanos = 0L;
        clearPendingTransfers();
        this.transferExecutor.getQueue().clear();
        this.storeExecutor.getQueue().clear();
        this.metrics.reset();
    }

    void tick(final Minecraft client) {
        expirePending();
        if (this.helloSent || client.getConnection() == null) {
            return;
        }
        final long now = System.nanoTime();
        if (now < this.nextHelloAttemptNanos || !ClientPlayNetworking.canSend(this.helloType)) {
            return;
        }
        try {
            final byte[] encoded = ChunkCacheClientWire.encodeHello();
            ClientPlayNetworking.send(new RawPayload(this.helloType, encoded));
            this.metrics.recordUpload(encoded.length);
            this.helloSent = true;
            this.helloFailureLogged = false;
        } catch (final RuntimeException exception) {
            this.nextHelloAttemptNanos = now + TimeUnit.SECONDS.toNanos(1L);
            if (!this.helloFailureLogged) {
                this.logger.warn("Failed to send the Purpur chunk cache hello; retrying", exception);
                this.helloFailureLogged = true;
            }
        }
    }

    void handleServerHello(final byte[] payload) {
        this.metrics.recordDownload(payload.length);
        try {
            final ChunkCacheClientWire.ServerHello decoded = ChunkCacheClientWire.decodeServerHello(payload);
            if (!decoded.materializedCacheEnabled()) {
                this.logger.info("Purpur chunk cache negotiation completed without materialized cache support");
                this.hello = decoded;
                this.store = null;
                clearPendingTransfers();
                return;
            }
            final ChunkCacheClientStore newStore = new ChunkCacheClientStore(
                this.cacheRoot,
                new ChunkCacheClientStore.SessionId(decoded.namespace(), decoded.worldEpoch(), decoded.antiXrayEpoch())
            );
            this.generation.incrementAndGet();
            clearPendingTransfers();
            this.hello = decoded;
            this.store = newStore;
            if (decoded.extendedViewDistanceEnabled()) {
                this.logger.info("Purpur extended view distance enabled up to {} chunks", decoded.maximumViewDistance());
            }
            executeStore(() -> {
                try {
                    newStore.prune();
                } catch (final IOException exception) {
                    this.logger.warn("Unable to prune Purpur client chunk cache", exception);
                }
            });
            this.logger.info(
                "Purpur chunk cache negotiated: protocol {}.{}, namespace={}, worldEpoch={}, antiXrayEpoch={}, frameBytes={}, window={}, resultTimeoutMillis={}",
                decoded.protocolMajor(), decoded.protocolMinor(), decoded.namespace(), decoded.worldEpoch(), decoded.antiXrayEpoch(),
                decoded.maxFrameBytes(), decoded.maxRequestsInFlight(), decoded.resultTimeoutMillis()
            );
        } catch (final IOException | RuntimeException exception) {
            this.logger.warn("Rejected Purpur chunk cache server hello", exception);
            reset();
        }
    }

    void handleDescriptor(final Minecraft client, final byte[] payload) {
        this.metrics.recordDownload(payload.length);
        final ChunkCacheClientWire.ServerHello currentHello = this.hello;
        final ChunkCacheClientStore currentStore = this.store;
        if (currentHello == null || currentStore == null || client.level == null) {
            return;
        }
        final ChunkCacheClientWire.Descriptor descriptor;
        try {
            descriptor = ChunkCacheClientWire.decodeDescriptor(payload);
            if (descriptor.worldEpoch() != currentHello.worldEpoch() || descriptor.antiXrayEpoch() != currentHello.antiXrayEpoch()
                || !descriptor.dimension().equals(client.level.dimension().identifier().toString())) {
                throw new IllegalArgumentException("descriptor does not match the active client world");
            }
        } catch (final RuntimeException exception) {
            this.logger.warn("Rejected Purpur chunk cache descriptor", exception);
            return;
        }

        if (this.pending.containsKey(descriptor.transferId())) {
            return;
        }
        cancelPendingAt(descriptor.chunkX(), descriptor.chunkZ());
        final int limit = Math.min(ChunkCacheClientProtocol.REQUEST_WINDOW, currentHello.maxRequestsInFlight());
        if (this.pending.size() >= limit) {
            return;
        }

        final long expectedGeneration = this.generation.get();
        final long now = System.nanoTime();
        final long timeoutNanos = pendingTimeoutNanos(currentHello);
        final PendingTransfer transfer = new PendingTransfer(
            descriptor,
            now,
            timeoutNanos,
            expectedGeneration,
            currentStore,
            client.level.registryAccess()
        );
        if (this.pending.putIfAbsent(descriptor.transferId(), transfer) != null) {
            return;
        }
        if (!executeStore(() -> {
            if (expectedGeneration != this.generation.get() || this.store != currentStore
                || this.pending.get(descriptor.transferId()) != transfer) {
                return;
            }
            ChunkCacheClientStore.RequestPlan plan;
            try {
                plan = currentStore.plan(descriptor);
            } catch (final IOException | RuntimeException exception) {
                this.logger.warn("Unable to inspect Purpur client chunk cache; requesting FULL", exception);
                plan = fullRequestPlan(descriptor);
            }
            final ChunkCacheClientStore.RequestPlan finalPlan = plan;
            try {
                client.execute(() -> prepareAndRequest(client, transfer, expectedGeneration, currentStore, finalPlan));
            } catch (final RuntimeException exception) {
                if (this.pending.remove(descriptor.transferId(), transfer)) {
                    transfer.applyFence().cancel();
                }
            }
        })) {
            // Disk work is optional. If its bounded lane is saturated, keep the protocol live by
            // bypassing local cache inspection and immediately requesting an authoritative FULL payload.
            prepareAndRequest(client, transfer, expectedGeneration, currentStore, fullRequestPlan(descriptor));
        }
    }

    private static ChunkCacheClientStore.RequestPlan fullRequestPlan(final ChunkCacheClientWire.Descriptor descriptor) {
        return new ChunkCacheClientStore.RequestPlan(
            new ChunkCacheClientWire.Request(descriptor.transferId(), ChunkCacheClientProtocol.REQUEST_FULL, null),
            null
        );
    }

    private void prepareAndRequest(
        final Minecraft client,
        final PendingTransfer transfer,
        final long expectedGeneration,
        final ChunkCacheClientStore expectedStore,
        final ChunkCacheClientStore.RequestPlan plan
    ) {
        final UUID transferId = transfer.descriptor().transferId();
        if (expectedGeneration != this.generation.get() || this.store != expectedStore || client.getConnection() == null
            || this.pending.get(transferId) != transfer) {
            if (this.pending.remove(transferId, transfer)) {
                transfer.applyFence().cancel();
            }
            return;
        }
        try {
            transfer.prepare(plan);
            final byte[] encoded = ChunkCacheClientWire.encodeRequest(plan.request());
            ClientPlayNetworking.send(new RawPayload(this.requestType, encoded));
            this.metrics.recordUpload(encoded.length);
            transfer.markRequested();
            transfer.noteProgress(System.nanoTime());
        } catch (final RuntimeException exception) {
            if (this.pending.remove(transferId, transfer)) {
                transfer.applyFence().cancel();
            }
            this.logger.warn("Unable to request Purpur chunk cache transfer", exception);
        }
    }

    void handleTransfer(final Minecraft client, final byte[] payload) {
        this.metrics.recordDownload(payload.length);
        final ChunkCacheClientWire.TransferFrame frame;
        try {
            frame = ChunkCacheClientWire.decodeTransferFrame(payload);
        } catch (final RuntimeException exception) {
            this.logger.warn("Rejected malformed Purpur chunk cache frame", exception);
            return;
        }
        final PendingTransfer transfer = this.pending.get(frame.transferId());
        if (transfer == null || transfer.assembler() == null || transfer.applyFence().isReady()) {
            return;
        }

        // Every frame is submitted from the client thread to one worker, preserving network order
        // without running inflate, delta reconstruction, hash verification, or packet decoding here.
        if (!executeTransfer(() -> processTransferFrame(client, transfer, frame))) {
            if (this.pending.remove(frame.transferId(), transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
            }
        } else {
            // Queueing a structurally valid frame is progress too: a busy worker must not make
            // an otherwise healthy transfer expire. The descriptor-time hard deadline still wins.
            transfer.noteProgress(System.nanoTime());
        }
    }

    private void processTransferFrame(
        final Minecraft client,
        final PendingTransfer transfer,
        final ChunkCacheClientWire.TransferFrame frame
    ) {
        if (this.pending.get(frame.transferId()) != transfer || transfer.applyFence().isReady() || transfer.workerFailed()) {
            return;
        }

        final Optional<byte[]> completed;
        try {
            completed = transfer.assembler().accept(frame);
        } catch (final RuntimeException exception) {
            transfer.markWorkerFailed();
            scheduleTransferFailure(client, transfer, "Purpur chunk cache transfer failed integrity checks", exception);
            return;
        }
        transfer.noteProgress(System.nanoTime());
        if (completed.isEmpty()) {
            return;
        }
        if (this.pending.get(frame.transferId()) != transfer || transfer.workerFailed()) {
            return;
        }

        final byte[] target = completed.get();
        final ClientboundLevelChunkWithLightPacket packet;
        try {
            packet = decodePacket(transfer.registryAccess(), transfer.descriptor(), target);
        } catch (final RuntimeException exception) {
            transfer.markWorkerFailed();
            scheduleTransferFailure(client, transfer, "Purpur chunk cache transfer failed packet decoding", exception);
            return;
        }
        transfer.noteProgress(System.nanoTime());
        if (!transfer.applyFence().markReady()) {
            return;
        }

        try {
            client.execute(() -> applyCompletedTransfer(client, transfer, target, packet));
        } catch (final RuntimeException exception) {
            if (this.pending.remove(frame.transferId(), transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
            }
            this.logger.warn("Unable to schedule verified Purpur chunk payload for apply", exception);
        }
    }

    private void applyCompletedTransfer(
        final Minecraft client,
        final PendingTransfer transfer,
        final byte[] target,
        final ClientboundLevelChunkWithLightPacket packet
    ) {
        final ChunkCacheClientWire.Descriptor descriptor = transfer.descriptor();
        final UUID transferId = descriptor.transferId();
        if (transfer.expectedGeneration() != this.generation.get()
            || transfer.store() != this.store
            || this.pending.get(transferId) != transfer
            || client.level == null
            || client.getConnection() == null
            || !descriptor.dimension().equals(client.level.dimension().identifier().toString())) {
            if (this.pending.remove(transferId, transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
            }
            return;
        }
        if (!transfer.applyFence().claim() || !this.pending.remove(transferId, transfer)) {
            return;
        }

        try {
            // All reconstruction and codec work is complete. Only the actual world mutation runs here.
            packet.handle(client.getConnection());
            sendResult(transferId, true);
            this.metrics.recordAppliedChunk(transfer.assembler().transferType(), target.length);
            executeStore(() -> {
                try {
                    transfer.store().commit(descriptor, target);
                } catch (final IOException | RuntimeException exception) {
                    this.logger.warn("Unable to persist verified Purpur chunk payload", exception);
                }
            });
        } catch (final RuntimeException exception) {
            sendResult(transferId, false);
            this.logger.warn("Purpur chunk cache transfer failed apply checks", exception);
        }
    }

    private void scheduleTransferFailure(
        final Minecraft client,
        final PendingTransfer transfer,
        final String message,
        final RuntimeException failure
    ) {
        try {
            client.execute(() -> {
                if (this.pending.remove(transfer.descriptor().transferId(), transfer)) {
                    transfer.applyFence().cancel();
                    sendResultIfRequested(transfer, false);
                }
                this.logger.warn(message, failure);
            });
        } catch (final RuntimeException schedulingFailure) {
            if (this.pending.remove(transfer.descriptor().transferId(), transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
            }
            schedulingFailure.addSuppressed(failure);
            this.logger.warn("Unable to schedule failed Purpur chunk transfer cleanup", schedulingFailure);
        }
    }

    void invalidateChunk(final int chunkX, final int chunkZ) {
        cancelPendingAt(chunkX, chunkZ);
    }

    void invalidateAllChunks() {
        cancelAllPending(true);
    }

    private static long pendingTimeoutNanos(final ChunkCacheClientWire.ServerHello hello) {
        if (!hello.transferResultEnabled()) {
            return java.util.concurrent.TimeUnit.SECONDS.toNanos(30L);
        }
        final long timeoutMillis = Math.max(250L, hello.resultTimeoutMillis() * 3L / 4L);
        return java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    }

    private void expirePending() {
        final long now = System.nanoTime();
        for (final var entry : this.pending.entrySet()) {
            final PendingTransfer transfer = entry.getValue();
            if (transfer.expired(now) && this.pending.remove(entry.getKey(), transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
                this.logger.warn("Expired incomplete Purpur chunk cache transfer {}", entry.getKey());
            }
        }
    }

    private void cancelPendingAt(final int chunkX, final int chunkZ) {
        for (final var entry : this.pending.entrySet()) {
            final PendingTransfer transfer = entry.getValue();
            final ChunkCacheClientWire.Descriptor descriptor = transfer.descriptor();
            if (descriptor.chunkX() == chunkX && descriptor.chunkZ() == chunkZ
                && this.pending.remove(entry.getKey(), transfer)) {
                transfer.applyFence().cancel();
                sendResultIfRequested(transfer, false);
            }
        }
    }

    private void clearPendingTransfers() {
        cancelAllPending(false);
    }

    private void cancelAllPending(final boolean reportFailure) {
        for (final var entry : this.pending.entrySet()) {
            final PendingTransfer transfer = entry.getValue();
            if (this.pending.remove(entry.getKey(), transfer)) {
                transfer.applyFence().cancel();
                if (reportFailure) {
                    sendResultIfRequested(transfer, false);
                }
            }
        }
    }

    private void sendResultIfRequested(final PendingTransfer transfer, final boolean success) {
        if (transfer.requested()) {
            sendResult(transfer.descriptor().transferId(), success);
        }
    }

    private boolean executeTransfer(final Runnable task) {
        return execute(this.transferExecutor, task);
    }

    private boolean executeStore(final Runnable task) {
        return execute(this.storeExecutor, task);
    }

    private static boolean execute(final ThreadPoolExecutor executor, final Runnable task) {
        try {
            executor.execute(task);
            return true;
        } catch (final RejectedExecutionException ignored) {
            return false;
        }
    }

    private void sendResult(final UUID transferId, final boolean success) {
        final ChunkCacheClientWire.ServerHello currentHello = this.hello;
        if (currentHello == null || !currentHello.transferResultEnabled()) {
            return;
        }
        try {
            final byte[] encoded = ChunkCacheClientWire.encodeResult(transferId, success);
            ClientPlayNetworking.send(new RawPayload(this.resultType, encoded));
            this.metrics.recordUpload(encoded.length);
        } catch (final RuntimeException exception) {
            this.logger.warn("Unable to send Purpur chunk cache transfer result", exception);
        }
    }

    private static ClientboundLevelChunkWithLightPacket decodePacket(
        final RegistryAccess registryAccess,
        final ChunkCacheClientWire.Descriptor descriptor,
        final byte[] payload
    ) {
        final ByteBuf inputBytes = Unpooled.wrappedBuffer(payload);
        final ByteBuf vanillaBytes = Unpooled.buffer(payload.length);
        try {
            final RegistryFriendlyByteBuf input = new RegistryFriendlyByteBuf(inputBytes, registryAccess);
            final int chunkX = input.readInt();
            final int chunkZ = input.readInt();
            if (chunkX != descriptor.chunkX() || chunkZ != descriptor.chunkZ()) {
                throw new IllegalArgumentException("chunk coordinates do not match descriptor");
            }
            final ClientboundLevelChunkPacketData chunkData = new ClientboundLevelChunkPacketData(input, chunkX, chunkZ);
            if (!input.readBoolean()) {
                throw new IllegalArgumentException("protocol 1.2 client requires server light data");
            }
            final ClientboundLightUpdatePacketData lightData = new ClientboundLightUpdatePacketData(input, chunkX, chunkZ);
            if (input.isReadable()) {
                throw new IllegalArgumentException("trailing custom chunk payload data");
            }

            final RegistryFriendlyByteBuf vanilla = new RegistryFriendlyByteBuf(vanillaBytes, registryAccess);
            vanilla.writeInt(chunkX);
            vanilla.writeInt(chunkZ);
            chunkData.write(vanilla);
            lightData.write(vanilla);
            final ClientboundLevelChunkWithLightPacket packet = ClientboundLevelChunkWithLightPacket.STREAM_CODEC.decode(vanilla);
            if (vanilla.isReadable()) {
                throw new IllegalArgumentException("vanilla chunk codec left trailing data");
            }
            if (packet.getX() != descriptor.chunkX() || packet.getZ() != descriptor.chunkZ()) {
                throw new IllegalArgumentException("decoded vanilla chunk coordinates do not match descriptor");
            }
            return packet;
        } finally {
            inputBytes.release();
            vanillaBytes.release();
        }
    }

    @Override
    public void close() {
        reset();
        this.transferExecutor.shutdownNow();
        this.storeExecutor.shutdownNow();
    }

    ChunkCacheClientMetrics.Snapshot metrics() {
        return this.metrics.snapshot();
    }

    boolean isNegotiated() {
        return this.hello != null;
    }

    private static final class PendingTransfer {
        private final ChunkCacheClientWire.Descriptor descriptor;
        private final ChunkCacheTransferDeadline deadline;
        private final long expectedGeneration;
        private final ChunkCacheClientStore store;
        private final RegistryAccess registryAccess;
        private final ChunkCacheApplyFence applyFence = new ChunkCacheApplyFence();
        private volatile ChunkCacheClientTransferAssembler assembler;
        private volatile boolean requested;
        private volatile boolean workerFailed;

        private PendingTransfer(
            final ChunkCacheClientWire.Descriptor descriptor,
            final long startedNanos,
            final long timeoutNanos,
            final long expectedGeneration,
            final ChunkCacheClientStore store,
            final RegistryAccess registryAccess
        ) {
            this.descriptor = descriptor;
            this.deadline = new ChunkCacheTransferDeadline(startedNanos, timeoutNanos);
            this.expectedGeneration = expectedGeneration;
            this.store = store;
            this.registryAccess = registryAccess;
        }

        private void prepare(final ChunkCacheClientStore.RequestPlan plan) {
            if (this.assembler != null) {
                throw new IllegalStateException("transfer was already prepared");
            }
            this.assembler = new ChunkCacheClientTransferAssembler(this.descriptor, plan);
        }

        private void markRequested() {
            this.requested = true;
        }

        private ChunkCacheClientWire.Descriptor descriptor() {
            return this.descriptor;
        }

        private boolean expired(final long now) {
            return this.deadline.isExpired(now);
        }

        private void noteProgress(final long now) {
            this.deadline.noteProgress(now);
        }

        private long expectedGeneration() {
            return this.expectedGeneration;
        }

        private ChunkCacheClientStore store() {
            return this.store;
        }

        private RegistryAccess registryAccess() {
            return this.registryAccess;
        }

        private ChunkCacheApplyFence applyFence() {
            return this.applyFence;
        }

        private ChunkCacheClientTransferAssembler assembler() {
            return this.assembler;
        }

        private boolean requested() {
            return this.requested;
        }

        private void markWorkerFailed() {
            this.workerFailed = true;
        }

        private boolean workerFailed() {
            return this.workerFailed;
        }
    }
}
