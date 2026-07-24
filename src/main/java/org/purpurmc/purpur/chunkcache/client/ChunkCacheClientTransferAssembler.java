package org.purpurmc.purpur.chunkcache.client;

import java.util.Arrays;
import java.util.Optional;

final class ChunkCacheClientTransferAssembler {
    private final ChunkCacheClientWire.Descriptor descriptor;
    private final ChunkCacheClientStore.RequestPlan plan;
    private ChunkCacheClientWire.TransferFrame metadata;
    private byte[][] parts;
    private int receivedParts;
    private int receivedBytes;
    private boolean completed;

    ChunkCacheClientTransferAssembler(
        final ChunkCacheClientWire.Descriptor descriptor,
        final ChunkCacheClientStore.RequestPlan plan
    ) {
        if (descriptor == null || plan == null || !descriptor.transferId().equals(plan.request().transferId())) {
            throw new IllegalArgumentException("descriptor and request plan must match");
        }
        this.descriptor = descriptor;
        this.plan = plan;
    }

    synchronized Optional<byte[]> accept(final ChunkCacheClientWire.TransferFrame frame) {
        if (this.completed) {
            throw new IllegalStateException("transfer already completed");
        }
        final byte[] frameData = frame == null ? null : frame.dataInternal();
        validateFrame(frame, frameData);
        if (this.metadata == null) {
            this.metadata = frame;
            this.parts = new byte[frame.total()][];
        } else {
            validateConsistentMetadata(frame);
        }

        final byte[] previous = this.parts[frame.sequence()];
        if (previous != null) {
            if (!Arrays.equals(previous, frameData)) {
                throw new IllegalArgumentException("conflicting duplicate transfer frame");
            }
            return Optional.empty();
        }
        this.parts[frame.sequence()] = frameData;
        this.receivedParts++;
        this.receivedBytes = Math.addExact(this.receivedBytes, frameData.length);
        if (this.receivedBytes > frame.compressedLength()) {
            throw new IllegalArgumentException("transfer data exceeds declared compressed length");
        }
        if (this.receivedParts != this.parts.length) {
            return Optional.empty();
        }
        if (this.receivedBytes != frame.compressedLength()) {
            throw new IllegalArgumentException("transfer data is incomplete");
        }

        final byte[] compressed = new byte[this.receivedBytes];
        int offset = 0;
        for (final byte[] part : this.parts) {
            if (part == null) {
                throw new IllegalArgumentException("missing transfer frame");
            }
            System.arraycopy(part, 0, compressed, offset, part.length);
            offset += part.length;
        }
        final byte[] target = reconstruct(frame, compressed);
        verifyTarget(target);
        this.completed = true;
        this.parts = null;
        return Optional.of(target);
    }

    synchronized int transferType() {
        return this.metadata == null ? -1 : this.metadata.type();
    }

    private void validateFrame(final ChunkCacheClientWire.TransferFrame frame, final byte[] frameData) {
        if (frame == null || !frame.transferId().equals(this.descriptor.transferId())
            || frame.revision() != this.descriptor.revision()
            || !ChunkCacheClientHashes.equal(frame.targetHashInternal(), this.descriptor.contentHashInternal())) {
            throw new IllegalArgumentException("transfer frame does not match descriptor");
        }
        final int requestMode = this.plan.request().mode();
        switch (frame.type()) {
            case ChunkCacheClientProtocol.TRANSFER_HIT -> {
                if (requestMode != ChunkCacheClientProtocol.REQUEST_HIT || frame.total() != 1 || frame.sequence() != 0
                    || frame.uncompressedLength() != 0 || frame.compressedLength() != 0 || frameData.length != 0
                    || frame.baseHashInternal() == null
                    || !ChunkCacheClientHashes.equal(frame.baseHashInternal(), this.descriptor.contentHashInternal())) {
                    throw new IllegalArgumentException("invalid HIT transfer");
                }
            }
            case ChunkCacheClientProtocol.TRANSFER_FULL -> {
                if (requestMode == ChunkCacheClientProtocol.REQUEST_HIT || frame.baseHashInternal() != null
                    || frame.uncompressedLength() != this.descriptor.payloadLength() || frame.compressedLength() <= 0) {
                    throw new IllegalArgumentException("invalid FULL transfer");
                }
            }
            case ChunkCacheClientProtocol.TRANSFER_DELTA -> {
                if (requestMode != ChunkCacheClientProtocol.REQUEST_DELTA || frame.baseHashInternal() == null
                    || !ChunkCacheClientHashes.equal(frame.baseHashInternal(), this.plan.request().baseHashInternal())
                    || frame.uncompressedLength() <= 0 || frame.compressedLength() <= 0) {
                    throw new IllegalArgumentException("invalid DELTA transfer");
                }
            }
            default -> throw new IllegalArgumentException("unknown transfer type");
        }
    }

    private void validateConsistentMetadata(final ChunkCacheClientWire.TransferFrame frame) {
        if (frame.type() != this.metadata.type() || frame.total() != this.metadata.total()
            || frame.revision() != this.metadata.revision()
            || frame.uncompressedLength() != this.metadata.uncompressedLength()
            || frame.compressedLength() != this.metadata.compressedLength()
            || !ChunkCacheClientHashes.equal(frame.targetHashInternal(), this.metadata.targetHashInternal())
            || !nullableHashEqual(frame.baseHashInternal(), this.metadata.baseHashInternal())) {
            throw new IllegalArgumentException("inconsistent transfer frame metadata");
        }
    }

    private byte[] reconstruct(final ChunkCacheClientWire.TransferFrame frame, final byte[] compressed) {
        return switch (frame.type()) {
            case ChunkCacheClientProtocol.TRANSFER_HIT -> {
                final byte[] target = this.plan.basePayload();
                if (target == null) {
                    throw new IllegalArgumentException("HIT target is unavailable");
                }
                yield target;
            }
            case ChunkCacheClientProtocol.TRANSFER_FULL -> ChunkCacheClientCompression.inflate(
                compressed,
                frame.uncompressedLength(),
                ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
            );
            case ChunkCacheClientProtocol.TRANSFER_DELTA -> {
                final byte[] encodedDelta = ChunkCacheClientCompression.inflate(
                    compressed,
                    frame.uncompressedLength(),
                    ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
                );
                final ChunkCacheClientDelta delta = ChunkCacheClientDelta.decode(encodedDelta);
                if (delta.leafSize() != this.descriptor.leafSize() || delta.targetLength() != this.descriptor.payloadLength()) {
                    throw new IllegalArgumentException("delta metadata does not match descriptor");
                }
                final byte[] base = this.plan.basePayloadInternal();
                if (base == null) {
                    throw new IllegalArgumentException("DELTA base is unavailable");
                }
                yield delta.apply(base);
            }
            default -> throw new IllegalArgumentException("unknown transfer type");
        };
    }

    private void verifyTarget(final byte[] target) {
        if (target.length != this.descriptor.payloadLength()
            || !ChunkCacheClientHashes.equal(ChunkCacheClientHashes.sha256(target), this.descriptor.contentHashInternal())
            || !ChunkCacheClientHashes.equal(
                ChunkCacheClientHashTree.root(target, this.descriptor.leafSize()),
                this.descriptor.rootHashInternal()
            )) {
            throw new IllegalArgumentException("reconstructed target failed integrity verification");
        }
    }

    private static boolean nullableHashEqual(final byte[] left, final byte[] right) {
        return left == null ? right == null : right != null && ChunkCacheClientHashes.equal(left, right);
    }
}
