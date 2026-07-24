package org.purpurmc.purpur.chunkcache.client;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

final class ChunkCacheClientWire {
    private static final int WIRE_VERSION = 1;

    private ChunkCacheClientWire() {
    }

    static byte[] encodeHello() {
        final ByteArrayOutputStream output = new ByteArrayOutputStream(32);
        writeVarInt(output, ChunkCacheClientProtocol.PROTOCOL_MAJOR);
        writeVarInt(output, ChunkCacheClientProtocol.PROTOCOL_MINOR);
        writeVarLong(output, ChunkCacheClientProtocol.CLIENT_FEATURES);
        writeVarInt(output, ChunkCacheClientProtocol.MAX_FRAME_BYTES);
        writeVarInt(output, ChunkCacheClientProtocol.REQUEST_WINDOW);
        output.write(2); // MEDIUM disk batch class
        output.write(0); // client lighting is deliberately not advertised
        writeVarInt(output, ChunkCacheClientProtocol.CACHE_SCHEMA_VERSION);
        writeVarInt(output, ChunkCacheClientProtocol.MAX_SUPPORTED_VIEW_DISTANCE);
        return output.toByteArray();
    }

    static ServerHello decodeServerHello(final byte[] encoded) {
        final VarInput input = new VarInput(encoded, 192);
        final int protocolMajor = input.readVarInt();
        final int protocolMinor = input.readVarInt();
        final long enabledFeatures = input.readVarLong();
        final UUID namespace = input.readUuid();
        final long worldEpoch = input.readVarLong();
        final long antiXrayEpoch = input.readVarLong();
        final int hashAlgorithm = input.readUnsignedByte();
        final int maxFrameBytes = input.readVarInt();
        final int maxRequestsInFlight = input.readVarInt();
        final int resultTimeoutMillis = protocolMinor >= 2 ? input.readVarInt() : 0;
        final int maximumViewDistance = protocolMinor >= 3
            ? input.readVarInt()
            : ChunkCacheClientProtocol.VANILLA_MAX_VIEW_DISTANCE;
        final ServerHello hello = new ServerHello(
            protocolMajor,
            protocolMinor,
            enabledFeatures,
            namespace,
            worldEpoch,
            antiXrayEpoch,
            hashAlgorithm,
            maxFrameBytes,
            maxRequestsInFlight,
            resultTimeoutMillis,
            maximumViewDistance
        );
        input.requireEnd();
        return hello;
    }

    static Descriptor decodeDescriptor(final byte[] encoded) {
        return readFixed(encoded, ChunkCacheClientProtocol.MAX_FRAME_BYTES, input -> {
            requireVersion(input);
            return new Descriptor(
                readUuid(input),
                readString(input),
                input.readInt(),
                input.readInt(),
                input.readLong(),
                input.readLong(),
                input.readLong(),
                input.readBoolean(),
                input.readInt(),
                input.readInt(),
                readHash(input),
                readHash(input)
            );
        });
    }

    static byte[] encodeRequest(final Request request) {
        return writeFixed(output -> {
            output.writeByte(WIRE_VERSION);
            writeUuid(output, request.transferId());
            output.writeByte(request.mode());
            output.writeBoolean(request.baseHash() != null);
            if (request.baseHash() != null) {
                output.write(request.baseHash());
            }
        });
    }

    static byte[] encodeResult(final UUID transferId, final boolean success) {
        if (transferId == null) {
            throw new IllegalArgumentException("transferId is required");
        }
        return writeFixed(output -> {
            output.writeByte(WIRE_VERSION);
            writeUuid(output, transferId);
            output.writeByte(success ? 0 : 1);
        });
    }

    static TransferFrame decodeTransferFrame(final byte[] encoded) {
        return readFixed(encoded, ChunkCacheClientProtocol.MAX_FRAME_BYTES, input -> {
            requireVersion(input);
            final UUID transferId = readUuid(input);
            final int type = input.readUnsignedByte();
            final int sequence = input.readUnsignedShort();
            final int total = input.readUnsignedShort();
            final long revision = input.readLong();
            final byte[] baseHash = input.readBoolean() ? readHash(input) : null;
            final byte[] targetHash = readHash(input);
            final int uncompressedLength = input.readInt();
            final int compressedLength = input.readInt();
            final int partLength = input.readInt();
            if (partLength < 0 || partLength > input.available()) {
                throw new IllegalArgumentException("invalid transfer part length");
            }
            return new TransferFrame(
                transferId,
                type,
                sequence,
                total,
                revision,
                baseHash,
                targetHash,
                uncompressedLength,
                compressedLength,
                input.readNBytes(partLength)
            );
        });
    }

    private static byte[] writeFixed(final FixedWriter writer) {
        try {
            final ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
            try (DataOutputStream output = new DataOutputStream(bytes)) {
                writer.write(output);
            }
            return bytes.toByteArray();
        } catch (final IOException exception) {
            throw new IllegalStateException("unable to encode request", exception);
        }
    }

    private static <T> T readFixed(final byte[] encoded, final int maximumLength, final FixedReader<T> reader) {
        if (encoded == null || encoded.length == 0 || encoded.length > maximumLength) {
            throw new IllegalArgumentException("invalid wire payload length");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded))) {
            final T result = reader.read(input);
            if (input.available() != 0) {
                throw new IllegalArgumentException("trailing wire data");
            }
            return result;
        } catch (final IOException exception) {
            throw new IllegalArgumentException("malformed wire payload", exception);
        }
    }

    private static void requireVersion(final DataInputStream input) throws IOException {
        if (input.readUnsignedByte() != WIRE_VERSION) {
            throw new IllegalArgumentException("unsupported wire version");
        }
    }

    private static UUID readUuid(final DataInputStream input) throws IOException {
        return new UUID(input.readLong(), input.readLong());
    }

    private static void writeUuid(final DataOutputStream output, final UUID value) throws IOException {
        output.writeLong(value.getMostSignificantBits());
        output.writeLong(value.getLeastSignificantBits());
    }

    private static byte[] readHash(final DataInputStream input) throws IOException {
        final byte[] hash = input.readNBytes(ChunkCacheClientProtocol.SHA_256_BYTES);
        ChunkCacheClientHashes.requireHash(hash);
        return hash;
    }

    private static String readString(final DataInputStream input) throws IOException {
        final int length = input.readUnsignedShort();
        if (length == 0 || length > 256 || length > input.available()) {
            throw new IllegalArgumentException("invalid UTF-8 string length");
        }
        final byte[] bytes = input.readNBytes(length);
        try {
            return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
        } catch (final CharacterCodingException exception) {
            throw new IllegalArgumentException("malformed UTF-8 string", exception);
        }
    }

    private static void writeVarInt(final ByteArrayOutputStream output, int value) {
        do {
            int current = value & 0x7F;
            value >>>= 7;
            if (value != 0) {
                current |= 0x80;
            }
            output.write(current);
        } while (value != 0);
    }

    private static void writeVarLong(final ByteArrayOutputStream output, long value) {
        do {
            int current = (int) (value & 0x7F);
            value >>>= 7;
            if (value != 0L) {
                current |= 0x80;
            }
            output.write(current);
        } while (value != 0L);
    }

    record ServerHello(
        int protocolMajor,
        int protocolMinor,
        long enabledFeatures,
        UUID namespace,
        long worldEpoch,
        long antiXrayEpoch,
        int hashAlgorithm,
        int maxFrameBytes,
        int maxRequestsInFlight,
        int resultTimeoutMillis,
        int maximumViewDistance
    ) {
        ServerHello {
            if (protocolMajor != ChunkCacheClientProtocol.PROTOCOL_MAJOR || protocolMinor < 0
                || namespace == null || worldEpoch < 0L || antiXrayEpoch < 0L
                || hashAlgorithm < ChunkCacheClientProtocol.HASH_NONE || hashAlgorithm > ChunkCacheClientProtocol.HASH_SHA_256
                || maxFrameBytes < ChunkCacheClientProtocol.MIN_FRAME_BYTES || maxFrameBytes > ChunkCacheClientProtocol.MAX_FRAME_BYTES
                || maxRequestsInFlight < 1 || maxRequestsInFlight > 256
                || maximumViewDistance < (protocolMinor >= 4
                    ? ChunkCacheClientProtocol.MIN_VIEW_DISTANCE
                    : ChunkCacheClientProtocol.VANILLA_MAX_VIEW_DISTANCE)
                || maximumViewDistance > ChunkCacheClientProtocol.MAX_SUPPORTED_VIEW_DISTANCE) {
                throw new IllegalArgumentException("invalid server hello");
            }
            if (protocolMinor >= 2) {
                if (resultTimeoutMillis < ChunkCacheClientProtocol.MIN_RESULT_TIMEOUT_MILLIS
                    || resultTimeoutMillis > ChunkCacheClientProtocol.MAX_RESULT_TIMEOUT_MILLIS) {
                    throw new IllegalArgumentException("invalid server result timeout");
                }
            } else if (resultTimeoutMillis != 0) {
                throw new IllegalArgumentException("legacy server hello carried a result timeout");
            }
            if (protocolMinor < 3 && maximumViewDistance != ChunkCacheClientProtocol.VANILLA_MAX_VIEW_DISTANCE) {
                throw new IllegalArgumentException("legacy server hello carried an extended view distance");
            }
        }

        boolean materializedCacheEnabled() {
            return protocolMinor >= 1
                && hashAlgorithm == ChunkCacheClientProtocol.HASH_SHA_256
                && (enabledFeatures & ChunkCacheClientProtocol.FEATURE_MATERIALIZED_CACHE) != 0L
                && (enabledFeatures & ChunkCacheClientProtocol.FEATURE_HASH_TREE) != 0L;
        }

        boolean transferResultEnabled() {
            return protocolMinor >= 2
                && resultTimeoutMillis >= ChunkCacheClientProtocol.MIN_RESULT_TIMEOUT_MILLIS
                && (enabledFeatures & ChunkCacheClientProtocol.FEATURE_TRANSFER_RESULT) != 0L;
        }

        boolean holderFreeViewEnabled() {
            return protocolMinor >= 3
                && materializedCacheEnabled()
                && (enabledFeatures & ChunkCacheClientProtocol.FEATURE_HOLDER_FREE_VIEW) != 0L;
        }

        boolean extendedViewDistanceEnabled() {
            return holderFreeViewEnabled()
                && (protocolMinor >= 4 || maximumViewDistance > ChunkCacheClientProtocol.VANILLA_MAX_VIEW_DISTANCE)
                && (enabledFeatures & ChunkCacheClientProtocol.FEATURE_EXTENDED_VIEW_DISTANCE) != 0L;
        }
    }

    record Descriptor(
        UUID transferId,
        String dimension,
        int chunkX,
        int chunkZ,
        long revision,
        long worldEpoch,
        long antiXrayEpoch,
        boolean includesLight,
        int payloadLength,
        int leafSize,
        byte[] contentHash,
        byte[] rootHash
    ) {
        Descriptor {
            if (transferId == null || dimension == null || dimension.isBlank() || revision < 1L
                || worldEpoch < 0L || antiXrayEpoch < 0L || !includesLight
                || payloadLength <= 0 || payloadLength > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
                || leafSize < ChunkCacheClientHashTree.MIN_LEAF_SIZE || leafSize > ChunkCacheClientHashTree.MAX_LEAF_SIZE
                || Integer.bitCount(leafSize) != 1) {
                throw new IllegalArgumentException("invalid descriptor");
            }
            ChunkCacheClientHashes.requireHash(contentHash);
            ChunkCacheClientHashes.requireHash(rootHash);
            contentHash = contentHash.clone();
            rootHash = rootHash.clone();
        }

        @Override public byte[] contentHash() { return this.contentHash.clone(); }
        @Override public byte[] rootHash() { return this.rootHash.clone(); }
        byte[] contentHashInternal() { return this.contentHash; }
        byte[] rootHashInternal() { return this.rootHash; }
    }

    record Request(UUID transferId, int mode, byte[] baseHash) {
        Request {
            if (transferId == null || mode < ChunkCacheClientProtocol.REQUEST_HIT || mode > ChunkCacheClientProtocol.REQUEST_DELTA) {
                throw new IllegalArgumentException("invalid request");
            }
            if ((mode == ChunkCacheClientProtocol.REQUEST_HIT || mode == ChunkCacheClientProtocol.REQUEST_DELTA) && baseHash == null) {
                throw new IllegalArgumentException("request requires base hash");
            }
            if (mode == ChunkCacheClientProtocol.REQUEST_FULL && baseHash != null) {
                throw new IllegalArgumentException("full request forbids base hash");
            }
            if (baseHash != null) {
                ChunkCacheClientHashes.requireHash(baseHash);
                baseHash = baseHash.clone();
            }
        }

        @Override public byte[] baseHash() { return this.baseHash == null ? null : this.baseHash.clone(); }
        byte[] baseHashInternal() { return this.baseHash; }
    }

    record TransferFrame(
        UUID transferId,
        int type,
        int sequence,
        int total,
        long revision,
        byte[] baseHash,
        byte[] targetHash,
        int uncompressedLength,
        int compressedLength,
        byte[] data
    ) {
        TransferFrame {
            if (transferId == null || type < ChunkCacheClientProtocol.TRANSFER_HIT || type > ChunkCacheClientProtocol.TRANSFER_DELTA
                || sequence < 0 || total < 1 || sequence >= total || revision < 1L
                || uncompressedLength < 0 || uncompressedLength > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES
                || compressedLength < 0 || compressedLength > ChunkCacheClientProtocol.MAX_COMPRESSED_BYTES
                || data == null || data.length > compressedLength) {
                throw new IllegalArgumentException("invalid transfer frame");
            }
            if (baseHash != null) {
                ChunkCacheClientHashes.requireHash(baseHash);
                baseHash = baseHash.clone();
            }
            ChunkCacheClientHashes.requireHash(targetHash);
            targetHash = targetHash.clone();
            data = data.clone();
        }

        @Override public byte[] baseHash() { return this.baseHash == null ? null : this.baseHash.clone(); }
        @Override public byte[] targetHash() { return this.targetHash.clone(); }
        @Override public byte[] data() { return this.data.clone(); }
        byte[] baseHashInternal() { return this.baseHash; }
        byte[] targetHashInternal() { return this.targetHash; }
        byte[] dataInternal() { return this.data; }
    }

    private static final class VarInput {
        private final byte[] data;
        private int index;

        private VarInput(final byte[] data, final int maximumLength) {
            if (data == null || data.length == 0 || data.length > maximumLength) {
                throw new IllegalArgumentException("invalid variable wire payload length");
            }
            this.data = data;
        }

        private int readUnsignedByte() {
            if (this.index >= this.data.length) {
                throw new IllegalArgumentException("truncated variable wire payload");
            }
            return this.data[this.index++] & 0xFF;
        }

        private int readVarInt() {
            int result = 0;
            for (int byteIndex = 0; byteIndex < 5; byteIndex++) {
                final int current = readUnsignedByte();
                result |= (current & 0x7F) << (byteIndex * 7);
                if ((current & 0x80) == 0) {
                    return result;
                }
            }
            throw new IllegalArgumentException("VarInt too long");
        }

        private long readVarLong() {
            long result = 0L;
            for (int byteIndex = 0; byteIndex < 10; byteIndex++) {
                final int current = readUnsignedByte();
                result |= (long) (current & 0x7F) << (byteIndex * 7);
                if ((current & 0x80) == 0) {
                    return result;
                }
            }
            throw new IllegalArgumentException("VarLong too long");
        }

        private UUID readUuid() {
            if (this.data.length - this.index < 16) {
                throw new IllegalArgumentException("truncated UUID");
            }
            final ByteBuffer buffer = ByteBuffer.wrap(this.data, this.index, 16);
            this.index += 16;
            return new UUID(buffer.getLong(), buffer.getLong());
        }

        private void requireEnd() {
            if (this.index != this.data.length) {
                throw new IllegalArgumentException("trailing variable wire data");
            }
        }
    }

    @FunctionalInterface private interface FixedWriter { void write(DataOutputStream output) throws IOException; }
    @FunctionalInterface private interface FixedReader<T> { T read(DataInputStream input) throws IOException; }
}
