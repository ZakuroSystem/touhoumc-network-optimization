package org.purpurmc.purpur.chunkcache.client;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

record ChunkCacheClientDelta(int leafSize, int targetLength, List<Leaf> leaves) {
    private static final int FORMAT_VERSION = 1;

    ChunkCacheClientDelta {
        if (leafSize < ChunkCacheClientHashTree.MIN_LEAF_SIZE || leafSize > ChunkCacheClientHashTree.MAX_LEAF_SIZE
            || Integer.bitCount(leafSize) != 1 || targetLength < 0 || targetLength > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid delta metadata");
        }
        leaves = List.copyOf(leaves);
        int previous = -1;
        for (final Leaf leaf : leaves) {
            if (leaf.index() <= previous || leaf.index() < 0 || leaf.data.length > leafSize) {
                throw new IllegalArgumentException("invalid delta leaf ordering");
            }
            final long offset = (long) leaf.index() * leafSize;
            if (offset + leaf.data.length > targetLength) {
                throw new IllegalArgumentException("delta leaf exceeds target");
            }
            previous = leaf.index();
        }
    }

    static ChunkCacheClientDelta decode(final byte[] encoded) {
        if (encoded == null || encoded.length == 0 || encoded.length > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid encoded delta length");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded))) {
            if (input.readUnsignedByte() != FORMAT_VERSION) {
                throw new IllegalArgumentException("unsupported delta version");
            }
            final int leafSize = input.readInt();
            final int targetLength = input.readInt();
            final int count = input.readInt();
            final int maximumLeaves = ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES / ChunkCacheClientHashTree.MIN_LEAF_SIZE + 1;
            if (count < 0 || count > maximumLeaves) {
                throw new IllegalArgumentException("invalid delta leaf count");
            }
            final List<Leaf> leaves = new ArrayList<>(count);
            for (int entry = 0; entry < count; entry++) {
                final int index = input.readInt();
                final int length = input.readInt();
                if (length < 0 || length > leafSize || length > input.available()) {
                    throw new IllegalArgumentException("invalid delta leaf length");
                }
                leaves.add(new Leaf(index, input.readNBytes(length)));
            }
            if (input.available() != 0) {
                throw new IllegalArgumentException("trailing delta data");
            }
            return new ChunkCacheClientDelta(leafSize, targetLength, leaves);
        } catch (final IOException exception) {
            throw new IllegalArgumentException("malformed delta", exception);
        }
    }

    byte[] apply(final byte[] base) {
        if (base == null || base.length > ChunkCacheClientProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid delta base");
        }
        final byte[] target = Arrays.copyOf(base, this.targetLength);
        for (final Leaf leaf : this.leaves) {
            final int offset = Math.multiplyExact(leaf.index(), this.leafSize);
            System.arraycopy(leaf.data, 0, target, offset, leaf.data.length);
        }
        return target;
    }

    record Leaf(int index, byte[] data) {
        Leaf {
            if (data == null) {
                throw new IllegalArgumentException("delta leaf data required");
            }
            data = data.clone();
        }

        @Override
        public byte[] data() {
            return this.data.clone();
        }
    }
}
