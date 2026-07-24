package org.purpurmc.purpur.chunkcache.client;

import java.util.ArrayList;
import java.util.List;

final class ChunkCacheClientHashTree {
    static final int MIN_LEAF_SIZE = 1024;
    static final int MAX_LEAF_SIZE = 64 * 1024;

    private ChunkCacheClientHashTree() {
    }

    static byte[] root(final byte[] content, final int leafSize) {
        if (content == null || leafSize < MIN_LEAF_SIZE || leafSize > MAX_LEAF_SIZE || Integer.bitCount(leafSize) != 1) {
            throw new IllegalArgumentException("invalid hash tree input");
        }
        final int leafCount = Math.max(1, (content.length + leafSize - 1) / leafSize);
        List<byte[]> level = new ArrayList<>(leafCount);
        for (int index = 0; index < leafCount; index++) {
            final int offset = index * leafSize;
            final int length = Math.max(0, Math.min(leafSize, content.length - offset));
            level.add(ChunkCacheClientHashes.leaf(index, content, offset, length));
        }
        while (level.size() > 1) {
            final List<byte[]> parents = new ArrayList<>((level.size() + 1) / 2);
            for (int index = 0; index < level.size(); index += 2) {
                final byte[] left = level.get(index);
                final byte[] right = index + 1 < level.size() ? level.get(index + 1) : left;
                parents.add(ChunkCacheClientHashes.parent(left, right));
            }
            level = parents;
        }
        return level.getFirst();
    }
}
