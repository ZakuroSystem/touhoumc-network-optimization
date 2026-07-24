package org.purpurmc.purpur.chunkcache.client;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coordinates transfer completion, authoritative vanilla packets, and the client-thread apply.
 * A completed transfer may be applied exactly once, and cancellation always wins until apply is claimed.
 */
final class ChunkCacheApplyFence {
    private static final int RECEIVING = 0;
    private static final int READY = 1;
    private static final int CLAIMED = 2;
    private static final int CANCELLED = 3;

    private final AtomicInteger state = new AtomicInteger(RECEIVING);

    boolean markReady() {
        return this.state.compareAndSet(RECEIVING, READY);
    }

    boolean claim() {
        return this.state.compareAndSet(READY, CLAIMED);
    }

    boolean cancel() {
        while (true) {
            final int current = this.state.get();
            if (current == CLAIMED || current == CANCELLED) {
                return false;
            }
            if (this.state.compareAndSet(current, CANCELLED)) {
                return true;
            }
        }
    }

    boolean isReady() {
        return this.state.get() == READY;
    }
}
