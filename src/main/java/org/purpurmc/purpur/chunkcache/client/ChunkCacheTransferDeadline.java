package org.purpurmc.purpur.chunkcache.client;

import java.util.concurrent.atomic.AtomicLong;

/** A sliding transfer deadline with a descriptor-time absolute limit. */
final class ChunkCacheTransferDeadline {
    static final long MAX_TIMEOUT_MULTIPLIER = 4L;

    private final long timeoutNanos;
    private final long hardDeadlineNanos;
    private final AtomicLong deadlineNanos;

    ChunkCacheTransferDeadline(final long startedNanos, final long timeoutNanos) {
        if (timeoutNanos <= 0L) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        this.timeoutNanos = timeoutNanos;
        this.deadlineNanos = new AtomicLong(startedNanos + timeoutNanos);
        this.hardDeadlineNanos = startedNanos + Math.multiplyExact(timeoutNanos, MAX_TIMEOUT_MULTIPLIER);
    }

    void noteProgress(final long now) {
        final long extended = now + this.timeoutNanos;
        final long candidate = extended - this.hardDeadlineNanos >= 0L ? this.hardDeadlineNanos : extended;
        while (true) {
            final long current = this.deadlineNanos.get();
            if (candidate - current <= 0L || this.deadlineNanos.compareAndSet(current, candidate)) {
                return;
            }
        }
    }

    boolean isExpired(final long now) {
        return now - this.deadlineNanos.get() >= 0L;
    }

    long deadlineNanos() {
        return this.deadlineNanos.get();
    }

    long hardDeadlineNanos() {
        return this.hardDeadlineNanos;
    }
}
