package org.purpurmc.purpur.chunkcache.client;

import java.util.concurrent.atomic.LongAdder;

final class ChunkCacheClientMetrics {
    private final LongAdder uploadBytes = new LongAdder();
    private final LongAdder downloadBytes = new LongAdder();
    private final LongAdder uncachedDownloadBytes = new LongAdder();
    private final LongAdder hits = new LongAdder();
    private final LongAdder fullTransfers = new LongAdder();
    private final LongAdder deltaTransfers = new LongAdder();

    void recordUpload(final long bytes) {
        if (bytes > 0L) {
            this.uploadBytes.add(bytes);
        }
    }

    void recordDownload(final long bytes) {
        if (bytes > 0L) {
            this.downloadBytes.add(bytes);
        }
    }

    void recordAppliedChunk(final int transferType, final long uncachedBytes) {
        if (uncachedBytes > 0L) {
            this.uncachedDownloadBytes.add(uncachedBytes);
        }
        switch (transferType) {
            case ChunkCacheClientProtocol.TRANSFER_HIT -> this.hits.increment();
            case ChunkCacheClientProtocol.TRANSFER_FULL -> this.fullTransfers.increment();
            case ChunkCacheClientProtocol.TRANSFER_DELTA -> this.deltaTransfers.increment();
            default -> {
            }
        }
    }

    Snapshot snapshot() {
        return new Snapshot(
            this.uploadBytes.sum(),
            this.downloadBytes.sum(),
            this.uncachedDownloadBytes.sum(),
            this.hits.sum(),
            this.fullTransfers.sum(),
            this.deltaTransfers.sum()
        );
    }

    void reset() {
        this.uploadBytes.reset();
        this.downloadBytes.reset();
        this.uncachedDownloadBytes.reset();
        this.hits.reset();
        this.fullTransfers.reset();
        this.deltaTransfers.reset();
    }

    record Snapshot(
        long uploadBytes,
        long downloadBytes,
        long uncachedDownloadBytes,
        long hits,
        long fullTransfers,
        long deltaTransfers
    ) {
        long savedDownloadBytes() {
            return Math.max(0L, this.uncachedDownloadBytes - this.downloadBytes);
        }

        double savedPercent() {
            return this.uncachedDownloadBytes == 0L
                ? 0.0D
                : Math.min(100.0D, savedDownloadBytes() * 100.0D / this.uncachedDownloadBytes);
        }

        long netSavedBytes() {
            return Math.max(0L, savedDownloadBytes() - this.uploadBytes);
        }

        long totalBytes() {
            final long result = this.uploadBytes + this.downloadBytes;
            return result < 0L ? Long.MAX_VALUE : result;
        }
    }
}
