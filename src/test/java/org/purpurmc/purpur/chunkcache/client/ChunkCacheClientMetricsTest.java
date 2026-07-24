package org.purpurmc.purpur.chunkcache.client;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class ChunkCacheClientMetricsTest {
    @Test
    void computesTrafficAndSavings() {
        final ChunkCacheClientMetrics metrics = new ChunkCacheClientMetrics();
        metrics.recordUpload(50L);
        metrics.recordDownload(250L);
        metrics.recordAppliedChunk(ChunkCacheClientProtocol.TRANSFER_HIT, 1_000L);
        metrics.recordAppliedChunk(ChunkCacheClientProtocol.TRANSFER_DELTA, 500L);
        metrics.recordAppliedChunk(ChunkCacheClientProtocol.TRANSFER_FULL, 250L);

        final ChunkCacheClientMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(50L, snapshot.uploadBytes());
        assertEquals(250L, snapshot.downloadBytes());
        assertEquals(1_750L, snapshot.uncachedDownloadBytes());
        assertEquals(1_500L, snapshot.savedDownloadBytes());
        assertEquals(1_450L, snapshot.netSavedBytes());
        assertEquals(300L, snapshot.totalBytes());
        assertEquals(1L, snapshot.hits());
        assertEquals(1L, snapshot.deltaTransfers());
        assertEquals(1L, snapshot.fullTransfers());

        metrics.reset();
        assertEquals(0L, metrics.snapshot().totalBytes());
    }
}
