package org.purpurmc.purpur.chunkcache.client;

public final class ChunkCacheClientProtocol {
    static final int PROTOCOL_MAJOR = 1;
    static final int PROTOCOL_MINOR = 5;
    static final int CACHE_SCHEMA_VERSION = 1;

    static final long FEATURE_NEGOTIATION = 1L << 0;
    static final long FEATURE_MATERIALIZED_CACHE = 1L << 1;
    static final long FEATURE_HASH_TREE = 1L << 2;
    static final long FEATURE_TRANSFER_RESULT = 1L << 4;
    static final long FEATURE_HOLDER_FREE_VIEW = 1L << 5;
    static final long FEATURE_EXTENDED_VIEW_DISTANCE = 1L << 6;
    static final long CLIENT_FEATURES = FEATURE_NEGOTIATION | FEATURE_MATERIALIZED_CACHE | FEATURE_HASH_TREE
        | FEATURE_TRANSFER_RESULT | FEATURE_HOLDER_FREE_VIEW | FEATURE_EXTENDED_VIEW_DISTANCE;
    static final int VANILLA_MAX_VIEW_DISTANCE = 32;
    static final int MIN_VIEW_DISTANCE = 2;
    public static final int MAX_SUPPORTED_VIEW_DISTANCE = 127;

    static final int HASH_NONE = 0;
    static final int HASH_SHA_256 = 1;
    static final int SHA_256_BYTES = 32;

    static final int MIN_FRAME_BYTES = 4 * 1024;
    static final int MAX_FRAME_BYTES = 32_000;
    static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
    static final int MAX_COMPRESSED_BYTES = MAX_PAYLOAD_BYTES + 64 * 1024;
    static final int REQUEST_WINDOW = 8;
    static final int MAX_RESULT_BYTES = 32;
    static final int MIN_RESULT_TIMEOUT_MILLIS = 1_000;
    static final int MAX_RESULT_TIMEOUT_MILLIS = 120_000;

    static final int REQUEST_HIT = 0;
    static final int REQUEST_FULL = 1;
    static final int REQUEST_DELTA = 2;
    static final int TRANSFER_HIT = 0;
    static final int TRANSFER_FULL = 1;
    static final int TRANSFER_DELTA = 2;

    static final String HELLO_C2S = "purpur:chunk_cache_hello_c2s";
    static final String HELLO_S2C = "purpur:chunk_cache_hello_s2c";
    static final String REQUEST_C2S = "purpur:chunk_cache_request";
    static final String RESULT_C2S = "purpur:chunk_cache_result";
    static final String DESCRIPTOR_S2C = "purpur:chunk_cache_descriptor";
    static final String TRANSFER_S2C = "purpur:chunk_cache_transfer";

    private ChunkCacheClientProtocol() {
    }
}
