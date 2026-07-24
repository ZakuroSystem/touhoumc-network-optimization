package org.purpurmc.purpur.chunkcache.client;

import java.io.ByteArrayOutputStream;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

final class ChunkCacheClientCompression {
    private ChunkCacheClientCompression() {
    }

    static byte[] inflate(final byte[] input, final int expectedLength, final int maximumLength) {
        if (input == null || input.length > ChunkCacheClientProtocol.MAX_COMPRESSED_BYTES
            || expectedLength < 0 || expectedLength > maximumLength) {
            throw new IllegalArgumentException("invalid compressed payload metadata");
        }
        final Inflater inflater = new Inflater();
        try {
            inflater.setInput(input);
            final ByteArrayOutputStream output = new ByteArrayOutputStream(expectedLength);
            final byte[] buffer = new byte[8192];
            while (!inflater.finished()) {
                final int written;
                try {
                    written = inflater.inflate(buffer);
                } catch (final DataFormatException exception) {
                    throw new IllegalArgumentException("malformed compressed payload", exception);
                }
                if (written == 0) {
                    if (inflater.needsDictionary() || inflater.needsInput()) {
                        throw new IllegalArgumentException("truncated compressed payload");
                    }
                    throw new IllegalArgumentException("inflater stopped before finishing");
                }
                if (output.size() + written > maximumLength) {
                    throw new IllegalArgumentException("inflated payload exceeds limit");
                }
                output.write(buffer, 0, written);
            }
            final byte[] result = output.toByteArray();
            if (result.length != expectedLength || inflater.getRemaining() != 0) {
                throw new IllegalArgumentException("compressed payload length mismatch");
            }
            return result;
        } finally {
            inflater.end();
        }
    }
}
