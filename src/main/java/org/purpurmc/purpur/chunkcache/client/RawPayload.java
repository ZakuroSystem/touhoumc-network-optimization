package org.purpurmc.purpur.chunkcache.client;

import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.protocol.common.custom.CustomPacketPayload;

record RawPayload(CustomPacketPayload.Type<RawPayload> payloadType, byte[] data) implements CustomPacketPayload {
    RawPayload {
        if (payloadType == null || data == null) {
            throw new IllegalArgumentException("payload type and data are required");
        }
        data = data.clone();
    }

    static StreamCodec<RegistryFriendlyByteBuf, RawPayload> codec(
        final CustomPacketPayload.Type<RawPayload> type,
        final int maximumBytes
    ) {
        return new StreamCodec<>() {
            @Override
            public RawPayload decode(final RegistryFriendlyByteBuf buffer) {
                final int length = buffer.readableBytes();
                if (length <= 0 || length > maximumBytes) {
                    throw new IllegalArgumentException("invalid raw payload length");
                }
                final byte[] data = new byte[length];
                buffer.readBytes(data);
                return new RawPayload(type, data);
            }

            @Override
            public void encode(final RegistryFriendlyByteBuf buffer, final RawPayload value) {
                if (value.payloadType() != type || value.data.length == 0 || value.data.length > maximumBytes) {
                    throw new IllegalArgumentException("invalid raw payload");
                }
                buffer.writeBytes(value.data);
            }
        };
    }

    @Override
    public byte[] data() {
        return this.data.clone();
    }

    byte[] dataInternal() {
        return this.data;
    }

    @Override
    public Type<? extends CustomPacketPayload> type() {
        return this.payloadType;
    }
}
