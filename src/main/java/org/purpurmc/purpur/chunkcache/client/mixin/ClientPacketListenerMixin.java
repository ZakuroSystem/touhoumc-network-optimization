package org.purpurmc.purpur.chunkcache.client.mixin;

import net.minecraft.client.multiplayer.ClientPacketListener;
import net.minecraft.network.protocol.game.ClientboundForgetLevelChunkPacket;
import net.minecraft.network.protocol.game.ClientboundLevelChunkWithLightPacket;
import net.minecraft.network.protocol.game.ClientboundRespawnPacket;
import org.purpurmc.purpur.chunkcache.client.PurpurChunkCacheClient;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;

@Mixin(ClientPacketListener.class)
abstract class ClientPacketListenerMixin {
    @Inject(method = "handleLevelChunkWithLight", at = @At("TAIL"))
    private void purpur$invalidateAfterVanillaChunk(
        final ClientboundLevelChunkWithLightPacket packet,
        final CallbackInfo callbackInfo
    ) {
        PurpurChunkCacheClient.invalidatePendingChunk(packet.getX(), packet.getZ());
    }

    @Inject(method = "handleForgetLevelChunk", at = @At("TAIL"))
    private void purpur$invalidateAfterForgetChunk(
        final ClientboundForgetLevelChunkPacket packet,
        final CallbackInfo callbackInfo
    ) {
        PurpurChunkCacheClient.invalidatePendingChunk(packet.pos().x, packet.pos().z);
    }

    @Inject(method = "handleRespawn", at = @At("TAIL"))
    private void purpur$invalidateAfterRespawn(
        final ClientboundRespawnPacket packet,
        final CallbackInfo callbackInfo
    ) {
        PurpurChunkCacheClient.invalidateAllPendingChunks();
    }
}
