package org.purpurmc.purpur.chunkcache.client;

import java.util.Locale;
import net.fabricmc.api.ClientModInitializer;
import net.fabricmc.fabric.api.client.command.v2.ClientCommandManager;
import net.fabricmc.fabric.api.client.command.v2.ClientCommandRegistrationCallback;
import net.fabricmc.fabric.api.client.event.lifecycle.v1.ClientLifecycleEvents;
import net.fabricmc.fabric.api.client.event.lifecycle.v1.ClientTickEvents;
import net.fabricmc.fabric.api.client.networking.v1.ClientPlayConnectionEvents;
import net.fabricmc.fabric.api.client.networking.v1.ClientPlayNetworking;
import net.fabricmc.fabric.api.client.rendering.v1.hud.HudElementRegistry;
import net.fabricmc.fabric.api.networking.v1.PayloadTypeRegistry;
import net.fabricmc.loader.api.FabricLoader;
import net.minecraft.client.DeltaTracker;
import net.minecraft.client.Minecraft;
import net.minecraft.client.gui.GuiGraphics;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.common.custom.CustomPacketPayload;
import net.minecraft.resources.Identifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class PurpurChunkCacheClient implements ClientModInitializer {
    private static final Logger LOGGER = LoggerFactory.getLogger("PurpurChunkCacheClient");
    private static volatile ChunkCacheClientSession activeSession;
    private static volatile boolean hudVisible = true;

    private static final CustomPacketPayload.Type<RawPayload> HELLO_C2S = type(ChunkCacheClientProtocol.HELLO_C2S);
    private static final CustomPacketPayload.Type<RawPayload> HELLO_S2C = type(ChunkCacheClientProtocol.HELLO_S2C);
    private static final CustomPacketPayload.Type<RawPayload> REQUEST_C2S = type(ChunkCacheClientProtocol.REQUEST_C2S);
    private static final CustomPacketPayload.Type<RawPayload> RESULT_C2S = type(ChunkCacheClientProtocol.RESULT_C2S);
    private static final CustomPacketPayload.Type<RawPayload> DESCRIPTOR_S2C = type(ChunkCacheClientProtocol.DESCRIPTOR_S2C);
    private static final CustomPacketPayload.Type<RawPayload> TRANSFER_S2C = type(ChunkCacheClientProtocol.TRANSFER_S2C);

    private final ChunkCacheClientSession session = new ChunkCacheClientSession(
        LOGGER,
        FabricLoader.getInstance().getConfigDir().resolve("purpur-chunk-cache"),
        HELLO_C2S,
        REQUEST_C2S,
        RESULT_C2S
    );

    @Override
    public void onInitializeClient() {
        activeSession = this.session;
        PayloadTypeRegistry.playC2S().register(HELLO_C2S, RawPayload.codec(HELLO_C2S, 128));
        PayloadTypeRegistry.playC2S().register(REQUEST_C2S, RawPayload.codec(REQUEST_C2S, 96));
        PayloadTypeRegistry.playC2S().register(RESULT_C2S, RawPayload.codec(RESULT_C2S, ChunkCacheClientProtocol.MAX_RESULT_BYTES));
        PayloadTypeRegistry.playS2C().register(HELLO_S2C, RawPayload.codec(HELLO_S2C, 192));
        PayloadTypeRegistry.playS2C().register(DESCRIPTOR_S2C, RawPayload.codec(DESCRIPTOR_S2C, ChunkCacheClientProtocol.MAX_FRAME_BYTES));
        PayloadTypeRegistry.playS2C().register(TRANSFER_S2C, RawPayload.codec(TRANSFER_S2C, ChunkCacheClientProtocol.MAX_FRAME_BYTES));

        ClientPlayNetworking.registerGlobalReceiver(
            HELLO_S2C,
            (payload, context) -> context.client().execute(() -> this.session.handleServerHello(payload.dataInternal()))
        );
        ClientPlayNetworking.registerGlobalReceiver(
            DESCRIPTOR_S2C,
            (payload, context) -> context.client().execute(() -> this.session.handleDescriptor(context.client(), payload.dataInternal()))
        );
        ClientPlayNetworking.registerGlobalReceiver(
            TRANSFER_S2C,
            (payload, context) -> context.client().execute(() -> this.session.handleTransfer(context.client(), payload.dataInternal()))
        );

        ClientPlayConnectionEvents.JOIN.register((handler, sender, client) -> this.session.reset());
        ClientPlayConnectionEvents.DISCONNECT.register((handler, client) -> this.session.reset());
        ClientTickEvents.END_CLIENT_TICK.register(this.session::tick);
        ClientCommandRegistrationCallback.EVENT.register((dispatcher, registryAccess) -> dispatcher.register(
            ClientCommandManager.literal("purpurnetstats")
                .executes(context -> {
                    sendStats(context.getSource()::sendFeedback);
                    return 1;
                })
                .then(ClientCommandManager.literal("hud").executes(context -> {
                    hudVisible = !hudVisible;
                    context.getSource().sendFeedback(Component.literal(
                        "Purpur通信統計HUD: " + (hudVisible ? "表示" : "非表示")
                    ));
                    return 1;
                }))
        ));
        HudElementRegistry.addLast(
            Identifier.fromNamespaceAndPath("purpur_chunk_cache", "network_statistics"),
            PurpurChunkCacheClient::renderStats
        );
        ClientLifecycleEvents.CLIENT_STOPPING.register(client -> {
            activeSession = null;
            this.session.close();
        });
    }

    public static void invalidatePendingChunk(final int chunkX, final int chunkZ) {
        final ChunkCacheClientSession current = activeSession;
        if (current != null) {
            current.invalidateChunk(chunkX, chunkZ);
        }
    }

    public static void invalidateAllPendingChunks() {
        final ChunkCacheClientSession current = activeSession;
        if (current != null) {
            current.invalidateAllChunks();
        }
    }

    private static void renderStats(final GuiGraphics graphics, final DeltaTracker tickCounter) {
        final Minecraft client = Minecraft.getInstance();
        final ChunkCacheClientSession current = activeSession;
        if (!hudVisible || current == null || !current.isNegotiated()
            || client.getConnection() == null || client.options.hideGui) {
            return;
        }
        final ChunkCacheClientMetrics.Snapshot stats = current.metrics();
        final int color = 0xFFF0F0F0;
        final int savedColor = stats.savedDownloadBytes() > 0L ? 0xFF55FF55 : color;
        graphics.drawString(
            client.font,
            "Purpur Cache  saved " + formatBytes(stats.savedDownloadBytes())
                + " (" + String.format(Locale.ROOT, "%.1f", stats.savedPercent()) + "%)",
            5,
            5,
            savedColor,
            true
        );
        graphics.drawString(
            client.font,
            "\u2193 " + formatBytes(stats.downloadBytes())
                + " / uncached " + formatBytes(stats.uncachedDownloadBytes())
                + "  \u2191 " + formatBytes(stats.uploadBytes()),
            5,
            16,
            color,
            true
        );
        graphics.drawString(
            client.font,
            "hit/delta/full " + stats.hits() + "/" + stats.deltaTransfers() + "/" + stats.fullTransfers(),
            5,
            27,
            color,
            true
        );
    }

    private static void sendStats(final java.util.function.Consumer<Component> feedback) {
        final ChunkCacheClientSession current = activeSession;
        if (current == null || !current.isNegotiated()) {
            feedback.accept(Component.literal("対応PurpurサーバーとのChunk Cache交渉は完了していません。"));
            return;
        }
        final ChunkCacheClientMetrics.Snapshot stats = current.metrics();
        feedback.accept(Component.literal("Purpur Chunk Cache 通信統計"));
        feedback.accept(Component.literal(
            " 受信: " + formatBytes(stats.downloadBytes())
                + " / キャッシュなし相当: " + formatBytes(stats.uncachedDownloadBytes())
        ));
        feedback.accept(Component.literal(
            " 節約: " + formatBytes(stats.savedDownloadBytes())
                + " (" + String.format(Locale.ROOT, "%.1f", stats.savedPercent()) + "%)"
                + " / 送信: " + formatBytes(stats.uploadBytes())
                + " / 使用合計: " + formatBytes(stats.totalBytes())
        ));
        feedback.accept(Component.literal(
            " 双方向の実質節約: " + formatBytes(stats.netSavedBytes())
                + "（送信分はプロトコル付加量として差し引き）"
        ));
        feedback.accept(Component.literal(
            " HIT/差分/全量: " + stats.hits() + "/" + stats.deltaTransfers() + "/" + stats.fullTransfers()
                + "  HUD切替: /purpurnetstats hud"
        ));
    }

    private static String formatBytes(final long bytes) {
        if (bytes < 1024L) {
            return bytes + " B";
        }
        if (bytes < 1024L * 1024L) {
            return String.format(Locale.ROOT, "%.1f KiB", bytes / 1024.0D);
        }
        if (bytes < 1024L * 1024L * 1024L) {
            return String.format(Locale.ROOT, "%.1f MiB", bytes / (1024.0D * 1024.0D));
        }
        return String.format(Locale.ROOT, "%.2f GiB", bytes / (1024.0D * 1024.0D * 1024.0D));
    }

    private static CustomPacketPayload.Type<RawPayload> type(final String value) {
        final int separator = value.indexOf(':');
        return new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(
            value.substring(0, separator),
            value.substring(separator + 1)
        ));
    }
}
