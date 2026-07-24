package org.purpurmc.purpur.chunkcache.client.mixin;

import net.minecraft.client.Options;
import org.objectweb.asm.Opcodes;
import org.purpurmc.purpur.chunkcache.client.ChunkCacheClientProtocol;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.ModifyArg;
import org.spongepowered.asm.mixin.injection.Slice;

@Mixin(Options.class)
abstract class OptionsMixin {
    @ModifyArg(
        method = "<init>",
        slice = @Slice(
            from = @At(value = "CONSTANT", args = "stringValue=options.renderDistance"),
            to = @At(
                value = "FIELD",
                target = "Lnet/minecraft/client/Options;renderDistance:Lnet/minecraft/client/OptionInstance;",
                opcode = Opcodes.PUTFIELD
            )
        ),
        at = @At(
            value = "INVOKE",
            target = "Lnet/minecraft/client/OptionInstance$IntRange;<init>(IIZ)V"
        ),
        index = 1,
        require = 1,
        allow = 1
    )
    private int purpur$extendRenderDistanceMaximum(final int vanillaMaximum) {
        return ChunkCacheClientProtocol.MAX_SUPPORTED_VIEW_DISTANCE;
    }
}
