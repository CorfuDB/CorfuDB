package org.corfudb.protocols.wireprotocol;

import com.google.common.reflect.TypeToken;
import io.netty.buffer.ByteBuf;

import java.util.Map;

/**
 * Created by mwei on 8/9/16.
 */
public interface ITypedEnum<T extends Enum<T>>  {

    TypeToken<?> getComponentType();

    byte asByte();

    /**
     * Returns the reverse lookup map from wire byte to enum constant.
     *
     * <p>Each implementing enum returns its own static {@code typeMap} field, avoiding reflective
     * {@code getDeclaredField("typeMap")} lookups in {@code CorfuProtocolCommon.fromBuffer()}.
     *
     * @return map from serialized byte tag to enum constant
     */
    Map<Byte, T> getTypeMap();

    default void doSerialize(ByteBuf buf) {
        buf.writeByte(this.asByte());
    }
}
