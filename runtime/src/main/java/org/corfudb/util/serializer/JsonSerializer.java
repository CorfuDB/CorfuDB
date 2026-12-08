package org.corfudb.util.serializer;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.ByteBufOutputStream;
import lombok.extern.slf4j.Slf4j;
import org.corfudb.runtime.CorfuRuntime;
import org.corfudb.runtime.object.ICorfuSMR;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.util.UUID;

/**
 * JSON serializer backed by Gson that stores the runtime class name in the wire format.
 *
 * <p><b>GraalVM native-image compatibility note:</b>
 * The {@code deserialize} path calls {@code Class.forName(className)} where {@code className}
 * is read from the serialized payload at runtime. Because the set of possible class names is
 * open-ended, this cannot be statically enumerated in {@code reflect-config.json} and the
 * serializer is therefore <em>not supported</em> in native-image mode.
 *
 * <p>In native-image deployments, application objects that would otherwise flow through
 * this serializer should instead use Protobuf or Kryo with statically-registered classes.
 */
@Slf4j
public class JsonSerializer implements ISerializer {
    private final byte type;

    private static final Gson gson = new GsonBuilder()
            .create();

    public JsonSerializer(byte type) {
        this.type = type;
    }

    /**
     * Returns {@code true} when running inside or building a GraalVM native image.
     * GraalVM sets {@code org.graalvm.nativeimage.imagecode} to {@code "runtime"} at
     * execution time and {@code "buildtime"} during image generation.
     */
    private static boolean isNativeImage() {
        return System.getProperty("org.graalvm.nativeimage.imagecode") != null;
    }

    @Override
    public byte getType() {
        return type;
    }

    /**
     * Deserialize an object from a given byte buffer.
     *
     * @param b The bytebuf to deserialize.
     * @return The deserialized object.
     */
    @Override
    public Object deserialize(ByteBuf b, CorfuRuntime rt) {
        if (isNativeImage()) {
            throw new UnsupportedOperationException(
                    "JsonSerializer.deserialize() is not supported in GraalVM native-image mode. "
                    + "Migrate application objects to Protobuf or Kryo serialization.");
        }

        int classNameLength = b.readShort();
        byte[] classNameBytes = new byte[classNameLength];
        b.readBytes(classNameBytes, 0, classNameLength);
        String className = new String(classNameBytes);
        if (className.equals("null")) {
            return null;
        } else if (className.equals("CorfuObject")) {
            int smrClassNameLength = b.readShort();
            byte[] smrClassNameBytes = new byte[smrClassNameLength];
            b.readBytes(smrClassNameBytes, 0, smrClassNameLength);
            String smrClassName = new String(smrClassNameBytes);
            try {
                return rt.getObjectsView().build()
                        .setStreamID(new UUID(b.readLong(), b.readLong()))
                        .setType((Class<? extends ICorfuSMR>) Class.forName(smrClassName))
                        .open();
            } catch (ClassNotFoundException cnfe) {
                log.error("Exception during deserialization!", cnfe);
                throw new RuntimeException(cnfe);
            }
        } else {
            try (ByteBufInputStream bbis = new ByteBufInputStream(b)) {
                try (InputStreamReader r = new InputStreamReader(bbis)) {
                    return gson.fromJson(r, Class.forName(className));
                }
            } catch (IOException | ClassNotFoundException ie) {
                log.error("Exception during deserialization!", ie);
                throw new RuntimeException(ie);
            }
        }
    }

    /**
     * Serialize an object into a given byte buffer.
     *
     * @param o The object to serialize.
     * @param b The bytebuf to serialize it into.
     */
    @Override
    public void serialize(Object o, ByteBuf b) {
        String className = o == null ? "null" : o.getClass().getName();
        byte[] classNameBytes = className.getBytes();
        b.writeShort(classNameBytes.length);
        b.writeBytes(classNameBytes);
        if (o == null) {
            return;
        }
        try (ByteBufOutputStream bbos = new ByteBufOutputStream(b)) {
            try (OutputStreamWriter osw = new OutputStreamWriter(bbos)) {
                gson.toJson(o, o.getClass(), osw);
            }
        } catch (IOException ie) {
            log.error("Exception during serialization!", ie);
        }
    }
}
