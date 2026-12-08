package org.corfudb.infrastructure.logreplication.infrastructure.plugins;

import org.corfudb.runtime.CorfuRuntime;

/**
 * SPI factory for {@link ISnapshotSyncPlugin} implementations.
 *
 * <p>Implementations must be registered via {@code META-INF/services/}
 * ({@link ISnapshotSyncPluginFactory}) so that {@link java.util.ServiceLoader}
 * can discover them without {@code URLClassLoader}.
 */
public interface ISnapshotSyncPluginFactory {

    /**
     * Returns the canonical class name of the {@link ISnapshotSyncPlugin} this factory produces.
     *
     * @return canonical class name of the plugin
     */
    String getPluginClassName();

    /**
     * Creates and returns an initialized {@link ISnapshotSyncPlugin}.
     *
     * @param runtime the CorfuRuntime the plugin may use for store access
     * @return a new plugin instance
     */
    ISnapshotSyncPlugin create(CorfuRuntime runtime);
}
