package org.corfudb.infrastructure.logreplication.infrastructure.plugins;

import org.corfudb.runtime.CorfuRuntime;

/**
 * SPI factory for {@link ILogReplicationVersionAdapter} implementations.
 *
 * <p>Implementations must be registered via {@code META-INF/services/}
 * ({@link ILogReplicationVersionAdapterFactory}) so that {@link java.util.ServiceLoader}
 * can discover them without {@code URLClassLoader}.
 */
public interface ILogReplicationVersionAdapterFactory {

    /**
     * Returns the canonical class name of the {@link ILogReplicationVersionAdapter} this
     * factory produces.
     *
     * @return canonical class name of the adapter
     */
    String getAdapterClassName();

    /**
     * Creates and returns an initialized {@link ILogReplicationVersionAdapter}.
     *
     * @param runtime the CorfuRuntime the adapter may use for store access
     * @return a new adapter instance
     */
    ILogReplicationVersionAdapter create(CorfuRuntime runtime);
}
