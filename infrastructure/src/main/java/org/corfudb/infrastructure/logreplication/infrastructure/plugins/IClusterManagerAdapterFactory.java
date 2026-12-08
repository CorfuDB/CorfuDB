package org.corfudb.infrastructure.logreplication.infrastructure.plugins;

/**
 * SPI factory for {@link CorfuReplicationClusterManagerAdapter} implementations.
 *
 * <p>Implementations must be registered via {@code META-INF/services/}
 * ({@link IClusterManagerAdapterFactory}) so that {@link java.util.ServiceLoader}
 * can discover them without {@code URLClassLoader}.
 */
public interface IClusterManagerAdapterFactory {

    /**
     * Returns the canonical class name of the {@link CorfuReplicationClusterManagerAdapter}
     * this factory produces.
     *
     * @return canonical class name of the adapter
     */
    String getAdapterClassName();

    /**
     * Creates and returns an initialized {@link CorfuReplicationClusterManagerAdapter}.
     *
     * @return a new cluster manager adapter instance
     */
    CorfuReplicationClusterManagerAdapter create();
}
