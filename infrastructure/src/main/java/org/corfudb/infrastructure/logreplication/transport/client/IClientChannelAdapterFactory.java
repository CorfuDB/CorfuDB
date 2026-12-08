package org.corfudb.infrastructure.logreplication.transport.client;

import org.corfudb.infrastructure.logreplication.infrastructure.ClusterDescriptor;
import org.corfudb.infrastructure.logreplication.runtime.LogReplicationClientRouter;

/**
 * SPI factory for {@link IClientChannelAdapter} implementations.
 *
 * <p>Implementations must be registered via {@code META-INF/services/}
 * ({@link IClientChannelAdapterFactory}) so that {@link java.util.ServiceLoader}
 * can discover them without {@code URLClassLoader}.
 */
public interface IClientChannelAdapterFactory {

    /**
     * Returns the canonical class name of the {@link IClientChannelAdapter} this factory produces.
     *
     * @return canonical class name of the adapter
     */
    String getAdapterClassName();

    /**
     * Creates and returns a configured {@link IClientChannelAdapter}.
     *
     * @param localClusterId          unique identifier of the local cluster
     * @param remoteClusterDescriptor descriptor of the remote (standby) cluster
     * @param router                  the router that the adapter will forward received messages to
     * @return a new adapter instance
     */
    IClientChannelAdapter create(String localClusterId,
                                 ClusterDescriptor remoteClusterDescriptor,
                                 LogReplicationClientRouter router);
}
