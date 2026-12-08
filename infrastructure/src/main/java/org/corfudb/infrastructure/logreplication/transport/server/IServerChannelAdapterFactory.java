package org.corfudb.infrastructure.logreplication.transport.server;

import org.corfudb.infrastructure.ServerContext;
import org.corfudb.infrastructure.logreplication.runtime.LogReplicationServerRouter;

/**
 * SPI factory for {@link IServerChannelAdapter} implementations.
 *
 * <p>Implementations must be registered via {@code META-INF/services/}
 * ({@link IServerChannelAdapterFactory}) so that {@link java.util.ServiceLoader}
 * can discover them without {@code URLClassLoader}.
 */
public interface IServerChannelAdapterFactory {

    /**
     * Returns the canonical class name of the {@link IServerChannelAdapter} this factory produces.
     *
     * @return canonical class name of the adapter
     */
    String getAdapterClassName();

    /**
     * Creates and returns a configured {@link IServerChannelAdapter}.
     *
     * @param serverContext context carrying server configuration
     * @param router        the router that the adapter will forward received messages to
     * @return a new adapter instance
     */
    IServerChannelAdapter create(ServerContext serverContext, LogReplicationServerRouter router);
}
