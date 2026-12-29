/**
 * Copyright 2014 Daniel Caldeweyher
 * Copyright 2013 Simeon Malchev
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.vibur.dbcp.pool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.HookHolder.ConnHooksAccessor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.vibur.dbcp.util.JdbcUtils.chainSQLException;
import static org.vibur.dbcp.util.JdbcUtils.initLoginTimeout;
import static org.vibur.dbcp.util.JdbcUtils.quietClose;
import static org.vibur.dbcp.util.JdbcUtils.validateOrInitialize;

/**
 * The object factory which controls the lifecycle of the underlying JDBC Connections: creates them,
 * validates them if needed, and destroys them. Used by {@link org.vibur.dbcp.ViburDBCPDataSource}.
 *
 * <p>This {@code ConnectionFactory} is a versioned factory which creates versioned JDBC Connection
 * wrappers {@code ConnHolder(s)}. The version of each {@link ConnHolder} created by the factory is the same
 * as the version of the factory at the moment of the object creation.
 *
 * @see Hook
 * @see DefaultHook
 *
 * @author Simeon Malchev
 * @author Daniel Caldeweyher
 */
public class ConnectionFactory implements ViburObjectFactory {

    private static final Logger logger = LoggerFactory.getLogger(ConnectionFactory.class);

    private final ViburConfig config;
    private final ConnHooksAccessor connHooksAccessor;
    private final AtomicInteger version = new AtomicInteger(1);

    /**
     * Instantiates this object factory.
     *
     * @param config the ViburConfig from which will initialize
     * @throws ViburDBCPException if cannot successfully initialize/configure the underlying SQL system
     */
    public ConnectionFactory(ViburConfig config) throws ViburDBCPException {
        this.config = config;
        this.connHooksAccessor = (ConnHooksAccessor) config.getConnHooks();
        initLoginTimeout(config);
    }

    @Override
    public ConnHolder create() throws ViburDBCPException {
        return create(config.getConnector());
    }

    @Override
    public ConnHolder create(Connector connector) throws ViburDBCPException {
        Connection rawConnection = null;
        SQLException sqlException = null;
        var startNanoTime = System.nanoTime();

        try {
            rawConnection = requireNonNull(connector.connect());

        } catch (SQLException e) {
            sqlException = e;
            logger.debug("Couldn't create rawConnection", e);
        }

        return postCreate(rawConnection, sqlException, startNanoTime);
    }

    private ConnHolder postCreate(Connection rawConnection, SQLException sqlException, long startNanoTime) throws ViburDBCPException {
        var onInit = connHooksAccessor.onInit();
        var currentNanoTime = onInit.length > 0 || config.getConnectionIdleLimitInSeconds() >= 0 ? System.nanoTime() : 0L;

        if (onInit.length > 0) {
            try {
                var takenNanos = currentNanoTime - startNanoTime;
                for (var hook : onInit) {
                    hook.on(rawConnection, takenNanos);
                }
            } catch (SQLException e) {
                quietClose(rawConnection);
                sqlException = chainSQLException(sqlException, e);
            }
            currentNanoTime = 0L;
        }

        if (sqlException != null) {
            throw new ViburDBCPException(sqlException);
        }

        logger.debug("Created rawConnection {}", rawConnection);
        var idleNanoTime = config.getConnectionIdleLimitInSeconds() >= 0
                ? (currentNanoTime != 0L ? currentNanoTime : (currentNanoTime = System.nanoTime())) : 0L;
        return prepareTracking(new ConnHolder(rawConnection, version(), idleNanoTime), currentNanoTime);
    }

    @Override
    public boolean readyToTake(ConnHolder connHolder) {
        if (connHolder.version() != version()) {
            return false;
        }

        var currentNanoTime = 0L;
        var idleLimit = config.getConnectionIdleLimitInSeconds();
        if (idleLimit >= 0) {
            currentNanoTime = System.nanoTime();
            var idleNanos = currentNanoTime - connHolder.getRestoredNanoTime();
            if (NANOSECONDS.toSeconds(idleNanos) >= idleLimit) {
                if (!validateOrInitialize(connHolder.rawConnection(), config.getTestConnectionQuery(), config)) {
                    logger.debug("Couldn't validate rawConnection {}", connHolder.rawConnection());
                    return false;
                }
                currentNanoTime = 0L;
            }
        }

        prepareTracking(connHolder, currentNanoTime);
        return true;
    }

    @Override
    public boolean readyToRestore(ConnHolder connHolder) {
        var onClose = connHooksAccessor.onClose();
        var currentNanoTime = onClose.length > 0 || config.getConnectionIdleLimitInSeconds() >= 0 ? System.nanoTime() : 0;

        var startNanoTime = connHolder.getTakenNanoTime();
        clearTracking(connHolder); // we don't want to keep the tracking objects references

        if (onClose.length > 0) {
            var rawConnection = connHolder.rawConnection();
            try {
                var takenNanos = currentNanoTime - startNanoTime;
                for (var hook : onClose) {
                    hook.on(rawConnection, takenNanos);
                }
            } catch (SQLException e) {
                logger.debug("Couldn't reset rawConnection {}", rawConnection, e);
                return false;
            }
        }

        if (config.getConnectionIdleLimitInSeconds() >= 0) {
            connHolder.setRestoredNanoTime(currentNanoTime);
        }
        return true;
    }

    private ConnHolder prepareTracking(ConnHolder connHolder, long currentNanoTime) {
        if (config.isPoolEnableConnectionTracking()) {
            connHolder.setTakenNanoTime(currentNanoTime != 0L ? currentNanoTime : System.nanoTime());
            connHolder.setThread(Thread.currentThread());
            connHolder.setLocation(new Throwable());
        }
        else if (connHooksAccessor.onClose().length > 0) {
            connHolder.setTakenNanoTime(currentNanoTime != 0L ? currentNanoTime : System.nanoTime());
        }

        return connHolder;
    }

    private void clearTracking(ConnHolder connHolder) {
        if (config.isPoolEnableConnectionTracking()) {
            connHolder.setTakenNanoTime(0);
            connHolder.setLastAccessNanoTime(0);
            connHolder.setProxyConnection(null);
            connHolder.setThread(null);
            connHolder.setLocation(null);
        }
    }

    @Override
    public void destroy(ConnHolder connHolder) {
        var rawConnection = connHolder.rawConnection();
        logger.debug("Destroying rawConnection {}", rawConnection);
        closeStatements(rawConnection);

        var onDestroy = connHooksAccessor.onDestroy();
        var startTime = onDestroy.length == 0 ? 0 : System.nanoTime();

        quietClose(rawConnection);
        var takenNanos = onDestroy.length == 0 ? 0 : System.nanoTime() - startTime;
        for (var hook : onDestroy) {
            hook.on(rawConnection, takenNanos);
        }
    }

    private void closeStatements(Connection rawConnection) {
        if (config.getStatementCache() != null) {
            config.getStatementCache().removeAll(rawConnection);
        }
    }

    @Override
    public int version() {
        return version.get();
    }

    @Override
    public boolean compareAndSetVersion(int expect, int update) {
        return version.compareAndSet(expect, update);
    }
}
