/**
 * Copyright 2013-2026 Simeon Malchev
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

package org.vibur.dbcp.proxy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.pool.ConnHolder;
import org.vibur.dbcp.pool.PoolOperations;
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;
import org.vibur.dbcp.stcache.StatementMethod;
import org.vibur.dbcp.stcache.StatementMethod.ProxyStatementCreator;

import java.lang.reflect.Method;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.Executor;

import static org.vibur.dbcp.proxy.Proxy.getConnectionLogic;
import static org.vibur.dbcp.proxy.Proxy.newProxyCallableStatement;
import static org.vibur.dbcp.proxy.Proxy.newProxyDatabaseMetaData;
import static org.vibur.dbcp.proxy.Proxy.newProxyPreparedStatement;
import static org.vibur.dbcp.proxy.Proxy.newProxyStatement;
import static org.vibur.dbcp.util.ViburUtils.getPoolName;

/**
 * Shared, dispatch-agnostic domain logic and state for JDBC {@link Connection} proxies across Java 10 and Java 24+.
 *
 * @author Simeon Malchev
 */
abstract class ConnectionProxyLogic extends AbstractProxyLogic<Connection>
        implements ParentConnection {

    private static final Logger logger = LoggerFactory.getLogger(ConnectionProxyLogic.class);

    private static final SQLException[] NO_EXCEPTIONS = {};

    private static final ProxyStatementCreator STATEMENT_CREATOR =
            (proxy, method, args) -> getConnectionLogic(proxy).newStatement(method, args);

    private final ConnHolder connHolder;
    private final PoolOperations poolOperations;
    final StatementCache statementCache;
    private volatile ExceptionCollector exceptionCollector = null;

    private final boolean poolEnableConnectionTracking;
    private final boolean rollbackAfterUse;
    private final boolean expectedAutoCommit;

    private volatile boolean transactionInProgress = false;
    private volatile boolean autoCommit;

    ConnectionProxyLogic(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        super(connHolder.rawConnection(), config);
        this.connHolder = connHolder;
        this.poolOperations = poolOperations;
        this.statementCache = config.getStatementCache();
        this.poolEnableConnectionTracking = config.isPoolEnableConnectionTracking();
        this.rollbackAfterUse = config.isRollbackAfterUse();
        this.expectedAutoCommit = !Boolean.FALSE.equals(config.getDefaultAutoCommit());
        this.autoCommit = this.expectedAutoCommit;
    }

    @Override
    final void onRestrictedAccess() {
        if (poolEnableConnectionTracking) {
            connHolder.setLastAccessNanoTime(System.nanoTime());
        }
    }

    final void processClose() {
        if (!markClosed()) {
            return;
        }

        var valid = getExceptions().length == 0;
        var rawConnection = target;
        try {
            if (transactionInProgress) {
                logger.error("Pool {}, connection {} returned after SQL execution with auto-commit disabled and without a subsequent JDBC commit() or rollback(); rolling back.",
                        getPoolName(config), rawConnection);
                rawConnection.rollback();
            }
            if (valid && autoCommit != expectedAutoCommit) {
                rawConnection.setAutoCommit(expectedAutoCommit);
            }
        } catch (SQLException e) {
            logger.debug("Pool {}, couldn't reset transaction state on rawConnection {}", getPoolName(config), rawConnection, e);
            addException(e);
            valid = false;
        }
        poolOperations.restore(connHolder, valid, getExceptions());
    }

    final boolean processIsValid(int timeout) throws SQLException {
        return !isMarkedClosed() && target.isValid(timeout);
    }

    final void processAbort(Executor executor, Method method, Object[] args) throws SQLException {
        if (!markClosed()) {
            return;
        }
        try {
            target.abort(executor);
        } catch (Throwable t) {
            throw handleException(method, args, t);
        } finally {
            poolOperations.restore(connHolder, false, getExceptions());
        }
    }

    final Statement wrapStatement(Connection connProxy, Statement raw) {
        return newProxyStatement(new StatementHolder(raw, null, null), connProxy, config, this);
    }

    final PreparedStatement wrapPreparedStatement(Connection connProxy, PreparedStatement raw, String sql) {
        return newProxyPreparedStatement(new StatementHolder(raw, null, sql), connProxy, config, this);
    }

    final CallableStatement wrapCallableStatement(Connection connProxy, CallableStatement raw, String sql) {
        return newProxyCallableStatement(new StatementHolder(raw, null, sql), connProxy, config, this);
    }

    final PreparedStatement prepareCachedStatement(Connection connProxy, Method method, Object[] args) throws SQLException {
        return newProxyPreparedStatement(takeCachedStatement(connProxy, method, args), connProxy, config, this);
    }

    final CallableStatement prepareCachedCall(Connection connProxy, Method method, Object[] args) throws SQLException {
        return newProxyCallableStatement(takeCachedStatement(connProxy, method, args), connProxy, config, this);
    }

    private StatementHolder takeCachedStatement(Connection connProxy, Method method, Object[] args) throws SQLException {
        return statementCache.take(new StatementMethod(target, connProxy, STATEMENT_CREATOR, method, args));
    }

    abstract PreparedStatement newStatement(Method method, Object[] args) throws SQLException;

    final DatabaseMetaData wrapDatabaseMetaData(Connection connProxy, DatabaseMetaData raw) {
        return newProxyDatabaseMetaData(raw, connProxy, config, this);
    }

    final void afterSetAutoCommit(boolean autoCommit) {
        if (rollbackAfterUse) {
            this.autoCommit = autoCommit;
            if (autoCommit) {
                transactionInProgress = false;
            }
        }
    }

    final void afterCommitOrRollback() {
        if (rollbackAfterUse && transactionInProgress) {
            transactionInProgress = false;
        }
    }

    private SQLException[] getExceptions() {
        var ec = exceptionCollector;
        return ec != null ? ec.getExceptions() : NO_EXCEPTIONS;
    }

    private ExceptionCollector getOrInitExceptionCollector() {
        var ec = exceptionCollector;
        if (ec == null) {
            synchronized (this) {
                ec = exceptionCollector;
                if (ec == null) {
                    exceptionCollector = ec = new ExceptionCollector();
                }
            }
        }
        return ec;
    }

    //////// The ParentConnection implementation: ////////

    @Override
    public final void addException(SQLException exception) {
        getOrInitExceptionCollector().addException(exception);
    }

    @Override
    public final void onStatementExecution() {
        if (rollbackAfterUse && !autoCommit && !transactionInProgress) {
            transactionInProgress = true;
        }
    }

    //////// Connection invalidation: ////////

    final void invalidate() {
        if (markClosed()) {
            poolOperations.restore(connHolder, false, getExceptions());
        }
    }
}
