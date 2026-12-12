/**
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

package org.vibur.dbcp.proxy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.ViburDBCPDataSource.ConnectionInvalidator;
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.ConnHolder;
import org.vibur.dbcp.pool.PoolOperations;
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;
import org.vibur.dbcp.stcache.StatementMethod;
import org.vibur.dbcp.stcache.StatementMethod.StatementCreator;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

import static org.vibur.dbcp.proxy.Proxy.newProxyCallableStatement;
import static org.vibur.dbcp.proxy.Proxy.newProxyDatabaseMetaData;
import static org.vibur.dbcp.proxy.Proxy.newProxyPreparedStatement;
import static org.vibur.dbcp.proxy.Proxy.newProxyStatement;
import static org.vibur.dbcp.util.ViburUtils.getPoolName;

/**
 * @author Simeon Malchev
 */
class ConnectionInvocationHandler extends AbstractInvocationHandler<Connection>
        implements ParentConnection, ConnectionInvalidator, StatementCreator {

    private static final Logger logger = LoggerFactory.getLogger(ConnectionInvocationHandler.class);

    private final ConnHolder connHolder;
    private final PoolOperations poolOperations;
    private final ViburConfig config;
    private final boolean poolEnableConnectionTracking;

    private final StatementCache statementCache;
    private final ExceptionCollector exceptionCollector = new ExceptionCollector();

    private final boolean rollbackAfterUse;
    private final boolean expectedAutoCommit;

    private volatile boolean transactionInProgress = false;
    private volatile boolean autoCommit;

    ConnectionInvocationHandler(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        super(connHolder.rawConnection(), config);
        this.connHolder = connHolder;
        this.poolOperations = poolOperations;
        this.config = config;
        this.poolEnableConnectionTracking = config.isPoolEnableConnectionTracking();
        this.statementCache = config.getStatementCache();
        this.rollbackAfterUse = config.isRollbackAfterUse();
        this.expectedAutoCommit = !Boolean.FALSE.equals(config.getDefaultAutoCommit());
        this.autoCommit = this.expectedAutoCommit;
    }

    @Override
    Object unrestrictedInvoke(Connection proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "close") {
            return processClose();
        }
        if (methodName == "isClosed") {
            return isClosed();
        }
        if (methodName == "isValid") {
            return isClosed() ? false : targetInvoke(method, args);
        }
        if (methodName == "abort") {
            return processAbort(method, args);
        }

        return super.unrestrictedInvoke(proxy, method, args);
    }

    @Override
    Object restrictedInvoke(Connection proxy, Method method, Object[] args) throws SQLException {
        if (poolEnableConnectionTracking) {
            connHolder.setLastAccessNanoTime(System.nanoTime());
        }

        var methodName = method.getName();

        // Methods which results have to be proxied so that when getConnection() is called
        // on their results the return value to be the current JDBC Connection proxy.
        if (methodName == "createStatement") { // *3
            var statement = getUncachedStatement(method, args, null);
            return newProxyStatement(statement, proxy, config, this);
        }
        if (methodName == "prepareStatement") { // *6
            var pStatement = getCachedStatement(method, args);
            return newProxyPreparedStatement(pStatement, proxy, config, this);
        }
        if (methodName == "prepareCall") { // *3
            var cStatement = getCachedStatement(method, args);
            return newProxyCallableStatement(cStatement, proxy, config, this);
        }
        if (methodName == "getMetaData") { // *1
            var rawDatabaseMetaData = (DatabaseMetaData) targetInvoke(method, args);
            return newProxyDatabaseMetaData(rawDatabaseMetaData, proxy, config, this);
        }

        var result = super.restrictedInvoke(proxy, method, args);
        if (rollbackAfterUse) {
            if (methodName == "setAutoCommit") {
                autoCommit = (Boolean) args[0];
                if (autoCommit) {
                    transactionInProgress = false;
                }
            }
            else if (methodName == "commit" || (methodName == "rollback" && (args == null || args.length == 0))) {
                transactionInProgress = false;
            }
        }
        return result;
    }

    /**
     * Returns <i>a possibly</i> cached StatementHolder object for the given proxied Connection object and the
     * invoked on it "prepare..." Method with the given args.
     *
     * @param method the invoked method
     * @param args the invoked method arguments
     * @return a retrieved from the cache or newly created StatementHolder object wrapping the raw JDBC Statement object
     * @throws SQLException if the invoked underlying "prepare..." method throws an exception
     */
    private StatementHolder getCachedStatement(Method method, Object[] args) throws SQLException {
        if (statementCache != null) {
            return statementCache.take(new StatementMethod(getTarget(), this, method, args));
        }

        return getUncachedStatement(method, args, (String) args[0]);
    }

    private StatementHolder getUncachedStatement(Method method, Object[] args, String sqlQuery) throws SQLException {
        var rawStatement = (Statement) targetInvoke(method, args);
        return new StatementHolder(rawStatement, null, sqlQuery);
    }

    private Object processClose() {
        if (!close()) {
            return null;
        }

        var valid = exceptionCollector.getExceptions().length == 0;
        var rawConnection = getTarget();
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
        poolOperations.restore(connHolder, valid, exceptionCollector.getExceptions());
        return null;
    }

    private Object processAbort(Method method, Object[] args) throws SQLException {
        if (!close()) {
            return null;
        }
        try {
            return targetInvoke(method, args);
        } finally {
            poolOperations.restore(connHolder, false, exceptionCollector.getExceptions());
        }
    }

    //////// The ParentConnection implementation: ////////

    @Override
    public void addException(SQLException exception) {
        exceptionCollector.addException(exception);
    }

    @Override
    public void onStatementExecution() {
        if (rollbackAfterUse && !autoCommit) {
            transactionInProgress = true;
        }
    }

    //////// The StatementCreator implementation: ////////

    @Override
    public PreparedStatement newStatement(Method method, Object[] args) throws SQLException {
        var methodName = method.getName();
        if (methodName != "prepareStatement" && methodName != "prepareCall") {
            throw new ViburDBCPException("Unexpected method passed to newStatement() " + method);
        }
        return (PreparedStatement) targetInvoke(method, args);
    }

    //////// The ConnectionInvalidator implementation: ////////

    @Override
    public void invalidate() {
        if (close()) {
            poolOperations.restore(connHolder, false, exceptionCollector.getExceptions());
        }
    }
}
