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
import org.vibur.dbcp.stcache.StatementHolder;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static java.lang.reflect.Proxy.newProxyInstance;

/**
 * Default (Java 10–23) {@code Proxy} factory backed by {@link java.lang.reflect.Proxy}
 * and the {@code *ReflectiveDispatch} invocation handlers.
 *
 * @author Simeon Malchev
 */
public final class Proxy {

    private static final Logger logger = LoggerFactory.getLogger(Proxy.class);

    private static final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();

    private static final Class<?>[] connectionClass = {Connection.class};
    private static final Class<?>[] statementClass = {Statement.class};
    private static final Class<?>[] pStatementClass = {PreparedStatement.class};
    private static final Class<?>[] cStatementClass = {CallableStatement.class};
    private static final Class<?>[] metadataClass = {DatabaseMetaData.class};
    private static final Class<?>[] resultSetClass = {ResultSet.class};

    static {
        logger.debug("Initialized Java 10+ reflective JDBC proxy dispatch");
    }

    private Proxy() { }

    public static Connection newProxyConnection(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        var handler = new ConnectionReflectiveDispatch(connHolder, poolOperations, config); // connHolder is never null
        return (Connection) newProxyInstance(classLoader, connectionClass, handler);
    }

    public static boolean invalidate(Connection connection) {
        if (connection != null && java.lang.reflect.Proxy.isProxyClass(connection.getClass())) {
            var ih = java.lang.reflect.Proxy.getInvocationHandler(connection);
            if (ih instanceof ConnectionProxyLogic) {
                ((ConnectionProxyLogic) ih).invalidate();
                return true;
            }
        }
        return false;
    }

    static ConnectionProxyLogic getConnectionLogic(Connection proxy) {
        if (proxy != null && java.lang.reflect.Proxy.isProxyClass(proxy.getClass())) {
            var ih = java.lang.reflect.Proxy.getInvocationHandler(proxy);
            if (ih instanceof ConnectionProxyLogic) {
                return (ConnectionProxyLogic) ih;
            }
        }
        throw new IllegalArgumentException("Expected Vibur Connection proxy, got: " + proxy);
    }

    static StatementProxyLogic getStatementLogic(Statement proxy) {
        if (proxy != null && java.lang.reflect.Proxy.isProxyClass(proxy.getClass())) {
            var ih = java.lang.reflect.Proxy.getInvocationHandler(proxy);
            if (ih instanceof StatementProxyLogic) {
                return (StatementProxyLogic) ih;
            }
        }
        throw new IllegalArgumentException("Expected Vibur Statement proxy, got: " + proxy);
    }

    static Statement newProxyStatement(StatementHolder rawStatement, Connection connProxy,
                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawStatement == null) {
            return null;
        }

        var handler = new StatementReflectiveDispatch(
                rawStatement, null /* turns off the statement cache */, connProxy, config, parentConnection);
        return (Statement) newProxyInstance(classLoader, statementClass, handler);
    }

    static PreparedStatement newProxyPreparedStatement(StatementHolder rawPStatement, Connection connProxy,
                                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawPStatement == null) {
            return null;
        }

        var handler = new StatementReflectiveDispatch(
                rawPStatement, config.getStatementCache(), connProxy, config, parentConnection);
        return (PreparedStatement) newProxyInstance(classLoader, pStatementClass, handler);
    }

    static CallableStatement newProxyCallableStatement(StatementHolder rawCStatement, Connection connProxy,
                                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawCStatement == null) {
            return null;
        }

        var handler = new StatementReflectiveDispatch(
                rawCStatement, config.getStatementCache(), connProxy, config, parentConnection);
        return (CallableStatement) newProxyInstance(classLoader, cStatementClass, handler);
    }

    static DatabaseMetaData newProxyDatabaseMetaData(DatabaseMetaData rawMetaData, Connection connProxy,
                                                     ViburConfig config, ParentConnection parentConnection) {
        if (rawMetaData == null) {
            return null;
        }

        var handler = new DatabaseMetaDataReflectiveDispatch(
                rawMetaData, connProxy, config, parentConnection);
        return (DatabaseMetaData) newProxyInstance(classLoader, metadataClass, handler);
    }

    static ResultSet newProxyResultSet(ResultSet rawResultSet, Statement statementProxy,
                                       String sqlQuery, List<Object[]> sqlQueryParams,
                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawResultSet == null) {
            return null;
        }

        var handler = new ResultSetReflectiveDispatch(
                rawResultSet, statementProxy, sqlQuery, sqlQueryParams, config, parentConnection);
        return (ResultSet) newProxyInstance(classLoader, resultSetClass, handler);
    }
}
