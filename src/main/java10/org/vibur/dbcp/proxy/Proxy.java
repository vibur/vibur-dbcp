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
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.ConnHolder;
import org.vibur.dbcp.pool.PoolOperations;
import org.vibur.dbcp.stcache.StatementHolder;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.InvocationHandler;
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
 * (instantiated via pre-resolved {@code static final} {@link MethodHandle} constructors)
 * and the {@code *ReflectiveDispatch} invocation handlers.
 *
 * @author Simeon Malchev
 */
public final class Proxy {

    private static final Logger logger = LoggerFactory.getLogger(Proxy.class);

    private static final InvocationHandler DUMMY_HANDLER = (p, m, a) -> null;

    private static final MethodHandle NEW_CONNECTION;
    private static final MethodHandle NEW_STATEMENT;
    private static final MethodHandle NEW_PREPARED_STATEMENT;
    private static final MethodHandle NEW_CALLABLE_STATEMENT;
    private static final MethodHandle NEW_DATABASE_METADATA;
    private static final MethodHandle NEW_RESULT_SET;

    static {
        var loader = Proxy.class.getClassLoader();
        if (loader == null) {
            loader = ClassLoader.getPlatformClassLoader();
        }
        var lookup = MethodHandles.publicLookup();
        NEW_CONNECTION = proxyConstructor(lookup, loader, Connection.class, ConnectionReflectiveDispatch.class);
        NEW_STATEMENT = proxyConstructor(lookup, loader, Statement.class, StatementReflectiveDispatch.class);
        NEW_PREPARED_STATEMENT = proxyConstructor(lookup, loader, PreparedStatement.class, StatementReflectiveDispatch.class);
        NEW_CALLABLE_STATEMENT = proxyConstructor(lookup, loader, CallableStatement.class, StatementReflectiveDispatch.class);
        NEW_DATABASE_METADATA = proxyConstructor(lookup, loader, DatabaseMetaData.class, DatabaseMetaDataReflectiveDispatch.class);
        NEW_RESULT_SET = proxyConstructor(lookup, loader, ResultSet.class, ResultSetReflectiveDispatch.class);
        
        logger.debug("Initialized Java 10+ reflective JDBC proxy dispatch");
    }

    private Proxy() { }

    private static MethodHandle proxyConstructor(MethodHandles.Lookup lookup, ClassLoader loader,
                                                 Class<?> iface, Class<? extends InvocationHandler> handlerClass) {
        try {
            var proxyClass = newProxyInstance(loader, new Class<?>[]{iface}, DUMMY_HANDLER).getClass();
            var ctor = proxyClass.getConstructor(InvocationHandler.class);
            return lookup.unreflectConstructor(ctor)
                    .asType(MethodType.methodType(iface, handlerClass));
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public static Connection newProxyConnection(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        var handler = new ConnectionReflectiveDispatch(connHolder, poolOperations, config); // connHolder is never null
        try {
            return (Connection) NEW_CONNECTION.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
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
        try {
            return (Statement) NEW_STATEMENT.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }

    static PreparedStatement newProxyPreparedStatement(StatementHolder rawPStatement, Connection connProxy,
                                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawPStatement == null) {
            return null;
        }

        var handler = new StatementReflectiveDispatch(
                rawPStatement, config.getStatementCache(), connProxy, config, parentConnection);
        try {
            return (PreparedStatement) NEW_PREPARED_STATEMENT.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }

    static CallableStatement newProxyCallableStatement(StatementHolder rawCStatement, Connection connProxy,
                                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawCStatement == null) {
            return null;
        }

        var handler = new StatementReflectiveDispatch(
                rawCStatement, config.getStatementCache(), connProxy, config, parentConnection);
        try {
            return (CallableStatement) NEW_CALLABLE_STATEMENT.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }

    static DatabaseMetaData newProxyDatabaseMetaData(DatabaseMetaData rawMetaData, Connection connProxy,
                                                     ViburConfig config, ParentConnection parentConnection) {
        if (rawMetaData == null) {
            return null;
        }

        var handler = new DatabaseMetaDataReflectiveDispatch(
                rawMetaData, connProxy, config, parentConnection);
        try {
            return (DatabaseMetaData) NEW_DATABASE_METADATA.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }

    static ResultSet newProxyResultSet(ResultSet rawResultSet, Statement statementProxy,
                                       String sqlQuery, List<Object[]> sqlQueryParams,
                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawResultSet == null) {
            return null;
        }

        var handler = new ResultSetReflectiveDispatch(
                rawResultSet, statementProxy, sqlQuery, sqlQueryParams, config, parentConnection);
        try {
            return (ResultSet) NEW_RESULT_SET.invokeExact(handler);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }
}
