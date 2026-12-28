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
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_CALLABLE_STATEMENT;
import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_CONNECTION;
import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_DATABASE_METADATA;
import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_PREPARED_STATEMENT;
import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_RESULT_SET;
import static org.vibur.dbcp.proxy.JdbcBytecodeDispatch.NEW_STATEMENT;

/**
 * Java 24+ Multi-Release {@code Proxy} factory backed by {@link JdbcBytecodeDispatch}
 * ({@link java.lang.classfile.ClassFile}-generated direct bytecode proxy classes).
 *
 * @author Simeon Malchev
 */
public final class Proxy {

    private static final Logger logger = LoggerFactory.getLogger(Proxy.class);

    static {
        if (NEW_CONNECTION != null) { // cause JdbcBytecodeDispatch to initialize
            logger.debug("Initialized Java 24+ bytecode JDBC proxy dispatch");
        }
    }

    private Proxy() { }

    public static Connection newProxyConnection(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        try {
            return (Connection) NEW_CONNECTION.invokeExact(connHolder, poolOperations, config);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }

    public static boolean invalidate(Connection connection) {
        if (connection instanceof ConnectionProxyLogic) {
            ((ConnectionProxyLogic) connection).invalidate();
            return true;
        }
        return false;
    }

    static ConnectionProxyLogic getConnectionLogic(Connection proxy) {
        if (proxy instanceof ConnectionProxyLogic logic) {
            return logic;
        }
        throw new IllegalArgumentException("Expected Vibur Connection proxy, got: " + proxy);
    }

    static StatementProxyLogic getStatementLogic(Statement proxy) {
        if (proxy instanceof StatementProxyLogic logic) {
            return logic;
        }
        throw new IllegalArgumentException("Expected Vibur Statement proxy, got: " + proxy);
    }

    static Statement newProxyStatement(StatementHolder rawStatement, Connection connProxy,
                                       ViburConfig config, ParentConnection parentConnection) {
        if (rawStatement == null) {
            return null;
        }
        try {
            return (Statement) NEW_STATEMENT.invokeExact(
                    rawStatement, (StatementCache) null, connProxy, config, parentConnection);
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
        try {
            return (PreparedStatement) NEW_PREPARED_STATEMENT.invokeExact(
                    rawPStatement, config.getStatementCache(), connProxy, config, parentConnection);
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
        try {
            return (CallableStatement) NEW_CALLABLE_STATEMENT.invokeExact(
                    rawCStatement, config.getStatementCache(), connProxy, config, parentConnection);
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
        try {
            return (DatabaseMetaData) NEW_DATABASE_METADATA.invokeExact(
                    rawMetaData, connProxy, config, parentConnection);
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
        try {
            return (ResultSet) NEW_RESULT_SET.invokeExact(
                    rawResultSet, statementProxy, sqlQuery, sqlQueryParams, config, parentConnection);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ViburDBCPException(t);
        }
    }
}
