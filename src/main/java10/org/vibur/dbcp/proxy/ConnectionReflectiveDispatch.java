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

import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.ConnHolder;
import org.vibur.dbcp.pool.PoolOperations;

import java.lang.reflect.Method;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.Executor;

/**
 * Java 10 reflective dispatch handler for {@link Connection} proxies,
 * delegating all domain logic and state to {@link ConnectionProxyLogic}.
 *
 * @author Simeon Malchev
 */
@SuppressWarnings({"IfCanBeSwitch", "StringEquality"})
final class ConnectionReflectiveDispatch extends ConnectionProxyLogic
        implements JdbcReflectiveDispatch<Connection> {

    ConnectionReflectiveDispatch(ConnHolder connHolder, PoolOperations poolOperations, ViburConfig config) {
        super(connHolder, poolOperations, config);
    }

    @Override
    public Object unrestrictedInvoke(Connection proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "close") {
            processClose();
            return null;
        }
        if (methodName == "isClosed") {
            return isMarkedClosed();
        }
        if (methodName == "isValid") {
            try {
                return processIsValid((Integer) args[0]);
            } catch (Throwable t) {
                throw handleException(method, args, t);
            }
        }
        if (methodName == "abort") {
            processAbort((Executor) args[0], method, args);
            return null;
        }

        return JdbcReflectiveDispatch.super.unrestrictedInvoke(proxy, method, args);
    }

    @Override
    public Object restrictedInvoke(Connection proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "createStatement") { // *3
            return wrapStatement(proxy, (Statement) targetInvoke(method, args));
        }
        if (methodName == "prepareStatement") { // *6
            return statementCache != null
                    ? prepareCachedStatement(proxy, method, args)
                    : wrapPreparedStatement(proxy, (PreparedStatement) targetInvoke(method, args), (String) args[0]);
        }
        if (methodName == "prepareCall") { // *3
            return statementCache != null
                    ? prepareCachedCall(proxy, method, args)
                    : wrapCallableStatement(proxy, (CallableStatement) targetInvoke(method, args), (String) args[0]);
        }
        if (methodName == "getMetaData") { // *1
            return wrapDatabaseMetaData(proxy, (DatabaseMetaData) targetInvoke(method, args));
        }

        var result = JdbcReflectiveDispatch.super.restrictedInvoke(proxy, method, args);
        if (methodName == "setAutoCommit") {
            afterSetAutoCommit((Boolean) args[0]);
        } else if (methodName == "commit" || (methodName == "rollback" && (args == null || args.length == 0))) {
            afterCommitOrRollback();
        }
        return result;
    }

    @Override
    public PreparedStatement newStatement(Method method, Object[] args) throws SQLException {
        var methodName = method.getName();
        if (methodName != "prepareStatement" && methodName != "prepareCall") {
            throw new ViburDBCPException("Unexpected method passed to newStatement() " + method);
        }
        return (PreparedStatement) targetInvoke(method, args);
    }
}
