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
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Java 10 reflective dispatch handler for {@link Statement}, {@link java.sql.PreparedStatement},
 * and {@link java.sql.CallableStatement} proxies, delegating all domain logic and state to {@link StatementProxyLogic}.
 *
 * @author Simeon Malchev
 */
@SuppressWarnings({"IfCanBeSwitch", "StringEquality"})
final class StatementReflectiveDispatch extends StatementProxyLogic
        implements JdbcReflectiveDispatch<Statement> {

    StatementReflectiveDispatch(StatementHolder statement, StatementCache statementCache, Connection connProxy,
                                ViburConfig config, ParentConnection parentConnection) {
        super(statement, statementCache, connProxy, config, parentConnection);
    }

    @Override
    public Object unrestrictedInvoke(Statement proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "close") {
            try {
                processClose();
                return null;
            } catch (Throwable t) {
                throw handleException(method, args, t);
            }
        }
        if (methodName == "isClosed") {
            return isMarkedClosed();
        }

        return JdbcReflectiveDispatch.super.unrestrictedInvoke(proxy, method, args);
    }

    @Override
    public Object restrictedInvoke(Statement proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "getConnection") {
            return parentProxy();
        }
        if (methodName.startsWith("set")) {
            if (args != null && args.length == 1) { // methods such as setMaxRows, setQueryTimeout, setFetchSize, setFetchDirection
                markEvictOnClose();
            }
            var result = targetInvoke(method, args);
            if (logSqlQueryParams && args != null && args.length >= 2) {
                var params = new Object[args.length + 1];
                params[0] = methodName.substring(3); // "set".length() == 3
                System.arraycopy(args, 0, params, 1, args.length);
                recordSqlParam(params);
            }
            return result;
        }
        if (methodName == "closeOnCompletion") {
            markEvictOnClose();
            return targetInvoke(method, args);
        }
        if (methodName.startsWith("execute")) {
            if (args != null && args.length >= 1 && args[0] instanceof String) {
                beforeExecuteWithSql((String) args[0]);
            } else {
                beforeExecuteNoSql();
            }
            if (hasExecutionHooks) {
                return executeWithHooks(proxy, method, args);
            }
            beforeDirectExecute();
            try {
                var rawResult = targetInvoke(method, args);
                return methodName == "executeQuery" ? wrapResultSet(proxy, (ResultSet) rawResult) : rawResult;
            } finally {
                prepareForNextExecution();
            }
        }
        if (methodName == "getMoreResults") { // *2
            if (args != null && args.length == 1) {
                var arg0 = args[0];
                if (arg0 instanceof Integer || arg0 instanceof Short || arg0 instanceof Byte) {
                    beforeMoreResults(((Number) arg0).intValue());
                } else if (arg0 instanceof Character) {
                    beforeMoreResults((Character) arg0);
                }
            } else {
                closeAllResultSets();
            }
            return targetInvoke(method, args);
        }
        if (methodName == "getResultSet" || methodName == "getGeneratedKeys") { // *2
            return wrapResultSet(proxy, (ResultSet) targetInvoke(method, args));
        }
        if (methodName == "cancel") {
            beforeCancel();
            return targetInvoke(method, args);
        }
        if (methodName == "clearParameters") {
            beforeClearParameters();
            return targetInvoke(method, args);
        }

        return JdbcReflectiveDispatch.super.restrictedInvoke(proxy, method, args);
    }

    @Override
    Object invokeExecuteTarget(Method method, Object[] args) throws SQLException {
        return targetInvoke(method, args);
    }
}
