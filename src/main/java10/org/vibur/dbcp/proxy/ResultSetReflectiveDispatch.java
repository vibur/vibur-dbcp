/**
 * Copyright 2015-2026 Simeon Malchev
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

import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * Java 10 reflective dispatch handler for {@link ResultSet} proxies,
 * delegating all domain logic and state to {@link ResultSetProxyLogic}.
 *
 * @author Simeon Malchev
 */
@SuppressWarnings({"IfCanBeSwitch", "StringEquality"})
final class ResultSetReflectiveDispatch extends ResultSetProxyLogic
        implements JdbcReflectiveDispatch<ResultSet> {

    ResultSetReflectiveDispatch(ResultSet rawResultSet, Statement statementProxy,
                                String sqlQuery, List<Object[]> sqlQueryParams,
                                ViburConfig config, ParentConnection parentConnection) {
        super(rawResultSet, statementProxy, sqlQuery, sqlQueryParams, config, parentConnection);
    }

    @Override
    public Object unrestrictedInvoke(ResultSet proxy, Method method, Object[] args) throws SQLException {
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
    public Object restrictedInvoke(ResultSet proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "getStatement") {
            return parentProxy();
        }
        if (methodName == "next") {
            try {
                return processNext();
            } catch (Throwable t) {
                throw handleException(method, args, t);
            }
        }
        if (methodName == "updateRow" || methodName == "insertRow" || methodName == "deleteRow") {
            beforeRowWrite();
        }

        return JdbcReflectiveDispatch.super.restrictedInvoke(proxy, method, args);
    }
}
