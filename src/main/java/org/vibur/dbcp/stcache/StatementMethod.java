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

package org.vibur.dbcp.stcache;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Objects;

import static java.lang.String.format;

/**
 * Describes a {@code prepareStatement} or {@code prepareCall} method with {@code args} that has been invoked on a
 * given JDBC Connection.
 *
 * <p>Used as a caching {@code key} for the above-mentioned Connection method invocations in a {@code ConcurrentMap}
 * cache implementation.
 *
 * @see StatementHolder
 *
 * @author Simeon Malchev
 */
public class StatementMethod {

    public interface StatementCreator { // for internal use only
        PreparedStatement newStatement(Method method, Object[] args) throws SQLException;
    }

    public interface ProxyStatementCreator extends StatementCreator { // for internal use only
        PreparedStatement newStatement(Connection proxy, Method method, Object[] args) throws SQLException;

        @Override
        default PreparedStatement newStatement(Method method, Object[] args) throws SQLException {
            throw new UnsupportedOperationException();
        }
    }

    private final StatementCreator statementCreator;
    private final Connection rawConnection; // the underlying raw JDBC Connection
    private Connection connProxy; // cleared once newStatement() runs so cached keys don't retain short-lived proxies
    private final Method method; // the invoked prepareStatement(...) or prepareCall(...) method
    private final Object[] args; // the invoked method args
    private final int hash;

    public StatementMethod(Connection rawConnection, StatementCreator statementCreator, Method method, Object[] args) {
        assert statementCreator != null;
        assert method != null;
        assert args != null && args.length >= 1;
        this.statementCreator = statementCreator;
        this.rawConnection = rawConnection;
        this.connProxy = null;
        this.method = method;
        this.args = args;
        this.hash = computeHashCode(rawConnection, method, args);
    }

    public StatementMethod(Connection rawConnection, Connection connProxy, ProxyStatementCreator statementCreator,
                           Method method, Object[] args) {
        assert connProxy != null;
        assert statementCreator != null;
        assert method != null;
        assert args != null && args.length >= 1;
        this.statementCreator = statementCreator;
        this.rawConnection = rawConnection;
        this.connProxy = connProxy;
        this.method = method;
        this.args = args;
        this.hash = computeHashCode(rawConnection, method, args);
    }

    Connection rawConnection() {
        return rawConnection;
    }

    PreparedStatement newStatement() throws SQLException {
        try {
            if (statementCreator instanceof ProxyStatementCreator) {
                var proxy = connProxy;
                connProxy = null;
                return ((ProxyStatementCreator) statementCreator).newStatement(proxy, method, args);
            }
            return statementCreator.newStatement(method, args);
        } finally {
            isolateArrayArgs();
        }
    }

    private void isolateArrayArgs() {
        if (args.length == 2) {
            if (args[1] instanceof int[]) {
                args[1] = ((int[]) args[1]).clone();
            } else if (args[1] instanceof String[]) {
                args[1] = ((String[]) args[1]).clone();
            }
        }
    }

    String sqlQuery() {
        return (String) args[0]; // as only prepared and callable Statements are cached the args[0] is the query
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        var that = (StatementMethod) o;
        return hash == that.hash
            && rawConnection == that.rawConnection // comparing with == as the JDBC Connections are pooled objects
            && (method == that.method || method.equals(that.method))
            && argsEquals(args, that.args);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    private static boolean argsEquals(Object[] a, Object[] b) {
        if (a.length == 1 && b.length == 1 && (a[0] == null || a[0] instanceof String)) {
            return Objects.equals(a[0], b[0]);
        }
        return Arrays.deepEquals(a, b);
    }

    private static int computeHashCode(Connection rawConnection, Method method, Object[] args) {
        var result = System.identityHashCode(rawConnection);
        result = 31 * result + method.hashCode();
        var argsHash = args.length == 1 && (args[0] == null || args[0] instanceof String)
                ? 31 + Objects.hashCode(args[0])
                : Arrays.deepHashCode(args);
        return 31 * result + argsHash;
    }

    @Override
    public String toString() {
        return format("rawConnection %s, method %s, args %s", rawConnection, method, Arrays.deepToString(args));
    }
}
