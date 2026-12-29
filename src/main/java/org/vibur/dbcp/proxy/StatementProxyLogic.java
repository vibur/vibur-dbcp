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
import org.vibur.dbcp.pool.Hook;
import org.vibur.dbcp.pool.HookHolder.InvocationHooksAccessor;
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static java.util.Collections.emptyList;
import static org.vibur.dbcp.proxy.Proxy.getStatementLogic;
import static org.vibur.dbcp.proxy.Proxy.newProxyResultSet;
import static org.vibur.dbcp.util.JdbcUtils.quietClose;

/**
 * Shared, dispatch-agnostic domain logic and state for JDBC {@link Statement}, {@link java.sql.PreparedStatement},
 * and {@link java.sql.CallableStatement} proxies across Java 10 and Java 24+.
 *
 * @author Simeon Malchev
 */
abstract class StatementProxyLogic extends ChildObjectProxyLogic<Connection, Statement> {

    private static final Hook.StatementProceedingPoint PROCEEDING_POINT =
            (proxy, method, args, sqlQuery, sqlQueryParams, proceed) ->
                    getStatementLogic(proxy).proceedExecution(proxy, method, args, sqlQuery, sqlQueryParams);

    private final StatementHolder statement;
    private final StatementCache statementCache; // always null for plain JDBC Statements

    private ResultSet firstResultSet = null;
    private Deque<ResultSet> restResultSets = null;

    private final Hook.StatementExecution[] executionHooks;
    private int hookIdx = 0;

    private List<Object[]> sqlQueryParams = null;
    private boolean resetParams = false;
    private boolean evictOnClose = false;
    final boolean logSqlQueryParams;
    final boolean hasExecutionHooks;

    StatementProxyLogic(StatementHolder statement, StatementCache statementCache, Connection connProxy,
                        ViburConfig config, ParentConnection parentConnection) {
        super(statement.rawStatement(), connProxy, config, parentConnection);
        this.statement = statement;
        this.statementCache = statementCache;

        var invocationHooksAccessor = (InvocationHooksAccessor) config.getInvocationHooks();
        this.executionHooks = invocationHooksAccessor.onStatementExecution();
        this.hasExecutionHooks = executionHooks.length > 0;
        this.logSqlQueryParams = config.isIncludeQueryParameters() &&
                (hasExecutionHooks || invocationHooksAccessor.onResultSetRetrieval().length > 0);
    }

    final void processClose() throws SQLException {
        if (!markClosed()) {
            return;
        }

        closeAllResultSets();

        if (statementCache != null) {
            if (evictOnClose) {
                statementCache.remove(statement);
            } else if (statementCache.restore(statement, config.isClearSQLWarnings())) {
                return; // calls to close() are not passed when the statement is restored successfully in the cache
            }
        }
        target.close();
    }

    final void markEvictOnClose() {
        evictOnClose = true;
    }

    final void beforeCancel() {
        if (statementCache != null) {
            statementCache.remove(statement); // cancelled Statements are no longer valid
        }
    }

    final void beforeMoreResults(int current) {
        if (current == Statement.CLOSE_CURRENT_RESULT) {
            quietClose(pollLastResultSet());
        } else if (current == Statement.CLOSE_ALL_RESULTS) {
            closeAllResultSets();
        }
    }

    final void recordSqlParam(Object[] params) {
        if (resetParams) {
            clearOrDetachSqlParams();
        }
        if (sqlQueryParams == null) {
            sqlQueryParams = new ArrayList<>(initialParamsCapacity(statement.getSqlQuery()));
        }
        sqlQueryParams.add(params);
    }

    final void beforeClearParameters() {
        clearOrDetachSqlParams();
    }

    private void clearOrDetachSqlParams() {
        resetParams = false;
        if (sqlQueryParams != null) {
            if (firstResultSet != null) {
                sqlQueryParams = null; // preserve parameters captured by open ResultSet(s) for ResultSetRetrieval hooks
            } else {
                sqlQueryParams.clear();
            }
        }
    }

    private static int initialParamsCapacity(String sql) {
        if (sql == null) {
            return 2;
        }
        var count = 0;
        var idx = -2;
        while ((idx = sql.indexOf('?', idx + 2)) >= 0) {
            count++;
        }
        return Math.max(count, 2);
    }

    final void beforeExecuteNoSql() {
        closeAllResultSets();
        if (resetParams) {
            clearOrDetachSqlParams();
        }
    }

    final void beforeExecuteWithSql(String sql) {
        closeAllResultSets();
        if (resetParams) {
            clearOrDetachSqlParams();
        }
        if (statement.getSqlQuery() == null) {
            statement.setSqlQuery(sql);
        }
    }

    final void beforeDirectExecute() {
        getParentConnection().onStatementExecution();
    }

    final ResultSet wrapResultSet(Statement stmtProxy, ResultSet rawResultSet) {
        return addResultSet(newProxyResultSet(
                rawResultSet, stmtProxy, statement.getSqlQuery(),
                effectiveSqlQueryParams(), config, getParentConnection()));
    }

    final void prepareForNextExecution() {
        resetParams = true;
        hookIdx = 0;
    }

    final Object executeWithHooks(Statement stmtProxy, Method method, Object[] args) throws SQLException {
        try {
            return executionHooks[0].on(stmtProxy, method, args, statement.getSqlQuery(), effectiveSqlQueryParams(), PROCEEDING_POINT);
        } finally {
            prepareForNextExecution();
        }
    }

    @SuppressWarnings("StringEquality")
    private Object proceedExecution(Statement proxy, Method method, Object[] args,
                                    String sqlQuery, List<Object[]> sqlQueryParams) throws SQLException {
        if (++hookIdx < executionHooks.length) {
            return executionHooks[hookIdx].on(proxy, method, args, sqlQuery, sqlQueryParams, PROCEEDING_POINT);
        }

        getParentConnection().onStatementExecution();

        var rawResult = invokeExecuteTarget(method, args);
        if (method.getName() == "executeQuery") { // Method names are interned Strings
            return wrapResultSet(proxy, (ResultSet) rawResult);
        }
        return rawResult;
    }

    abstract Object invokeExecuteTarget(Method method, Object[] args) throws SQLException;

    private List<Object[]> effectiveSqlQueryParams() {
        if (!logSqlQueryParams) {
            return null;
        }
        return sqlQueryParams != null ? sqlQueryParams : emptyList();
    }

    private ResultSet addResultSet(ResultSet resultSet) {
        if (resultSet != null) {
            if (firstResultSet == null && (restResultSets == null || restResultSets.isEmpty())) {
                firstResultSet = resultSet;
            } else {
                if (restResultSets == null) {
                    restResultSets = new ArrayDeque<>();
                }
                restResultSets.addLast(resultSet);
            }
        }
        return resultSet;
    }

    private ResultSet pollLastResultSet() {
        if (restResultSets != null && !restResultSets.isEmpty()) {
            return restResultSets.pollLast();
        }
        var rs = firstResultSet;
        firstResultSet = null;
        return rs;
    }

    final void closeAllResultSets() {
        if (firstResultSet != null) {
            var rs = firstResultSet;
            firstResultSet = null;
            quietClose(rs);
        }
        if (restResultSets != null) {
            ResultSet next;
            while ((next = restResultSets.pollFirst()) != null) {
                quietClose(next);
            }
        }
    }
}
