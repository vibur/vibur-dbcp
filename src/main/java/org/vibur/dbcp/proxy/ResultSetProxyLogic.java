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
import org.vibur.dbcp.pool.Hook;
import org.vibur.dbcp.pool.HookHolder.InvocationHooksAccessor;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * Shared domain logic and state for JDBC {@link ResultSet} proxies across Java 10 and Java 24+.
 *
 * @author Simeon Malchev
 */
abstract class ResultSetProxyLogic extends ChildObjectProxyLogic<Statement, ResultSet> {

    private final String sqlQuery;
    private final List<Object[]> sqlQueryParams;
    private final Hook.ResultSetRetrieval[] executionHooks;

    private long resultSetSize = 0;
    private boolean firstResultSetRetrieved = false;
    private long firstResultSetNanoTime;
    private long lastResultSetNanoTime;

    ResultSetProxyLogic(ResultSet rawResultSet, Statement statementProxy,
                        String sqlQuery, List<Object[]> sqlQueryParams,
                        ViburConfig config, ParentConnection parentConnection) {
        super(rawResultSet, statementProxy, config, parentConnection);
        this.sqlQuery = sqlQuery;
        this.sqlQueryParams = sqlQueryParams;
        this.executionHooks = ((InvocationHooksAccessor) config.getInvocationHooks()).onResultSetRetrieval();
    }

    final void processClose() throws SQLException {
        if (!markClosed()) {
            return;
        }

        if (executionHooks.length > 0) {
            var takenNanoTime = firstResultSetRetrieved ? lastResultSetNanoTime - firstResultSetNanoTime : 0;
            for (var hook : executionHooks) {
                hook.on(sqlQuery, sqlQueryParams, resultSetSize, takenNanoTime);
            }
        }

        target.close();
    }

    final boolean processNext() throws SQLException {
        var hasHooks = executionHooks.length > 0;
        if (hasHooks) {
            if (!firstResultSetRetrieved) {
                firstResultSetRetrieved = true;
                firstResultSetNanoTime = lastResultSetNanoTime = System.nanoTime();
            } else {
                lastResultSetNanoTime = System.nanoTime();
            }
            resultSetSize++;
        }

        var next = false;
        try {
            return next = target.next();
        } finally {
            if (!next && hasHooks) {
                resultSetSize--;
            }
        }
    }

    final void beforeRowWrite() {
        getParentConnection().onStatementExecution();
    }
}
