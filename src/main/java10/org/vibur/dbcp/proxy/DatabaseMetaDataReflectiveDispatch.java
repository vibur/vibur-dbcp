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

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;

/**
 * Java 10 reflective dispatch handler for {@link DatabaseMetaData} proxies,
 * delegating all domain logic and state to {@link ChildObjectProxyLogic}.
 *
 * @author Simeon Malchev
 */
@SuppressWarnings("StringEquality")
final class DatabaseMetaDataReflectiveDispatch extends ChildObjectProxyLogic<Connection, DatabaseMetaData>
        implements JdbcReflectiveDispatch<DatabaseMetaData> {

    DatabaseMetaDataReflectiveDispatch(DatabaseMetaData rawMetaData, Connection connProxy,
                                       ViburConfig config, ParentConnection parentConnection) {
        super(rawMetaData, connProxy, config, parentConnection);
    }

    @Override
    public Object restrictedInvoke(DatabaseMetaData proxy, Method method, Object[] args) throws SQLException {
        if (method.getName() == "getConnection") {
            return parentProxy();
        }
        return JdbcReflectiveDispatch.super.restrictedInvoke(proxy, method, args);
    }
}
